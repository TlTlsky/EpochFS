//! One notifier set per mounted branch implementing [`KernelCacheInvalidator`].
//! No core or registry lock ever crosses a `/dev/fuse` write.
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use epochfs_core::intercept::CacheTier;
use epochfs_core::platform::{CacheInvalidationOp, KernelCacheInvalidator};
use fuser::Notifier;

use crate::fuse_fs::TtlPolicy;

const ADAPTIVE_DEFAULT_BASE_TTL: Duration = Duration::from_millis(1000);
const ADAPTIVE_STABLE_TTL: Duration = Duration::from_millis(3000);
const CONTENTION_BACKOFF_WINDOW: Duration = Duration::from_millis(500);
const NOTIFY_ACK_TIMEOUT: Duration = Duration::from_millis(50);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Change {
    Inode(u64),
    Entry(u64, OsString),
}

#[derive(Debug)]
struct TargetedChanges {
    targets: Vec<Notifier>,
    changes: Vec<Change>,
}

#[derive(Debug)]
struct Batch {
    groups: Vec<TargetedChanges>,
    done: mpsc::Sender<()>,
}

#[derive(Debug)]
struct SelfInval {
    target: Option<Notifier>,
    ino: u64,
    done: mpsc::Sender<()>,
}

#[derive(Debug, Default)]
struct EpochState {
    next_gen: u64,
    per_view: HashMap<String, u64>,
}

#[derive(Debug)]
pub(crate) struct LinuxFuseCacheInvalidator {
    ttl: Duration,
    policy: TtlPolicy,
    epochs: RwLock<EpochState>,
    views: Mutex<HashMap<String, Notifier>>,
    has_backoff: AtomicBool,
    backoff_until: Mutex<HashMap<u64, Instant>>,
    tx: Option<mpsc::Sender<Batch>>,
    worker: Option<JoinHandle<()>>,
    self_tx: Option<mpsc::Sender<SelfInval>>,
    self_worker: Option<JoinHandle<()>>,
    #[cfg(test)]
    dispatched_batches: std::sync::atomic::AtomicU64,
}

pub(crate) struct Registration(Arc<LinuxFuseCacheInvalidator>, String);

impl Drop for Registration {
    fn drop(&mut self) {
        self.0
            .views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.1);
        self.0
            .epochs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .per_view
            .remove(&self.1);
    }
}

impl Drop for LinuxFuseCacheInvalidator {
    fn drop(&mut self) {
        drop(self.tx.take());
        drop(self.self_tx.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        if let Some(self_worker) = self.self_worker.take() {
            let _ = self_worker.join();
        }
    }
}

impl LinuxFuseCacheInvalidator {
    /// Always starts the notification worker threads (even when `ttl == 0` under `Fixed`) so
    /// `[0, EOF]` data page-cache invalidations (`inval_inode(ino, 0, -1)`) stay active without
    /// same-view `flush`/`release` evictions head-of-line-blocking cross-view `inval_entry`.
    pub(crate) fn start(ttl: Duration, policy: TtlPolicy) -> io::Result<Arc<Self>> {
        let (tx, rx) = mpsc::channel::<Batch>();
        let worker = thread::Builder::new()
            .name("epochfs-notify".into())
            .spawn(move || {
                for batch in rx {
                    for group in batch.groups {
                        for target in group.targets {
                            for change in &group.changes {
                                let res = match change {
                                    Change::Inode(ino) => target.inval_inode(*ino, 0, -1),
                                    Change::Entry(parent, name) => {
                                        target.inval_entry(*parent, name)
                                    }
                                };
                                if let Err(e) = res
                                    && !matches!(
                                        e.raw_os_error(),
                                        Some(libc::ENOENT | libc::ENOTCONN)
                                    )
                                {
                                    eprintln!("epochfs: cache invalidation failed: {e}");
                                }
                            }
                        }
                    }
                    let _ = batch.done.send(());
                }
            })?;
        let (self_tx, self_rx) = mpsc::channel::<SelfInval>();
        let self_worker = thread::Builder::new()
            .name("epochfs-self-notify".into())
            .spawn(move || {
                for item in self_rx {
                    if let Some(target) = item.target
                        && let Err(e) = target.inval_inode(item.ino, 0, -1)
                        && !matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENOTCONN))
                    {
                        eprintln!("epochfs: self page-cache invalidation failed: {e}");
                    }
                    let _ = item.done.send(());
                }
            })?;
        Ok(Arc::new(Self {
            ttl,
            policy,
            epochs: RwLock::new(EpochState::default()),
            views: Mutex::default(),
            has_backoff: AtomicBool::new(false),
            backoff_until: Mutex::default(),
            tx: Some(tx),
            worker: Some(worker),
            self_tx: Some(self_tx),
            self_worker: Some(self_worker),
            #[cfg(test)]
            dispatched_batches: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    pub(crate) fn policy(&self) -> TtlPolicy {
        self.policy
    }

    pub(crate) fn metadata_cache_enabled(&self) -> bool {
        self.policy == TtlPolicy::Adaptive || !self.ttl.is_zero()
    }

    fn base_ttl(&self) -> Duration {
        if self.ttl.is_zero() {
            ADAPTIVE_DEFAULT_BASE_TTL
        } else {
            self.ttl
        }
    }

    fn nominal_ttl(&self, tier: CacheTier) -> Duration {
        match self.policy {
            TtlPolicy::Fixed => self.ttl,
            TtlPolicy::Adaptive => match tier {
                CacheTier::Volatile => Duration::ZERO,
                CacheTier::Normal => self.base_ttl(),
                CacheTier::Stable => ADAPTIVE_STABLE_TTL.max(self.base_ttl()),
            },
        }
    }

    pub(crate) fn record_contention_backoff(&self, inos: &[u64], window: Duration) {
        if inos.is_empty() || window.is_zero() {
            return;
        }
        let deadline = Instant::now() + window;
        let mut map = self.backoff_until.lock().unwrap_or_else(|e| e.into_inner());
        for &ino in inos {
            if ino != 0 {
                map.entry(ino)
                    .and_modify(|prev| {
                        if deadline > *prev {
                            *prev = deadline;
                        }
                    })
                    .or_insert(deadline);
            }
        }
        if !map.is_empty() {
            self.has_backoff.store(true, Ordering::Release);
        }
    }

    fn is_backed_off(&self, ino: u64, parent_ino: Option<u64>) -> bool {
        if !self.has_backoff.load(Ordering::Acquire) {
            return false;
        }
        let now = Instant::now();
        let mut map = self.backoff_until.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, deadline| *deadline > now);
        if map.is_empty() {
            self.has_backoff.store(false, Ordering::Release);
            return false;
        }
        (ino != 0 && map.contains_key(&ino))
            || parent_ino.is_some_and(|p| p != 0 && map.contains_key(&p))
    }

    pub(crate) fn ensure_view(&self, view_id: &str) {
        let mut state = self.epochs.write().unwrap_or_else(|e| e.into_inner());
        let seed = state.next_gen;
        state.per_view.entry(view_id.to_owned()).or_insert(seed);
    }

    pub(crate) fn bump_view_epoch(&self, view_id: &str) {
        let mut state = self.epochs.write().unwrap_or_else(|e| e.into_inner());
        state.next_gen = state.next_gen.wrapping_add(1);
        if let Some(ep) = state.per_view.get_mut(view_id) {
            *ep = ep.wrapping_add(1);
        }
    }

    pub(crate) fn epoch(&self, view_id: &str) -> u64 {
        {
            let state = self.epochs.read().unwrap_or_else(|e| e.into_inner());
            if let Some(&ep) = state.per_view.get(view_id) {
                return ep;
            }
        }
        let mut state = self.epochs.write().unwrap_or_else(|e| e.into_inner());
        let seed = state.next_gen;
        *state.per_view.entry(view_id.to_owned()).or_insert(seed)
    }

    // Serialize only publication of a cacheable FUSE reply against starting an
    // invalidation targeting `view_id`. Never hold this guard across a core operation or a notify.
    pub(crate) fn publish_with_tier(
        &self,
        view_id: &str,
        ino: u64,
        parent_ino: Option<u64>,
        tier: CacheTier,
        before: u64,
        reply: impl FnOnce(Duration),
    ) {
        let nominal = self.nominal_ttl(tier);
        if nominal.is_zero()
            || (self.policy == TtlPolicy::Adaptive && self.is_backed_off(ino, parent_ino))
        {
            reply(Duration::ZERO);
            return;
        }
        let state = self.epochs.read().unwrap_or_else(|e| e.into_inner());
        let unchanged = state
            .per_view
            .get(view_id)
            .is_some_and(|&current| current == before);
        reply(if unchanged { nominal } else { Duration::ZERO });
    }

    #[cfg(test)]
    pub(crate) fn publish(&self, view_id: &str, before: u64, reply: impl FnOnce(Duration)) {
        self.publish_with_tier(view_id, 0, None, CacheTier::Normal, before, reply);
    }

    /// Evicts attributes and `[0, EOF]` page cache on `view_id` itself after a dirty handle seals.
    /// Offloads `/dev/fuse` `inval_inode` onto the dedicated `epochfs-self-notify` worker with a
    /// bounded [`NOTIFY_ACK_TIMEOUT`] wait so FUSE `flush`/`fsync`/`release` callbacks never
    /// deadlock against in-flight kernel page/folio locks.
    /// Returns `true` if the eviction completed synchronously within the timeout.
    pub(crate) fn invalidate_self_inode(&self, view_id: &str, ino: u64) -> bool {
        if ino == 0 {
            return true;
        }
        {
            let mut state = self.epochs.write().unwrap_or_else(|e| e.into_inner());
            state.next_gen = state.next_gen.wrapping_add(1);
            if let Some(ep) = state.per_view.get_mut(view_id) {
                *ep = ep.wrapping_add(1);
            }
        }
        let target = {
            let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
            views.get(view_id).cloned()
        };
        let Some(target) = target else {
            return true;
        };
        let (done, ack) = mpsc::channel();
        if self.self_tx.as_ref().is_none_or(|tx| {
            tx.send(SelfInval {
                target: Some(target),
                ino,
                done,
            })
            .is_err()
        }) {
            return false;
        }
        #[cfg(test)]
        self.dispatched_batches.fetch_add(1, Ordering::Relaxed);
        if ack.recv_timeout(NOTIFY_ACK_TIMEOUT).is_err() {
            self.record_contention_backoff(&[ino], CONTENTION_BACKOFF_WINDOW);
            eprintln!("epochfs: same-view page-cache invalidation delayed");
            return false;
        }
        true
    }

    fn advance_many(&self, exclude_views: &[Option<&str>]) {
        if exclude_views.is_empty() {
            return;
        }
        let mut state = self.epochs.write().unwrap_or_else(|e| e.into_inner());
        for &exclude_view in exclude_views {
            state.next_gen = state.next_gen.wrapping_add(1);
            for (view_id, epoch) in &mut state.per_view {
                if Some(view_id.as_str()) != exclude_view {
                    *epoch = epoch.wrapping_add(1);
                }
            }
        }
    }

    pub(crate) fn register(self: &Arc<Self>, id: &str, notify: Notifier) -> Registration {
        self.ensure_view(id);
        self.views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_owned(), notify);
        Registration(Arc::clone(self), id.into())
    }

    /// Waits on the control-plane thread until all queued invalidations have been flushed to `/dev/fuse`.
    pub(crate) fn sync_barrier(&self) {
        if let Some(ref tx) = self.tx {
            let (done, ack) = mpsc::channel();
            if tx
                .send(Batch {
                    groups: Vec::new(),
                    done,
                })
                .is_ok()
                && ack.recv_timeout(Duration::from_secs(10)).is_err()
            {
                eprintln!("epochfs: control cache invalidation barrier delayed");
            }
        }
        if let Some(ref self_tx) = self.self_tx {
            let (done, ack) = mpsc::channel();
            if self_tx
                .send(SelfInval {
                    target: None,
                    ino: 0,
                    done,
                })
                .is_ok()
                && ack.recv_timeout(Duration::from_secs(10)).is_err()
            {
                eprintln!("epochfs: self cache invalidation barrier delayed");
            }
        }
    }

    fn dispatch_groups(&self, raw_groups: Vec<(Option<&str>, Vec<Change>)>) {
        if raw_groups.is_empty() {
            return;
        }
        // Single-view zero-notify fast path: when at most one view exists and every invalidation
        // excludes it, skip epoch writes and notify queue traffic altogether.
        let sole_registered: Option<Option<String>> = {
            let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
            if views.len() > 1 {
                None
            } else {
                Some(views.keys().next().cloned())
            }
        };
        if let Some(sole_reg) = sole_registered {
            let skip_all = {
                let epochs = self.epochs.read().unwrap_or_else(|e| e.into_inner());
                if epochs.per_view.len() > 1 {
                    false
                } else {
                    let sole = sole_reg
                        .as_deref()
                        .or_else(|| epochs.per_view.keys().next().map(String::as_str));
                    raw_groups.iter().all(|(ex, _)| ex.is_some() && *ex == sole)
                }
            };
            if skip_all {
                return;
            }
        }

        let excludes: Vec<Option<&str>> = raw_groups.iter().map(|(ex, _)| *ex).collect();
        self.advance_many(&excludes);

        let (groups, affected_inos): (Vec<TargetedChanges>, Vec<u64>) = {
            let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
            if views.is_empty() {
                return;
            }
            let mut out = Vec::with_capacity(raw_groups.len());
            let mut inos = Vec::new();
            for (exclude_view, changes) in raw_groups {
                if changes.is_empty() {
                    continue;
                }
                let targets: Vec<Notifier> = views
                    .iter()
                    .filter(|(other, _)| Some(other.as_str()) != exclude_view)
                    .map(|(_, notify)| notify.clone())
                    .collect();
                if !targets.is_empty() {
                    for ch in &changes {
                        match *ch {
                            Change::Inode(ino) | Change::Entry(ino, _) => inos.push(ino),
                        }
                    }
                    out.push(TargetedChanges { targets, changes });
                }
            }
            (out, inos)
        };
        if groups.is_empty() {
            return;
        }
        let (done, ack) = mpsc::channel();
        if self
            .tx
            .as_ref()
            .is_none_or(|tx| tx.send(Batch { groups, done }).is_err())
        {
            eprintln!("epochfs: cache notification worker unavailable");
            return;
        }
        #[cfg(test)]
        self.dispatched_batches.fetch_add(1, Ordering::Relaxed);
        // Concurrent operations can hold each other's kernel directory locks. Let
        // the FUSE request loop make progress if a notification waits >50ms; the queued work still runs.
        if ack.recv_timeout(NOTIFY_ACK_TIMEOUT).is_err() {
            self.record_contention_backoff(&affected_inos, CONTENTION_BACKOFF_WINDOW);
            eprintln!("epochfs: cross-view cache invalidation delayed");
        }
    }
}

fn coalesce_changes_for_group(ops: &[&CacheInvalidationOp]) -> Vec<Change> {
    let mut entries: Vec<Change> = Vec::new();
    let mut seen_entries: HashSet<(u64, OsString)> = HashSet::new();
    let mut inodes: Vec<u64> = Vec::new();
    let mut seen_inodes: HashSet<u64> = HashSet::new();

    for op in ops {
        match op {
            CacheInvalidationOp::Entry {
                parent_ino, name, ..
            } => {
                if *parent_ino == 0 || name.is_empty() {
                    continue;
                }
                if seen_entries.insert((*parent_ino, name.clone())) {
                    entries.push(Change::Entry(*parent_ino, name.clone()));
                }
                if seen_inodes.insert(*parent_ino) {
                    inodes.push(*parent_ino);
                }
            }
            CacheInvalidationOp::Inode { ino, .. } => {
                if *ino == 0 {
                    continue;
                }
                if seen_inodes.insert(*ino) {
                    inodes.push(*ino);
                }
            }
        }
    }

    entries.extend(inodes.into_iter().map(Change::Inode));
    entries
}

impl KernelCacheInvalidator for LinuxFuseCacheInvalidator {
    fn invalidate_inode(&self, exclude_view: Option<&str>, ino: u64) {
        if ino == 0 {
            return;
        }
        self.dispatch_groups(vec![(exclude_view, vec![Change::Inode(ino)])]);
    }

    fn invalidate_entry(&self, exclude_view: Option<&str>, parent_ino: u64, name: &OsStr) {
        if parent_ino == 0 || name.is_empty() {
            return;
        }
        self.dispatch_groups(vec![(
            exclude_view,
            vec![
                Change::Entry(parent_ino, name.into()),
                Change::Inode(parent_ino),
            ],
        )]);
    }

    fn invalidate_batch(&self, ops: &[CacheInvalidationOp]) {
        if ops.is_empty() {
            return;
        }
        let mut group_order: Vec<Option<&str>> = Vec::new();
        let mut grouped_ops: Vec<Vec<&CacheInvalidationOp>> = Vec::new();
        for op in ops {
            let ex = match op {
                CacheInvalidationOp::Inode { exclude_view, .. }
                | CacheInvalidationOp::Entry { exclude_view, .. } => exclude_view.as_deref(),
            };
            if let Some(pos) = group_order.iter().position(|&k| k == ex) {
                grouped_ops[pos].push(op);
            } else {
                group_order.push(ex);
                grouped_ops.push(vec![op]);
            }
        }
        let raw_groups: Vec<(Option<&str>, Vec<Change>)> = group_order
            .into_iter()
            .zip(grouped_ops)
            .filter_map(|(ex, slice)| {
                let changes = coalesce_changes_for_group(&slice);
                (!changes.is_empty()).then_some((ex, changes))
            })
            .collect();
        self.dispatch_groups(raw_groups);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_view_epochs_preserve_originator_ttl_and_invalidate_siblings_and_broadcast() {
        let ttl = Duration::from_millis(1000);
        let cache = LinuxFuseCacheInvalidator::start(ttl, TtlPolicy::Fixed).unwrap();

        cache.ensure_view("primary");
        cache.ensure_view("view-a");
        cache.ensure_view("view-b");

        let ep_primary_0 = cache.epoch("primary");
        let ep_a_0 = cache.epoch("view-a");
        let ep_b_0 = cache.epoch("view-b");

        // Mutation originating on `view-b` advances `primary` and `view-a`, NOT `view-b`.
        cache.invalidate_entry(Some("view-b"), 2, OsStr::new("new_dir"));
        assert_eq!(cache.epoch("view-b"), ep_b_0);
        assert_ne!(cache.epoch("view-a"), ep_a_0);
        assert_ne!(cache.epoch("primary"), ep_primary_0);

        let mut published_b = None;
        cache.publish("view-b", ep_b_0, |d| published_b = Some(d));
        assert_eq!(published_b, Some(ttl));

        let mut published_a = None;
        cache.publish("view-a", ep_a_0, |d| published_a = Some(d));
        assert_eq!(published_a, Some(Duration::ZERO));

        // Control-plane broadcast (`exclude_view = None`) advances ALL views including `view-b`.
        let ep_a_1 = cache.epoch("view-a");
        let ep_b_1 = cache.epoch("view-b");
        cache.invalidate_batch(&[
            CacheInvalidationOp::Entry {
                exclude_view: None,
                parent_ino: 2,
                name: OsString::from("restored.rs"),
            },
            CacheInvalidationOp::Inode {
                exclude_view: None,
                ino: 42,
            },
        ]);
        assert_ne!(cache.epoch("view-a"), ep_a_1);
        assert_ne!(cache.epoch("view-b"), ep_b_1);
        cache.publish("view-b", ep_b_1, |d| published_b = Some(d));
        assert_eq!(published_b, Some(Duration::ZERO));
        cache.sync_barrier();
    }

    #[test]
    fn coalesce_changes_deduplicates_parent_inodes_across_sidecars_and_thousand_file_restore() {
        let mut ops = Vec::with_capacity(2005);
        // Simulate conflict sidecar pattern (`Entry(None, parent, sc)` + `Inode(None, parent)`)
        // plus a 1,000-file control-plane restore inside the same directory `parent_ino = 7`.
        ops.push(CacheInvalidationOp::Entry {
            exclude_view: None,
            parent_ino: 7,
            name: OsString::from("item.txt.epochfs-conflict.sess-a.1"),
        });
        ops.push(CacheInvalidationOp::Inode {
            exclude_view: None,
            ino: 7,
        });
        for i in 0..1000u64 {
            ops.push(CacheInvalidationOp::Entry {
                exclude_view: None,
                parent_ino: 7,
                name: OsString::from(format!("f_{i}.rs")),
            });
            ops.push(CacheInvalidationOp::Inode {
                exclude_view: None,
                ino: 100 + i,
            });
        }
        let refs: Vec<&CacheInvalidationOp> = ops.iter().collect();
        let changes = coalesce_changes_for_group(&refs);
        let parent_inode_count = changes.iter().filter(|c| **c == Change::Inode(7)).count();
        assert_eq!(
            parent_inode_count, 1,
            "duplicate parent Change::Inode(7) must coalesce to 1"
        );
        let entry_count = changes
            .iter()
            .filter(|c| matches!(c, Change::Entry(7, _)))
            .count();
        assert_eq!(entry_count, 1001);

        let cache = LinuxFuseCacheInvalidator::start(Duration::from_millis(1000), TtlPolicy::Fixed)
            .unwrap();
        cache.ensure_view("primary");
        cache.invalidate_batch(&ops);
        cache.sync_barrier();
    }

    #[test]
    fn adaptive_policy_tiers_backoff_recovery_and_single_view_fast_path() {
        // Fixed TTL 0 still starts the invalidator worker for page-cache eviction while publishing 0ms.
        let fixed0 = LinuxFuseCacheInvalidator::start(Duration::ZERO, TtlPolicy::Fixed).unwrap();
        fixed0.ensure_view("primary");
        let ep0 = fixed0.epoch("primary");
        let mut got = None;
        fixed0.publish_with_tier("primary", 10, Some(1), CacheTier::Stable, ep0, |d| {
            got = Some(d)
        });
        assert_eq!(got, Some(Duration::ZERO));
        assert!(!fixed0.metadata_cache_enabled());
        // Single-view self-excluded invalidation skips epoch mutation and worker dispatch.
        fixed0.invalidate_inode(Some("primary"), 10);
        assert_eq!(fixed0.epoch("primary"), ep0);
        assert_eq!(fixed0.dispatched_batches.load(Ordering::Relaxed), 0);

        // Adaptive with attr_ttl=0 defaults base_ttl to 1,000 ms and Stable to 3,000 ms.
        let adaptive =
            LinuxFuseCacheInvalidator::start(Duration::ZERO, TtlPolicy::Adaptive).unwrap();
        assert!(adaptive.metadata_cache_enabled());
        adaptive.ensure_view("primary");
        let ep = adaptive.epoch("primary");
        let check = |ino: u64, parent: Option<u64>, tier: CacheTier| {
            let mut out = Duration::MAX;
            adaptive.publish_with_tier("primary", ino, parent, tier, ep, |d| out = d);
            out
        };
        assert_eq!(check(11, Some(1), CacheTier::Volatile), Duration::ZERO);
        assert_eq!(
            check(12, Some(1), CacheTier::Normal),
            Duration::from_millis(1000)
        );
        assert_eq!(
            check(13, Some(1), CacheTier::Stable),
            Duration::from_millis(3000)
        );

        // Contention backoff forces affected inode & directory children to 0ms, then recovers.
        adaptive.record_contention_backoff(&[77], Duration::from_millis(40));
        assert_eq!(check(77, Some(1), CacheTier::Normal), Duration::ZERO);
        assert_eq!(check(88, Some(77), CacheTier::Stable), Duration::ZERO);
        assert_eq!(
            check(99, Some(1), CacheTier::Normal),
            Duration::from_millis(1000),
            "unrelated inode must stay cached during localized contention backoff"
        );
        thread::sleep(Duration::from_millis(60));
        assert_eq!(
            check(77, Some(1), CacheTier::Normal),
            Duration::from_millis(1000)
        );
        assert_eq!(
            check(88, Some(77), CacheTier::Stable),
            Duration::from_millis(3000)
        );
    }
}
