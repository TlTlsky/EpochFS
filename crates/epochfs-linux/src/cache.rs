//! One notifier set per mounted branch implementing [`KernelCacheInvalidator`].
//! No core or registry lock ever crosses a `/dev/fuse` write.
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::io;
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use epochfs_core::platform::{CacheInvalidationOp, KernelCacheInvalidator};
use fuser::Notifier;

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

#[derive(Debug, Default)]
struct EpochState {
    next_gen: u64,
    per_view: HashMap<String, u64>,
}

#[derive(Debug)]
pub(crate) struct LinuxFuseCacheInvalidator {
    ttl: Duration,
    epochs: RwLock<EpochState>,
    views: Mutex<HashMap<String, Notifier>>,
    tx: Option<mpsc::Sender<Batch>>,
    worker: Option<JoinHandle<()>>,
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
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl LinuxFuseCacheInvalidator {
    pub(crate) fn start(ttl: Duration) -> io::Result<Option<Arc<Self>>> {
        if ttl.is_zero() {
            return Ok(None);
        }
        let (tx, rx) = mpsc::channel::<Batch>();
        let worker = thread::Builder::new()
            .name("epochfs-notify".into())
            .spawn(move || {
                for batch in rx {
                    for group in batch.groups {
                        for target in group.targets {
                            for change in &group.changes {
                                let res = match change {
                                    Change::Inode(ino) => target.inval_inode(*ino, 0, 0),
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
        Ok(Some(Arc::new(Self {
            ttl,
            epochs: RwLock::new(EpochState::default()),
            views: Mutex::default(),
            tx: Some(tx),
            worker: Some(worker),
        })))
    }

    pub(crate) fn ensure_view(&self, view_id: &str) {
        let mut state = self.epochs.write().unwrap_or_else(|e| e.into_inner());
        let seed = state.next_gen;
        state.per_view.entry(view_id.to_owned()).or_insert(seed);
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
    pub(crate) fn publish(&self, view_id: &str, before: u64, reply: impl FnOnce(Duration)) {
        let state = self.epochs.read().unwrap_or_else(|e| e.into_inner());
        let unchanged = state
            .per_view
            .get(view_id)
            .is_some_and(|&current| current == before);
        reply(if unchanged { self.ttl } else { Duration::ZERO });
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
        let Some(ref tx) = self.tx else {
            return;
        };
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

    fn dispatch_groups(&self, raw_groups: Vec<(Option<&str>, Vec<Change>)>) {
        if raw_groups.is_empty() {
            return;
        }
        let excludes: Vec<Option<&str>> = raw_groups.iter().map(|(ex, _)| *ex).collect();
        self.advance_many(&excludes);

        let groups: Vec<TargetedChanges> = {
            let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
            if views.is_empty() {
                return;
            }
            let mut out = Vec::with_capacity(raw_groups.len());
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
                    out.push(TargetedChanges { targets, changes });
                }
            }
            out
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
        // Concurrent operations can hold each other's kernel directory locks. Let
        // the FUSE request loop make progress if a notification waits >20ms; the queued work still runs.
        if ack.recv_timeout(Duration::from_millis(20)).is_err() {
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
        let cache = LinuxFuseCacheInvalidator::start(ttl)
            .unwrap()
            .expect("non-zero ttl starts invalidator");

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

        let cache = LinuxFuseCacheInvalidator::start(Duration::from_millis(1000))
            .unwrap()
            .unwrap();
        cache.ensure_view("primary");
        cache.invalidate_batch(&ops);
        cache.sync_barrier();
    }
}
