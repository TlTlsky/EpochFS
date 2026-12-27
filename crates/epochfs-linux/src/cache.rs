//! One notifier set per mounted branch. No core or registry lock crosses a /dev/fuse write.
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fuser::Notifier;

#[derive(Clone, Debug)]
pub(crate) enum Change {
    Inode(u64),
    Entry(u64, OsString),
}

#[derive(Debug)]
struct View {
    notify: Notifier,
    // Remember names even after restore has removed the old inode from the core table.
    names: HashMap<u64, (u64, OsString, u64)>,
}

#[derive(Debug)]
struct Batch {
    targets: Vec<Notifier>,
    changes: Vec<Change>,
    done: mpsc::Sender<()>,
}

#[derive(Debug)]
pub(crate) struct LinuxFuseCacheInvalidator {
    ttl: Duration,
    epoch: RwLock<u64>,
    views: Mutex<HashMap<String, View>>,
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
                    for target in batch.targets {
                        for change in &batch.changes {
                            let res = match change {
                                Change::Inode(ino) => target.inval_inode(*ino, 0, 0),
                                Change::Entry(parent, name) => target.inval_entry(*parent, name),
                            };
                            if let Err(e) = res
                                && !matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENOTCONN))
                            {
                                eprintln!("epochfs: cache invalidation failed: {e}");
                            }
                        }
                    }
                    let _ = batch.done.send(());
                }
            })?;
        Ok(Some(Arc::new(Self {
            ttl,
            epoch: RwLock::new(0),
            views: Mutex::default(),
            tx: Some(tx),
            worker: Some(worker),
        })))
    }

    pub(crate) fn epoch(&self) -> u64 {
        *self.epoch.read().unwrap_or_else(|e| e.into_inner())
    }

    // Serialize only publication of a cacheable FUSE reply against starting an
    // invalidation. Never hold this guard across a core operation or a notify.
    pub(crate) fn publish(&self, before: u64, reply: impl FnOnce(Duration)) {
        let current = self.epoch.read().unwrap_or_else(|e| e.into_inner());
        reply(if *current == before {
            self.ttl
        } else {
            Duration::ZERO
        });
    }

    fn advance(&self) {
        let mut epoch = self.epoch.write().unwrap_or_else(|e| e.into_inner());
        *epoch = epoch.wrapping_add(1);
    }

    pub(crate) fn register(self: &Arc<Self>, id: &str, notify: Notifier) -> Registration {
        self.views.lock().unwrap_or_else(|e| e.into_inner()).insert(
            id.to_owned(),
            View {
                notify,
                names: HashMap::new(),
            },
        );
        Registration(Arc::clone(self), id.into())
    }

    pub(crate) fn remember(&self, id: &str, ino: u64, parent: u64, name: &OsStr) {
        if let Some(view) = self
            .views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(id)
        {
            let item = view
                .names
                .entry(ino)
                .or_insert_with(|| (parent, name.into(), 0));
            item.2 += 1;
        }
    }

    pub(crate) fn forget(&self, id: &str, ino: u64, count: u64) {
        if let Some(view) = self
            .views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(id)
            && let Some(item) = view.names.get_mut(&ino)
        {
            item.2 = item.2.saturating_sub(count);
            if item.2 == 0 {
                view.names.remove(&ino);
            }
        }
    }

    pub(crate) fn moved(&self, ino: u64, parent: u64, name: &OsStr) {
        for view in self
            .views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values_mut()
        {
            if let Some(item) = view.names.get_mut(&ino) {
                item.0 = parent;
                item.1 = name.into();
            }
        }
    }

    pub(crate) fn siblings(&self, id: &str, changes: Vec<Change>) {
        self.advance();
        let targets = self
            .views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(other, _)| other.as_str() != id)
            .map(|(_, view)| view.notify.clone())
            .collect();
        self.dispatch(targets, changes, false);
    }

    // Control operations are rare and can change a whole subtree or remove a sidecar.
    // Flush every live positive lookup, including the previous names of replaced files.
    pub(crate) fn invalidate_all(&self) {
        self.advance();
        let mut changes = vec![Change::Inode(1)];
        let mut targets = Vec::new();
        {
            let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
            for view in views.values() {
                targets.push(view.notify.clone());
                for (&ino, (parent, name, _)) in &view.names {
                    changes.push(Change::Inode(ino));
                    changes.push(Change::Entry(*parent, name.clone()));
                }
            }
        }
        self.dispatch(targets, changes, true);
    }

    fn dispatch(&self, targets: Vec<Notifier>, changes: Vec<Change>, control: bool) {
        if targets.is_empty() {
            return;
        }
        let (done, ack) = mpsc::channel();
        if self
            .tx
            .as_ref()
            .unwrap()
            .send(Batch {
                targets,
                changes,
                done,
            })
            .is_err()
        {
            eprintln!("epochfs: cache notification worker unavailable");
            return;
        }
        if control {
            if ack.recv_timeout(Duration::from_secs(10)).is_err() {
                eprintln!("epochfs: control cache invalidation delayed");
            }
        } else {
            // Concurrent operations can hold each other's kernel directory locks. Let
            // the request loop make progress in this case; the queued work still runs.
            if ack.recv_timeout(Duration::from_millis(20)).is_err() {
                eprintln!("epochfs: cross-view cache invalidation delayed");
            }
        }
    }
}
