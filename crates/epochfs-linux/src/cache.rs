//! One notifier set per mounted branch implementing [`KernelCacheInvalidator`].
//! No core or registry lock ever crosses a `/dev/fuse` write.
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use epochfs_core::platform::KernelCacheInvalidator;
use fuser::Notifier;

#[derive(Clone, Debug)]
enum Change {
    Inode(u64),
    Entry(u64, OsString),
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
                targets: Vec::new(),
                changes: Vec::new(),
                done,
            })
            .is_ok()
            && ack.recv_timeout(Duration::from_secs(10)).is_err()
        {
            eprintln!("epochfs: control cache invalidation barrier delayed");
        }
    }

    fn dispatch(&self, exclude_view: Option<&str>, changes: Vec<Change>) {
        self.advance();
        let targets: Vec<Notifier> = self
            .views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(other, _)| Some(other.as_str()) != exclude_view)
            .map(|(_, notify)| notify.clone())
            .collect();
        if targets.is_empty() {
            return;
        }
        let (done, ack) = mpsc::channel();
        if self
            .tx
            .as_ref()
            .is_none_or(|tx| {
                tx.send(Batch {
                    targets,
                    changes,
                    done,
                })
                .is_err()
            })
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

impl KernelCacheInvalidator for LinuxFuseCacheInvalidator {
    fn invalidate_inode(&self, exclude_view: Option<&str>, ino: u64) {
        self.dispatch(exclude_view, vec![Change::Inode(ino)]);
    }

    fn invalidate_entry(&self, exclude_view: Option<&str>, parent_ino: u64, name: &OsStr) {
        self.dispatch(
            exclude_view,
            vec![
                Change::Entry(parent_ino, name.into()),
                Change::Inode(parent_ino),
            ],
        );
    }
}
