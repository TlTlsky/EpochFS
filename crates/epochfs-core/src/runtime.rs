//! Platform-independent VFS runtime state machines, attribution caches, and control protocols.
//!
//! This module intentionally avoids any OS-specific runtime dependencies
//! so that multi-view inode allocation, write-coalescer commit coordination, short-lived PID
//! attribution caching, session records, and daemon control protocols are shared across all
//! platform adapters.

use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::cas::CasStore;
use crate::coalesce::{CoalescedCommit, DraftEvent, WriteCoalescer};
use crate::model::{
    ActorId, BranchId, CheckpointRecord, ConflictKeepStrategy, ConflictResolveReport, ContentHash,
    EpochError, EvidenceSource, FileState, InFlightHandleInfo, JournalLockStats, LookupKind,
    OpKind, ReadLookup, ReadSetEntry, ReadSources, RelPath, RestoreReport, Result, Seq, SessionId,
    ToolContext, TrustLevel, WorkspaceEvent,
};
use crate::platform::{AttributedIdentity, KernelCacheInvalidator, NoopCacheInvalidator};
use crate::staging::DeferredCasBlob;
use crate::wal_meta::{
    FormatVersion, Journal, JournalLockMetrics, MetaDb, ReadBatch, ReadsetGap, ReadsetGapReason,
    SnapshotJob,
};

/// Root logical inode identifier (`1`, matching `FUSE_ROOT_ID = 1`) mapped to `PathBuf::new()`.
pub const ROOT_INODE_ID: u64 = 1;

/// Default capacity of the bounded short-lived PID attribution LRU cache.
pub const DEFAULT_PID_CACHE_CAPACITY: usize = 4096;

/// Default time-to-live for cached PID attribution entries.
pub const DEFAULT_PID_CACHE_TTL: Duration = Duration::from_secs(5);

/// Pending ReadSet entry count threshold triggering an immediate background batch flush.
pub const READSET_BATCH_CAP: usize = 256;

/// Default periodic flush interval for [`PendingReadSetBuffer`] when write coalescing is zero.
pub const DEFAULT_READSET_FLUSH_INTERVAL: Duration = Duration::from_millis(200);

// ---------------------------------------------------------------------------
// 1. Workspace-wide shared logical inode table (`SharedInodeTable`)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct InodeEntry {
    rel: PathBuf,
    pins: AtomicU64,
}

#[derive(Debug)]
struct InodeTableInner {
    ino_to_entry: HashMap<u64, InodeEntry>,
    rel_to_ino: BTreeMap<PathBuf, u64>,
    // Always take this leaf mutex inside the table read lock. Allocation holds the
    // table write lock and transfers any earlier pins without acquiring the mutex.
    unmapped_pins: Mutex<HashMap<u64, u64>>,
}

impl InodeTableInner {
    fn new() -> Self {
        Self {
            ino_to_entry: HashMap::from([(
                ROOT_INODE_ID,
                InodeEntry {
                    rel: PathBuf::new(),
                    pins: AtomicU64::new(0),
                },
            )]),
            rel_to_ino: BTreeMap::from([(PathBuf::new(), ROOT_INODE_ID)]),
            unmapped_pins: Mutex::new(HashMap::new()),
        }
    }

    fn is_pinned(&self, ino: u64) -> bool {
        self.ino_to_entry
            .get(&ino)
            .is_some_and(|e| e.pins.load(Ordering::Acquire) > 0)
    }

    fn is_live_in_tree(&self, ino: u64) -> bool {
        if ino == ROOT_INODE_ID {
            return true;
        }
        self.ino_to_entry
            .get(&ino)
            .is_some_and(|entry| self.rel_to_ino.get(&entry.rel) == Some(&ino))
    }

    fn collect_live_prefix(&self, prefix: &Path) -> Vec<(u64, PathBuf)> {
        self.rel_to_ino
            .range(prefix.to_path_buf()..)
            .take_while(|(p, _)| p.starts_with(prefix))
            .map(|(p, &ino)| (ino, p.clone()))
            .collect()
    }

    fn remap_entries(&mut self, entries: Vec<(u64, PathBuf)>, from: &Path, to: &Path) {
        for (ino, p) in entries {
            let updated = match p.strip_prefix(from) {
                Ok(suffix) if !suffix.as_os_str().is_empty() => to.join(suffix),
                _ => to.to_path_buf(),
            };
            if let Some(entry) = self.ino_to_entry.get_mut(&ino) {
                entry.rel = updated.clone();
            } else {
                self.ino_to_entry.insert(
                    ino,
                    InodeEntry {
                        rel: updated.clone(),
                        pins: AtomicU64::new(0),
                    },
                );
            }
            self.rel_to_ino.insert(updated, ino);
        }
    }
}

/// Thread-safe logical inode table shared across all VFS views of a workspace.
///
/// Sharing a single `Arc<SharedInodeTable>` across primary and secondary views guarantees:
/// - Accessing the same workspace-relative path from different views resolves to the exact same
///   logical `InodeId`.
/// - Distinct files never collide on the same `InodeId`.
/// - Live tree entries keep stable `rel <-> ino` mappings across kernel `FORGET` callbacks, while
///   unlinked or rename-overwritten orphaned inodes stay resolvable via `get_rel(ino)` as long as
///   any view pins them (`pin`/`unpin`) and are reclaimed automatically once their pin count
///   reaches zero.
///
/// Pure in-memory leaf lock: uses an `RwLock` for shared read-side path/inode lookups and
/// decoupled per-entry atomic pin counts so `get_live_rel`/`get_ino`/`is_live`, existing-path
/// `get_or_alloc`, `pin`, and live `unpin` never contend on a write lock.
#[derive(Debug)]
pub struct SharedInodeTable {
    inner: RwLock<InodeTableInner>,
    next_ino: AtomicU64,
}

impl Default for SharedInodeTable {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedInodeTable {
    /// Creates a new [`SharedInodeTable`] pre-populated with [`ROOT_INODE_ID`] (`1 <-> ""`).
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(InodeTableInner::new()),
            next_ino: AtomicU64::new(ROOT_INODE_ID + 1),
        }
    }

    /// Resolves the current workspace-relative path for `ino` (including pinned unlinked orphans
    /// retained for diagnostic inspection).
    #[must_use]
    pub fn get_rel(&self, ino: u64) -> Option<PathBuf> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.ino_to_entry.get(&ino).map(|e| e.rel.clone())
    }

    /// Returns `true` iff `ino` is [`ROOT_INODE_ID`] or is currently bound to a live path in the
    /// workspace directory tree (`ino_to_entry[ino].rel == rel` and `rel_to_ino[rel] == ino`).
    ///
    /// Returns `false` immediately across all VFS views as soon as any view unlinks `ino` or
    /// overwrites it via `rename`, even while open handles or kernel `nlookup` pins remain held.
    #[must_use]
    pub fn is_live(&self, ino: u64) -> bool {
        if ino == ROOT_INODE_ID {
            return true;
        }
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.is_live_in_tree(ino)
    }

    /// Resolves the live workspace-relative path for `ino`, returning `None` if `ino` has been
    /// unlinked or overwritten by `rename` in any view.
    ///
    /// Normal renames and `RENAME_EXCHANGE` swaps keep `ino` live at its updated path.
    #[must_use]
    pub fn get_live_rel(&self, ino: u64) -> Option<PathBuf> {
        if ino == ROOT_INODE_ID {
            return Some(PathBuf::new());
        }
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let entry = guard.ino_to_entry.get(&ino)?;
        (guard.rel_to_ino.get(&entry.rel) == Some(&ino)).then(|| entry.rel.clone())
    }

    /// Resolves the live logical inode number currently bound to `rel` in the directory tree.
    #[must_use]
    pub fn get_ino(&self, rel: &Path) -> Option<u64> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.rel_to_ino.get(rel).copied()
    }

    /// Collects all live `(ino, rel)` entries equal to or nested under `prefix`.
    #[must_use]
    pub fn collect_prefix_entries(&self, prefix: &Path) -> Vec<(u64, PathBuf)> {
        if prefix.as_os_str().is_empty() {
            return Vec::new();
        }
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.collect_live_prefix(prefix)
    }

    /// Returns the existing logical inode for `rel` (under a shared read lock with zero path
    /// allocation), or allocates a fresh monotonically increasing one under a write lock.
    #[must_use]
    pub fn get_or_alloc_ref(&self, rel: &Path) -> u64 {
        self.get_ino(rel)
            .unwrap_or_else(|| self.allocate_after_miss(rel.to_path_buf()))
    }

    /// Returns the existing logical inode for `rel`, or allocates a fresh monotonically increasing one.
    #[must_use]
    pub fn get_or_alloc(&self, rel: PathBuf) -> u64 {
        self.get_ino(&rel)
            .unwrap_or_else(|| self.allocate_after_miss(rel))
    }

    fn allocate_after_miss(&self, rel: PathBuf) -> u64 {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if let Some(&ino) = guard.rel_to_ino.get(&rel) {
            return ino;
        }
        let ino = self.next_ino.fetch_add(1, Ordering::Relaxed);
        let pins = guard
            .unmapped_pins
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&ino)
            .unwrap_or(0);
        guard.ino_to_entry.insert(
            ino,
            InodeEntry {
                rel: rel.clone(),
                pins: AtomicU64::new(pins),
            },
        );
        guard.rel_to_ino.insert(rel, ino);
        ino
    }

    /// Returns the live inode for `rel` if present, or allocates an ephemeral inode id without
    /// inserting into the path map (used by `readdir` entry enumeration prior to `lookup`).
    #[must_use]
    pub fn peek_or_alloc_ephemeral(&self, rel: &Path) -> u64 {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if let Some(&ino) = guard.rel_to_ino.get(rel) {
            return ino;
        }
        self.next_ino.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns an inode number that belongs to no path and never will.
    pub(crate) fn alloc_unnamed(&self) -> u64 {
        self.next_ino.fetch_add(1, Ordering::Relaxed)
    }

    /// Increments the active reference count for `ino` (e.g. when a view's `nlookup` transitions
    /// `0 -> 1` or opens a file handle) using a shared read lock and atomic counter.
    pub fn pin(&self, ino: u64) {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.ino_to_entry.get(&ino) {
            let mut cur = entry.pins.load(Ordering::Acquire);
            while let Err(next) = entry.pins.compare_exchange_weak(
                cur,
                cur.saturating_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                cur = next;
            }
            return;
        }
        let mut unmapped = guard
            .unmapped_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = unmapped.entry(ino).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    /// Decrements the active reference count for `ino` without taking a write lock on the common
    /// live-inode or `pins > 1` path.
    ///
    /// When the pin count reaches `0`:
    /// - If `ino` is still bound to its path in `rel_to_ino`, the `rel <-> ino` mapping is
    ///   preserved so logical `InodeId`s remain stable across `FORGET`.
    /// - If `ino` was orphaned by `unlink`/`rmdir` or overwritten by `rename`, its entry in
    ///   `ino_to_entry` is reclaimed automatically under a double-checked write lock.
    pub fn unpin(&self, ino: u64) {
        let needs_reclaim = {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.ino_to_entry.get(&ino) {
                let mut cur = entry.pins.load(Ordering::Acquire);
                while let Err(next) = entry.pins.compare_exchange_weak(
                    cur,
                    cur.saturating_sub(1),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    cur = next;
                }
                let now_zero = cur <= 1;
                now_zero && ino != ROOT_INODE_ID && !guard.is_live_in_tree(ino)
            } else {
                let mut unmapped = guard
                    .unmapped_pins
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(count) = unmapped.get_mut(&ino) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        unmapped.remove(&ino);
                    }
                }
                return;
            }
        };
        if needs_reclaim {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            if !guard.is_pinned(ino) && !guard.is_live_in_tree(ino) {
                guard.ino_to_entry.remove(&ino);
            }
        }
    }

    /// Returns the current pin count of `ino`.
    #[must_use]
    pub fn pin_count(&self, ino: u64) -> u64 {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.ino_to_entry.get(&ino) {
            return entry.pins.load(Ordering::Acquire);
        }
        guard
            .unmapped_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&ino)
            .copied()
            .unwrap_or(0)
    }

    /// Removes `rel` from `rel_to_ino` (on `unlink` or `rmdir`).
    ///
    /// If the corresponding `ino` has `pins == 0`, it is also removed from `ino_to_entry`
    /// immediately; otherwise `ino_to_entry` is retained until the last holder calls [`Self::unpin`].
    pub fn remove_path(&self, rel: &Path) -> Option<u64> {
        if rel.as_os_str().is_empty() {
            return None;
        }
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let ino = guard.rel_to_ino.remove(rel)?;
        if ino != ROOT_INODE_ID && !guard.is_pinned(ino) {
            guard.ino_to_entry.remove(&ino);
        }
        Some(ino)
    }

    /// Removes `rel` and any live descendants under `rel/...` from `rel_to_ino`.
    ///
    /// Unpinned removed inodes are evicted from `ino_to_entry` immediately; pinned inodes remain
    /// orphaned until their last holder calls [`Self::unpin`]. Returns removed inode numbers.
    pub fn remove_path_or_subtree(&self, rel: &Path) -> Vec<u64> {
        if rel.as_os_str().is_empty() {
            return Vec::new();
        }
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let entries = guard.collect_live_prefix(rel);
        let mut removed = Vec::with_capacity(entries.len());
        for (ino, p) in entries {
            guard.rel_to_ino.remove(&p);
            if ino != ROOT_INODE_ID && !guard.is_pinned(ino) {
                guard.ino_to_entry.remove(&ino);
            }
            removed.push(ino);
        }
        removed.sort_unstable();
        removed
    }

    /// Removes `ino` (and its live `rel_to_ino` mapping, if still pointing to `ino`) iff `ino` is
    /// not [`ROOT_INODE_ID`] and currently has `pins == 0`.
    pub fn remove_ino_if_unpinned(&self, ino: u64) {
        if ino == ROOT_INODE_ID {
            return;
        }
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if guard.is_pinned(ino) {
            return;
        }
        if let Some(entry) = guard.ino_to_entry.remove(&ino)
            && guard.rel_to_ino.get(&entry.rel) == Some(&ino)
        {
            guard.rel_to_ino.remove(&entry.rel);
        }
    }

    /// Updates path mappings for file or directory subtree renames (including `RENAME_EXCHANGE`).
    ///
    /// When `exchange == false`, any existing entries under `new_rel` are detached from
    /// `rel_to_ino` (and removed from `ino_to_entry` immediately if unpinned, or kept as orphans
    /// until unpinned) and their inode numbers are returned so views can mark open handles as
    /// unlinked.
    pub fn rename(&self, old_rel: &Path, new_rel: &Path, exchange: bool) -> Vec<u64> {
        if old_rel == new_rel || old_rel.as_os_str().is_empty() || new_rel.as_os_str().is_empty() {
            return Vec::new();
        }
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let old_entries = guard.collect_live_prefix(old_rel);
        if !exchange {
            let mut overwritten = Vec::new();
            for (ino, p) in guard.collect_live_prefix(new_rel) {
                guard.rel_to_ino.remove(&p);
                if ino != ROOT_INODE_ID && !guard.is_pinned(ino) {
                    guard.ino_to_entry.remove(&ino);
                }
                overwritten.push(ino);
            }
            for (_, p) in &old_entries {
                guard.rel_to_ino.remove(p);
            }
            guard.remap_entries(old_entries, old_rel, new_rel);
            overwritten.sort_unstable();
            return overwritten;
        }

        let new_entries = guard.collect_live_prefix(new_rel);
        for (_, p) in old_entries.iter().chain(new_entries.iter()) {
            guard.rel_to_ino.remove(p);
        }
        guard.remap_entries(old_entries, old_rel, new_rel);
        guard.remap_entries(new_entries, new_rel, old_rel);
        Vec::new()
    }

    /// Returns `true` when the internal inode-table RwLock is not currently held by any reader or writer.
    #[must_use]
    pub fn is_unlocked(&self) -> bool {
        self.inner.try_write().is_ok()
    }

    #[cfg(test)]
    fn with_read_lock_held<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        f()
    }
}

// ---------------------------------------------------------------------------
// 2. Platform-independent write coalescing, ReadSet batching & commit engine (`EngineState`)
// ---------------------------------------------------------------------------

/// Composite key deduplicating buffered [`ReadSetEntry`] records inside [`PendingReadSetBuffer`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ReadSetKey {
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub content_hash: ContentHash,
}

/// Aggregated value stored per [`ReadSetKey`] inside [`PendingReadSetBuffer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingReadSetValue {
    pub first_seq: Seq,
    pub last_read_ns: i64,
    pub actor_id: ActorId,
    pub last_tool_name: String,
    pub trust_level: TrustLevel,
    pub sources: ReadSources,
    pub first_read_ns: i64,
}

/// First of the reads that a failed flush lost on one branch, until it is stored as a gap.
#[derive(Debug, Clone, Copy)]
struct LostReads {
    seq: Seq,
    ns: i64,
}

/// Lightweight in-memory buffer coalescing ReadSet registrations off the `Journal` I/O mutex.
#[derive(Debug)]
pub struct PendingReadSetBuffer {
    entries: HashMap<ReadSetKey, PendingReadSetValue>,
    lookups: HashMap<(SessionId, BranchId, RelPath, LookupKind), (Seq, ReadSources)>,
    lost: HashMap<BranchId, LostReads>,
    first_buffered_at: Option<Instant>,
    last_assigned_ns: i64,
    generation: u64,
}

impl PendingReadSetBuffer {
    /// Creates an empty [`PendingReadSetBuffer`] seeded with `initial_last_ns` for monotonic ordering.
    #[must_use]
    pub fn new(initial_last_ns: i64) -> Self {
        Self {
            entries: HashMap::new(),
            lookups: HashMap::new(),
            lost: HashMap::new(),
            first_buffered_at: None,
            last_assigned_ns: initial_last_ns,
            generation: 0,
        }
    }

    /// Returns the number of distinct [`ReadSetKey`] items currently buffered in memory.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when no pending ReadSet items or lookups are buffered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.lookups.is_empty()
    }

    fn buffered(&self) -> usize {
        self.entries.len() + self.lookups.len()
    }

    /// Buffers a directory listing or a missing path, like [`Self::record`].
    fn record_lookup(&mut self, lookup: ReadLookup, now_instant: Instant) -> (u64, bool) {
        let was_empty = self.is_empty();
        if was_empty {
            self.first_buffered_at = Some(now_instant);
        }
        let key = (
            lookup.session_id,
            lookup.branch_id,
            lookup.rel_path,
            lookup.kind,
        );
        let value = self
            .lookups
            .entry(key)
            .or_insert((lookup.first_seq, ReadSources::UNKNOWN));
        value.0 = value.0.min(lookup.first_seq);
        value.1 = value.1.union(lookup.sources);
        self.generation = self.generation.saturating_add(1);
        (
            self.generation,
            was_empty || self.buffered() >= READSET_BATCH_CAP,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        &mut self,
        key: ReadSetKey,
        first_seq: Seq,
        now_ns: i64,
        actor_id: ActorId,
        last_tool_name: String,
        trust_level: TrustLevel,
        sources: ReadSources,
        now_instant: Instant,
    ) -> (u64, bool) {
        let was_empty = self.is_empty();
        if was_empty {
            self.first_buffered_at = Some(now_instant);
        }
        let effective_ns = now_ns.max(self.last_assigned_ns.saturating_add(1));
        self.last_assigned_ns = effective_ns;

        match self.entries.entry(key) {
            Entry::Occupied(mut occ) => {
                let existing = occ.get_mut();
                existing.first_seq = existing.first_seq.min(first_seq);
                existing.last_read_ns = existing.last_read_ns.max(effective_ns);
                if !actor_id.as_str().is_empty() {
                    existing.actor_id = actor_id;
                }
                if !last_tool_name.is_empty() {
                    existing.last_tool_name = last_tool_name;
                }
                existing.trust_level = trust_level;
                existing.sources = existing.sources.union(sources);
            }
            Entry::Vacant(vac) => {
                vac.insert(PendingReadSetValue {
                    first_seq,
                    last_read_ns: effective_ns,
                    actor_id,
                    last_tool_name,
                    trust_level,
                    sources,
                    first_read_ns: effective_ns,
                });
            }
        }

        self.generation = self.generation.saturating_add(1);
        let should_wake = was_empty || self.buffered() >= READSET_BATCH_CAP;
        (self.generation, should_wake)
    }

    fn drain(&mut self) -> (ReadBatch, u64) {
        let raw = std::mem::take(&mut self.entries);
        self.first_buffered_at = None;
        let generation = self.generation;
        let mut entries: Vec<ReadSetEntry> = raw
            .into_iter()
            .map(|(k, v)| ReadSetEntry {
                session_id: k.session_id,
                branch_id: k.branch_id,
                rel_path: k.rel_path,
                content_hash: k.content_hash,
                first_seq: v.first_seq,
                last_read_ns: v.last_read_ns,
                actor_id: v.actor_id,
                last_tool_name: v.last_tool_name,
                trust_level: v.trust_level,
                sources: v.sources,
                first_read_ns: v.first_read_ns,
            })
            .collect();
        entries.sort_by_key(|e| (e.last_read_ns, e.first_seq));
        let lookups = std::mem::take(&mut self.lookups)
            .into_iter()
            .map(
                |((session_id, branch_id, rel_path, kind), (first_seq, sources))| ReadLookup {
                    session_id,
                    branch_id,
                    rel_path,
                    kind,
                    first_seq,
                    sources,
                },
            )
            .collect();
        let gaps = self
            .lost
            .iter()
            .map(|(branch_id, lost)| ReadsetGap {
                branch_id: branch_id.clone(),
                start_seq: lost.seq,
                end_seq: None,
                start_ns: lost.ns,
                end_ns: None,
                reason: ReadsetGapReason::FlushFailed,
            })
            .collect();
        (
            ReadBatch {
                entries,
                lookups,
                gaps,
            },
            generation,
        )
    }

    /// Remembers that `batch` could not be stored. The next batch that is stored carries a gap, so
    /// the records that follow are not taken for the complete history.
    fn note_lost(&mut self, batch: &ReadBatch) {
        // Lookups have no time of their own; they were buffered together with the reads.
        let ns = batch
            .entries
            .iter()
            .map(|e| e.first_read_ns)
            .min()
            .unwrap_or(self.last_assigned_ns);
        let reads = batch.entries.iter().map(|e| (&e.branch_id, e.first_seq));
        let lookups = batch.lookups.iter().map(|l| (&l.branch_id, l.first_seq));
        for (branch, seq) in reads.chain(lookups) {
            let lost = self
                .lost
                .entry(branch.clone())
                .or_insert(LostReads { seq, ns });
            lost.seq = lost.seq.min(seq);
            lost.ns = lost.ns.min(ns);
        }
    }

    fn next_deadline(&self, interval: Duration, now: Instant) -> Option<Instant> {
        if self.is_empty() {
            None
        } else if self.buffered() >= READSET_BATCH_CAP {
            Some(now)
        } else {
            self.first_buffered_at.map(|t| t + interval)
        }
    }
}

type LiveEngineEntry = (PathBuf, Weak<EngineState>);

static LIVE_ENGINES: OnceLock<Mutex<Vec<LiveEngineEntry>>> = OnceLock::new();

thread_local! {
    static HELD_ENGINES: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

struct HeldEngineGuard(usize);

impl HeldEngineGuard {
    fn enter(engine: &EngineState) -> Self {
        let addr = std::ptr::from_ref(engine) as usize;
        HELD_ENGINES.with(|cell| cell.borrow_mut().push(addr));
        Self(addr)
    }
}

impl Drop for HeldEngineGuard {
    fn drop(&mut self) {
        HELD_ENGINES.with(|cell| {
            let mut stack = cell.borrow_mut();
            if let Some(pos) = stack.iter().rposition(|&a| a == self.0) {
                stack.remove(pos);
            }
        });
    }
}

fn is_engine_held_on_current_thread(addr: usize) -> bool {
    HELD_ENGINES.with(|cell| cell.borrow().contains(&addr))
}

fn register_live_engine(engine: &Arc<EngineState>) {
    let Some(ref db_path) = engine.meta_db_path else {
        return;
    };
    let registry = LIVE_ENGINES.get_or_init(|| Mutex::new(Vec::new()));
    let mut guard = registry.lock().unwrap_or_else(|e| e.into_inner());
    guard.retain(|(_, w)| w.strong_count() > 0);
    guard.push((db_path.clone(), Arc::downgrade(engine)));
}

pub(crate) fn flush_live_engines_for_db(db: &MetaDb) -> Result<()> {
    let Some(target) = db.db_path() else {
        return Ok(());
    };
    flush_live_engines_for_db_path(target)
}

pub(crate) fn flush_live_engines_for_state_dir(state_dir: &Path) -> Result<()> {
    let db_file = state_dir.join("meta.db");
    let target = std::fs::canonicalize(&db_file).unwrap_or(db_file);
    flush_live_engines_for_db_path(&target)
}

fn flush_live_engines_for_db_path(target: &Path) -> Result<()> {
    let Some(registry) = LIVE_ENGINES.get() else {
        return Ok(());
    };
    let matched: Vec<Arc<EngineState>> = {
        let mut guard = registry.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        guard.retain(|(path, weak)| match weak.upgrade() {
            Some(eng) => {
                if path == target {
                    out.push(eng);
                }
                true
            }
            None => false,
        });
        out
    };
    for eng in matched {
        let addr = Arc::as_ptr(&eng) as usize;
        if !is_engine_held_on_current_thread(addr) {
            eng.flush_all()?;
        }
    }
    Ok(())
}

struct EngineInner {
    cas: Option<CasStore>,
    coalescer: WriteCoalescer,
    stop: bool,
    last_error: Option<String>,
    gc: GroupCommitQueue,
}

impl EngineInner {
    fn check_healthy(&self) -> Result<()> {
        if let Some(ref msg) = self.last_error {
            return Err(halted_error(msg));
        }
        Ok(())
    }
}

/// Cloneable commit failure shared by every ticket of a failed group commit.
#[derive(Debug, Clone)]
struct CommitFailure {
    msg: String,
    /// The disk or quota is full. Users can cause this, so callers report it as such, not as `EIO`.
    out_of_space: Option<std::io::ErrorKind>,
}

impl CommitFailure {
    /// Failure of a ticket that was refused because an earlier commit already halted the engine.
    fn halted(prior: &str) -> Self {
        Self {
            msg: halted_msg(prior),
            out_of_space: None,
        }
    }
}

impl From<EpochError> for CommitFailure {
    fn from(err: EpochError) -> Self {
        use std::io::ErrorKind::{QuotaExceeded, StorageFull};
        let out_of_space = match &err {
            EpochError::Io(e) if matches!(e.kind(), StorageFull | QuotaExceeded) => Some(e.kind()),
            _ => None,
        };
        Self {
            msg: err.to_string(),
            out_of_space,
        }
    }
}

impl From<CommitFailure> for EpochError {
    fn from(failure: CommitFailure) -> Self {
        match failure.out_of_space {
            Some(kind) => Self::Io(std::io::Error::new(kind, failure.msg)),
            None => Self::Storage(failure.msg),
        }
    }
}

/// Solidified ticket payload: one inner `Vec` per WAL tx, or the failure.
type PreparedTicket = std::result::Result<Vec<Vec<WorkspaceEvent>>, CommitFailure>;

/// Leader/follower group-commit state. Tickets are issued under `EngineState::inner` in coalescer
/// drain order, solidified with no lock held, and committed strictly in ticket order.
#[derive(Default)]
struct GroupCommitQueue {
    next_ticket: u64,
    /// Lowest ticket not yet taken by a leader.
    next_commit: u64,
    /// Every ticket below this has a published result.
    completed: u64,
    leader_active: bool,
    in_flight_solidifying: usize,
    ready: BTreeMap<u64, PreparedTicket>,
    done: HashMap<u64, std::result::Result<(), CommitFailure>>,
    /// Active `(branch, rel_path)` write paths currently in flight across tickets/expired flushes.
    in_flight_paths: HashMap<(BranchId, RelPath), usize>,
    ticket_paths: HashMap<u64, Vec<(BranchId, RelPath)>>,
}

impl GroupCommitQueue {
    /// Returns `true` while any issued ticket has no published result yet.
    fn has_open_tickets(&self) -> bool {
        self.completed < self.next_ticket
    }

    fn track_paths(&mut self, paths: &[(BranchId, RelPath)]) {
        for key in paths {
            *self.in_flight_paths.entry(key.clone()).or_insert(0) += 1;
        }
    }

    fn untrack_paths(&mut self, paths: &[(BranchId, RelPath)]) {
        for key in paths {
            if let Some(count) = self.in_flight_paths.get_mut(key) {
                if *count <= 1 {
                    self.in_flight_paths.remove(key);
                } else {
                    *count -= 1;
                }
            }
        }
    }

    fn release_ticket(&mut self, ticket: u64) {
        if let Some(paths) = self.ticket_paths.remove(&ticket) {
            self.untrack_paths(&paths);
        }
    }

    fn has_in_flight_path(&self, branch_id: &BranchId, rel_path: &RelPath) -> bool {
        self.in_flight_paths
            .contains_key(&(branch_id.clone(), rel_path.clone()))
    }

    fn has_in_flight_prefix(&self, branch_id: &BranchId, prefix: &RelPath) -> bool {
        self.in_flight_paths.keys().any(|(b, p)| {
            b == branch_id
                && (prefix.is_root()
                    || p == prefix
                    || p.as_str()
                        .strip_prefix(prefix.as_str())
                        .is_some_and(|rest| rest.starts_with('/')))
        })
    }
}

fn collect_tracked_paths(batches: &[Vec<CoalescedCommit>]) -> Vec<(BranchId, RelPath)> {
    let mut out = Vec::new();
    for batch in batches {
        for item in batch {
            if item.event.op == OpKind::BypassWrite {
                continue;
            }
            out.push((item.event.branch_id.clone(), item.event.rel_path.clone()));
            if let Some(ref dst) = item.event.dst_path {
                out.push((item.event.branch_id.clone(), dst.clone()));
            }
        }
    }
    out
}

fn halted_msg(msg: &str) -> String {
    format!("engine halted due to prior journal commit error: {msg}")
}

fn halted_error(msg: &str) -> EpochError {
    EpochError::Storage(halted_msg(msg))
}

/// Solidifies deferred CAS blobs (called with no engine lock held) and redacts event text.
fn prepare_ticket(cas: Option<&CasStore>, batches: Vec<Vec<CoalescedCommit>>) -> PreparedTicket {
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        let mut events = Vec::with_capacity(batch.len());
        for item in batch {
            if let Some(deferred) = item.deferred_cas {
                let cas = cas.ok_or_else(|| {
                    EpochError::Storage(
                        "deferred CAS solidification requested on EngineState without CasStore"
                            .to_string(),
                    )
                })?;
                solidify_deferred(cas, &deferred)?;
            }
            events.push(redact_event(item.event));
        }
        if !events.is_empty() {
            out.push(events);
        }
    }
    Ok(out)
}

/// [`DeferredCasBlob::solidify`] using the close-time `(hash, size)` hint and deferred shard-dir
/// `fsync` (flushed in batch by `CasStore::sync_dirty_shards` prior to the group-commit WAL sync).
fn solidify_deferred(cas: &CasStore, blob: &DeferredCasBlob) -> Result<()> {
    if blob.is_solidified() || blob.expected_size() == 0 {
        return blob.solidify(cas).map(drop);
    }
    let (hash, size) = (blob.expected_hash(), blob.expected_size());
    let out = cas.put_file_deferred_shard_sync(blob.pending_path(), Some((hash, size)))?;
    if out.hash != hash || out.size != size {
        return Err(EpochError::Storage(format!(
            "deferred CAS snapshot '{}' drifted: expected ({hash}, {size}B), got ({}, {}B)",
            blob.pending_path().display(),
            out.hash,
            out.size,
        )));
    }
    blob.discard_pending();
    Ok(())
}

fn redact_event(mut ev: WorkspaceEvent) -> WorkspaceEvent {
    if let Some(ref mut reason) = ev.meta.audit_reason {
        *reason = crate::security_gc::redact::redact_str(reason);
    }
    if let Some(ref mut cp) = ev.meta.checkpoint
        && let Some(ref mut note) = cp.note
    {
        *note = crate::security_gc::redact::redact_str(note);
    }
    ev
}

fn plain_commits(events: Vec<WorkspaceEvent>) -> Vec<CoalescedCommit> {
    events
        .into_iter()
        .map(|event| CoalescedCommit {
            event,
            deferred_cas: None,
        })
        .collect()
}

fn coalescer_txs(commits: Vec<CoalescedCommit>) -> Vec<Vec<CoalescedCommit>> {
    commits.into_iter().map(|c| vec![c]).collect()
}

/// RAII guard deferring background timer auto-expiry of an unsealed [`OpKind::Create`] draft
/// while the creating writable handle remains open.
#[derive(Debug)]
pub struct OpenCreatePin {
    engine: Arc<EngineState>,
    branch_id: BranchId,
    rel_path: RelPath,
}

impl Drop for OpenCreatePin {
    fn drop(&mut self) {
        self.engine
            .unpin_open_create(&self.branch_id, &self.rel_path);
    }
}

/// Platform-independent mutex/condvar coordinator driving [`WriteCoalescer`],
/// [`PendingReadSetBuffer`], [`KernelCacheInvalidator`], and [`Journal`] commits.
pub struct EngineState {
    coalesce_window: Duration,
    cas: Option<CasStore>,
    /// Lock order: `inner` -> `pending_readsets` -> `journal` -> `wal/commit.lock`. Group-commit
    /// leaders take `journal` without `inner` and never acquire `inner` while holding `journal`.
    inner: Mutex<EngineInner>,
    journal: Mutex<Journal>,
    lock_metrics: Arc<JournalLockMetrics>,
    cv: Condvar,
    gc_cv: Condvar,
    halted: AtomicBool,
    /// First known case of `lower_dir` holding a change that has no committed event.
    lower_divergence: OnceLock<String>,
    wal_batches: AtomicU64,
    pending_readsets: Mutex<PendingReadSetBuffer>,
    enqueued_readset_gen: AtomicU64,
    flushed_readset_gen: AtomicU64,
    readset_flush_interval: Duration,
    /// The workspace is v3, so read sources, lookups, and gaps are recorded.
    records_read_sources: bool,
    branch_seqs: RwLock<HashMap<BranchId, Seq>>,
    cache_invalidator: RwLock<Arc<dyn KernelCacheInvalidator>>,
    meta_db_path: Option<PathBuf>,
}

impl fmt::Debug for EngineState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineState").finish_non_exhaustive()
    }
}

/// Finishes a snapshot without holding up commits. Failure leaves the log as it was, so it is only
/// reported; a process that exits meanwhile leaves files that the next one deletes.
fn snapshot_in_background(begun: Result<Option<SnapshotJob>>) {
    let failed = |err: &dyn std::fmt::Display| {
        eprintln!("epochfs: warning: no snapshot was taken, the log keeps growing: {err}");
    };
    match begun {
        Ok(None) => {}
        Ok(Some(job)) => {
            let spawned = thread::Builder::new()
                .name("epochfs-snapshot".into())
                .spawn(move || {
                    if let Err(err) = job.run() {
                        failed(&err);
                    }
                });
            if let Err(err) = spawned {
                failed(&err);
            }
        }
        Err(err) => failed(&err),
    }
}

impl EngineState {
    /// Constructs a shared [`EngineState`] without spawning a background flusher thread.
    #[must_use]
    pub fn new(journal: Journal, coalesce_window: Duration) -> Arc<Self> {
        Self::new_inner(journal, None, coalesce_window)
    }

    /// Constructs a shared [`EngineState`] wired to `cas` for deferred CAS solidification.
    #[must_use]
    pub fn new_with_cas(journal: Journal, cas: CasStore, coalesce_window: Duration) -> Arc<Self> {
        Self::new_inner(journal, Some(cas), coalesce_window)
    }

    fn new_inner(journal: Journal, cas: Option<CasStore>, coalesce_window: Duration) -> Arc<Self> {
        let initial_last_ns = journal.db().max_readset_last_read_ns().unwrap_or(0);
        let initial_branch_seqs = journal.db().branch_max_seqs().unwrap_or_default();
        let meta_db_path = journal.db().db_path().map(Path::to_path_buf);
        let records_read_sources = matches!(journal.db().format(), Ok(FormatVersion::V3));
        let lock_metrics = Arc::clone(journal.lock_metrics());
        let readset_flush_interval = if coalesce_window.is_zero() {
            DEFAULT_READSET_FLUSH_INTERVAL
        } else {
            coalesce_window
        };
        let engine = Arc::new(Self {
            coalesce_window,
            cas: cas.clone(),
            inner: Mutex::new(EngineInner {
                cas,
                coalescer: WriteCoalescer::new(coalesce_window),
                stop: false,
                last_error: None,
                gc: GroupCommitQueue::default(),
            }),
            journal: Mutex::new(journal),
            lock_metrics,
            cv: Condvar::new(),
            gc_cv: Condvar::new(),
            halted: AtomicBool::new(false),
            lower_divergence: OnceLock::new(),
            wal_batches: AtomicU64::new(0),
            pending_readsets: Mutex::new(PendingReadSetBuffer::new(initial_last_ns)),
            enqueued_readset_gen: AtomicU64::new(0),
            flushed_readset_gen: AtomicU64::new(0),
            readset_flush_interval,
            records_read_sources,
            branch_seqs: RwLock::new(initial_branch_seqs),
            cache_invalidator: RwLock::new(Arc::new(NoopCacheInvalidator)),
            meta_db_path,
        });
        register_live_engine(&engine);
        engine
    }

    /// Locks `inner` after every group-commit ticket issued so far is durable, so readers observe
    /// the same committed state as when commits ran entirely under `inner`.
    fn lock_inner(&self) -> MutexGuard<'_, EngineInner> {
        let start = Instant::now();
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let guard = self.wait_tickets(guard);
        self.lock_metrics.record_wait(start.elapsed());
        guard
    }

    /// Locks `inner` without waiting for in-flight tickets (ticket issuers and the pipeline).
    fn lock_inner_raw(&self) -> MutexGuard<'_, EngineInner> {
        let start = Instant::now();
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.lock_metrics.record_wait(start.elapsed());
        guard
    }

    fn lock_journal(&self) -> MutexGuard<'_, Journal> {
        let start = Instant::now();
        let guard = self.journal.lock().unwrap_or_else(|e| e.into_inner());
        self.lock_metrics.record_wait(start.elapsed());
        guard
    }

    /// Waits (releasing `inner`) until every ticket issued before this call has a published result.
    fn wait_tickets<'a>(
        &'a self,
        mut guard: MutexGuard<'a, EngineInner>,
    ) -> MutexGuard<'a, EngineInner> {
        let target = guard.gc.next_ticket;
        while guard.gc.completed < target {
            guard = self.gc_cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        guard
    }

    fn set_last_error(&self, guard: &mut EngineInner, msg: String) {
        if guard.last_error.is_none() {
            guard.last_error = Some(msg);
        }
        self.halted.store(true, Ordering::Release);
    }

    /// Commits `batches` (one WAL tx per non-empty inner `Vec`) through the group-commit pipeline:
    /// issue a ticket under `inner`, solidify deferred CAS blobs with no lock held, then either lead
    /// (one [`Journal::commit_batch`] for every consecutive ready ticket: one WAL fsync + one SQLite
    /// tx) or wait as a follower. Returns once this ticket and all earlier ones are committed.
    fn run_pipeline(
        &self,
        guard: MutexGuard<'_, EngineInner>,
        batches: Vec<Vec<CoalescedCommit>>,
    ) -> Result<()> {
        if batches.iter().all(Vec::is_empty) {
            return self.wait_tickets(guard).check_healthy();
        }
        let mut guard = guard;
        let ticket = guard.gc.next_ticket;
        guard.gc.next_ticket += 1;
        let paths = collect_tracked_paths(&batches);
        if !paths.is_empty() {
            guard.gc.track_paths(&paths);
            guard.gc.ticket_paths.insert(ticket, paths);
        }
        let has_deferred_cas = batches.iter().flatten().any(|c| c.deferred_cas.is_some());
        if has_deferred_cas {
            guard.gc.in_flight_solidifying += 1;
        }
        let cas = guard.cas.clone();
        drop(guard);

        let prepared = prepare_ticket(cas.as_ref(), batches);

        let mut guard = self.lock_inner_raw();
        if has_deferred_cas {
            guard.gc.in_flight_solidifying = guard.gc.in_flight_solidifying.saturating_sub(1);
        }
        guard.gc.ready.insert(ticket, prepared);
        if guard.gc.leader_active {
            self.gc_cv.notify_all();
        }
        loop {
            if let Some(res) = guard.gc.done.remove(&ticket) {
                return res.map_err(EpochError::from);
            }
            let head = guard.gc.next_commit;
            if !guard.gc.leader_active && guard.gc.ready.contains_key(&head) {
                guard = self.lead_group_commit(guard);
            } else {
                guard = self.gc_cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
        }
    }

    /// Takes every consecutive ready ticket (plus any already-expired coalescer drafts), commits
    /// them with `inner` released, then publishes per-ticket results (tripping `last_error` as
    /// sequential commits would).
    fn lead_group_commit<'a>(
        &'a self,
        mut guard: MutexGuard<'a, EngineInner>,
    ) -> MutexGuard<'a, EngineInner> {
        guard.gc.leader_active = true;
        // If sibling writers have already issued tickets with deferred CAS blobs currently
        // solidifying on disk, wait briefly (0 ns on single-thread or pure-metadata commits) so
        // concurrent CAS solidifications fold into one shard-sync + WAL fsync + SQLite tx.
        let target_ticket = guard.gc.next_ticket;
        if guard.gc.in_flight_solidifying > 0 && target_ticket > guard.gc.next_commit + 1 {
            let deadline = Instant::now() + Duration::from_micros(1600);
            while guard.gc.in_flight_solidifying > 0
                && (guard.gc.next_commit..target_ticket).any(|t| !guard.gc.ready.contains_key(&t))
            {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let (next_guard, res) = self
                    .gc_cv
                    .wait_timeout(guard, deadline - now)
                    .unwrap_or_else(|e| e.into_inner());
                guard = next_guard;
                if res.timed_out() {
                    break;
                }
            }
        }
        let mut taken = Vec::new();
        loop {
            let head = guard.gc.next_commit;
            let Some(prepared) = guard.gc.ready.remove(&head) else {
                break;
            };
            taken.push((head, prepared));
            guard.gc.next_commit += 1;
        }
        let prior_error = guard.last_error.clone();
        let cas = guard.cas.clone();
        let (expired, expired_paths) = if prior_error.is_none()
            && !self.coalesce_window.is_zero()
            && taken.iter().all(|(_, p)| p.is_ok())
        {
            let now = Instant::now();
            if guard.coalescer.next_deadline().is_some_and(|dl| dl <= now) {
                let drained = guard.coalescer.drain_expired_commits(now);
                let paths = collect_tracked_paths(std::slice::from_ref(&drained));
                if !paths.is_empty() {
                    guard.gc.track_paths(&paths);
                }
                (drained, paths)
            } else {
                (Vec::new(), Vec::new())
            }
        } else {
            (Vec::new(), Vec::new())
        };
        drop(guard);

        let mut results = Vec::with_capacity(taken.len());
        let mut new_error = None;
        if let Some(msg) = prior_error {
            results.extend(
                taken
                    .into_iter()
                    .map(|(t, _)| (t, Err(CommitFailure::halted(&msg)))),
            );
        } else {
            // Commit the ready prefix up to the first solidification failure, like sequential commits.
            let mut prefix = Vec::new();
            let mut tail = taken.into_iter();
            let mut failed = None;
            for (t, prepared) in tail.by_ref() {
                match prepared {
                    Ok(batches) => prefix.push((t, batches)),
                    Err(msg) => {
                        failed = Some((t, msg));
                        break;
                    }
                }
            }
            let expired_prepared = if failed.is_none() && !expired.is_empty() {
                Some(prepare_ticket(cas.as_ref(), coalescer_txs(expired)))
            } else {
                None
            };
            let tickets: Vec<u64> = prefix.iter().map(|(t, _)| *t).collect();
            let mut all_batches: Vec<Vec<WorkspaceEvent>> =
                prefix.into_iter().flat_map(|(_, b)| b).collect();
            let mut expired_err = None;
            if let Some(res) = expired_prepared {
                match res {
                    Ok(mut batches) => all_batches.append(&mut batches),
                    Err(msg) => expired_err = Some(msg),
                }
            }
            let commit_res = self.commit_ticket_batches(all_batches);
            if let Err(ref failure) = commit_res {
                let msg = &failure.msg;
                eprintln!("epochfs: background WAL/SQLite commit error: {msg}");
                new_error = Some(msg.clone());
            }
            results.extend(tickets.into_iter().map(|t| (t, commit_res.clone())));
            if let Some((t, failure)) = failed {
                let res = match new_error {
                    Some(ref prev) => CommitFailure::halted(prev),
                    None => {
                        let msg = &failure.msg;
                        eprintln!("epochfs: deferred CAS solidification error: {msg}");
                        new_error = Some(msg.clone());
                        failure
                    }
                };
                results.push((t, Err(res)));
            }
            if let Some(CommitFailure { msg, .. }) = expired_err
                && new_error.is_none()
            {
                eprintln!("epochfs: deferred CAS solidification error: {msg}");
                new_error = Some(msg);
            }
            if let Some(ref msg) = new_error {
                results.extend(tail.map(|(t, _)| (t, Err(CommitFailure::halted(msg)))));
            }
        }

        let mut guard = self.lock_inner_raw();
        if let Some(msg) = new_error {
            self.set_last_error(&mut guard, msg);
        }
        if !expired_paths.is_empty() {
            guard.gc.untrack_paths(&expired_paths);
        }
        for (t, res) in results {
            guard.gc.release_ticket(t);
            guard.gc.completed = guard.gc.completed.max(t + 1);
            guard.gc.done.insert(t, res);
        }
        guard.gc.leader_active = false;
        self.gc_cv.notify_all();
        guard
    }

    /// Runs one [`Journal::commit_batch`] for `batches` and advances `branch_seqs`.
    fn commit_ticket_batches(
        &self,
        batches: Vec<Vec<WorkspaceEvent>>,
    ) -> std::result::Result<(), CommitFailure> {
        if batches.is_empty() {
            return Ok(());
        }
        if let Some(ref cas) = self.cas {
            cas.sync_dirty_shards()?;
        }
        let branches: Vec<BranchId> = batches
            .iter()
            .flatten()
            .map(|e| e.branch_id.clone())
            .collect();
        let mut journal = self.lock_journal();
        let _held = HeldEngineGuard::enter(self);
        self.wal_batches.fetch_add(1, Ordering::Relaxed);
        let receipts = journal.commit_batch(batches)?;
        let snapshot = if journal.snapshot_due() {
            journal.begin_snapshot()
        } else {
            Ok(None)
        };
        drop(journal);
        snapshot_in_background(snapshot);
        let mut map = self.branch_seqs.write().unwrap_or_else(|e| e.into_inner());
        for (branch_id, &seq) in branches
            .into_iter()
            .zip(receipts.iter().flat_map(|r| &r.seqs))
        {
            map.entry(branch_id)
                .and_modify(|cur| *cur = (*cur).max(seq))
                .or_insert(seq);
        }
        Ok(())
    }

    /// Returns the shared [`JournalLockMetrics`] accumulator for this engine and its [`Journal`].
    #[must_use]
    pub fn lock_metrics(&self) -> &Arc<JournalLockMetrics> {
        &self.lock_metrics
    }

    /// Returns a point-in-time [`JournalLockStats`] snapshot for this engine and its [`Journal`].
    #[must_use]
    pub fn lock_stats(&self) -> JournalLockStats {
        self.lock_metrics.snapshot()
    }

    /// Constructs a shared [`EngineState`] and spawns the `"epochfs-coalesce"` background flusher thread.
    pub fn spawn(
        journal: Journal,
        coalesce_window: Duration,
    ) -> Result<(Arc<Self>, JoinHandle<()>)> {
        Self::spawn_inner(Self::new(journal, coalesce_window))
    }

    /// Constructs a shared [`EngineState`] wired to `cas` and spawns the `"epochfs-coalesce"` background flusher thread.
    pub fn spawn_with_cas(
        journal: Journal,
        cas: CasStore,
        coalesce_window: Duration,
    ) -> Result<(Arc<Self>, JoinHandle<()>)> {
        Self::spawn_inner(Self::new_with_cas(journal, cas, coalesce_window))
    }

    fn spawn_inner(engine: Arc<Self>) -> Result<(Arc<Self>, JoinHandle<()>)> {
        let bg_engine = Arc::clone(&engine);
        let flusher = thread::Builder::new()
            .name("epochfs-coalesce".to_string())
            .spawn(move || flusher_loop(bg_engine))
            .map_err(|e| EpochError::Platform(format!("failed to spawn coalescer thread: {e}")))?;
        Ok((engine, flusher))
    }

    /// Returns the configured post-close write coalescing window duration.
    #[must_use]
    pub const fn coalesce_window(&self) -> Duration {
        self.coalesce_window
    }

    /// Pins `(branch_id, rel_path)` while its newly created `O_CREAT` handle remains open and
    /// unsealed so background timer expiry does not prematurely split `OpKind::Create(0B)`.
    #[must_use]
    pub fn pin_open_create(
        self: &Arc<Self>,
        branch_id: BranchId,
        rel_path: RelPath,
    ) -> Option<OpenCreatePin> {
        if self.coalesce_window.is_zero() {
            return None;
        }
        {
            let mut guard = self.lock_inner_raw();
            guard
                .coalescer
                .pin_open_create(branch_id.clone(), rel_path.clone(), Instant::now());
        }
        Some(OpenCreatePin {
            engine: Arc::clone(self),
            branch_id,
            rel_path,
        })
    }

    pub(crate) fn unpin_open_create(&self, branch_id: &BranchId, rel_path: &RelPath) {
        let released = {
            let mut guard = self.lock_inner_raw();
            guard.coalescer.unpin_open_create(branch_id, rel_path)
        };
        if released {
            self.cv.notify_one();
        }
    }

    /// Returns the registered [`KernelCacheInvalidator`] callback handle.
    #[must_use]
    pub fn cache_invalidator(&self) -> Arc<dyn KernelCacheInvalidator> {
        Arc::clone(
            &self
                .cache_invalidator
                .read()
                .unwrap_or_else(|e| e.into_inner()),
        )
    }

    /// Replaces the [`KernelCacheInvalidator`] callback handle used after VFS mutations.
    pub fn set_cache_invalidator(&self, invalidator: Arc<dyn KernelCacheInvalidator>) {
        *self
            .cache_invalidator
            .write()
            .unwrap_or_else(|e| e.into_inner()) = invalidator;
    }

    /// Returns `true` when the internal `Journal` mutex is not currently held by any thread.
    #[must_use]
    pub fn is_journal_unlocked(&self) -> bool {
        self.inner.try_lock().is_ok() && self.journal.try_lock().is_ok()
    }

    /// Returns `true` when the current thread holds this engine's internal `Journal` mutex.
    #[must_use]
    pub fn is_journal_held_by_current_thread(&self) -> bool {
        is_engine_held_on_current_thread(std::ptr::from_ref(self) as usize)
    }

    /// Returns the latest committed event `Seq` for `branch_id` without acquiring the `Journal` lock.
    #[must_use]
    pub fn current_branch_seq(&self, branch_id: &BranchId) -> Seq {
        self.branch_seqs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(branch_id)
            .copied()
            .unwrap_or(0)
    }

    /// Returns the number of distinct ReadSet entries currently buffered in memory awaiting SQLite flush.
    #[must_use]
    pub fn pending_readset_len(&self) -> usize {
        self.pending_readsets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Records a read dependency in memory inside [`PendingReadSetBuffer`] without touching the
    /// disk `Journal` lock, waking the background flusher when transitioning non-empty or reaching
    /// [`READSET_BATCH_CAP`].
    #[allow(clippy::too_many_arguments)]
    pub fn record_pending_readset(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: ContentHash,
        first_seq: Seq,
        actor_id: &ActorId,
        last_tool_name: &str,
        trust_level: TrustLevel,
        sources: ReadSources,
    ) {
        let now_ns = crate::fsutil::now_unix_ns();
        let now_instant = Instant::now();
        let should_wake = {
            let mut buf = self
                .pending_readsets
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let (generation, wake) = buf.record(
                ReadSetKey {
                    session_id: session_id.clone(),
                    branch_id: branch_id.clone(),
                    rel_path: rel_path.clone(),
                    content_hash,
                },
                first_seq,
                now_ns,
                actor_id.clone(),
                last_tool_name.to_owned(),
                trust_level,
                sources,
                now_instant,
            );
            self.enqueued_readset_gen
                .store(generation, Ordering::Release);
            wake
        };
        if should_wake {
            self.cv.notify_one();
        }
    }

    /// Whether this workspace records read sources, lookups, and gaps (v3).
    #[must_use]
    pub const fn records_read_sources(&self) -> bool {
        self.records_read_sources
    }

    /// Buffers a directory listing or a query for a missing path. Does nothing in v2 workspaces.
    pub fn record_pending_lookup(&self, lookup: ReadLookup) {
        if !self.records_read_sources {
            return;
        }
        let should_wake = {
            let mut buf = self
                .pending_readsets
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let (generation, wake) = buf.record_lookup(lookup, Instant::now());
            self.enqueued_readset_gen
                .store(generation, Ordering::Release);
            wake
        };
        if should_wake {
            self.cv.notify_one();
        }
    }

    /// Synchronously drains [`PendingReadSetBuffer`] and commits all buffered entries to `meta.db`
    /// in a single SQLite `UPSERT` transaction (causal flush barrier).
    pub fn flush_pending_readsets_sync(&self) -> Result<()> {
        if self.flushed_readset_gen.load(Ordering::Acquire)
            >= self.enqueued_readset_gen.load(Ordering::Acquire)
        {
            return Ok(());
        }
        let mut guard = self.lock_inner();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        self.flush_pending_readsets_locked(&mut guard)
    }

    fn flush_pending_readsets_locked(&self, guard: &mut EngineInner) -> Result<()> {
        let (batch, drained_gen) = {
            let mut buf = self
                .pending_readsets
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if buf.is_empty() {
                let generation = buf.generation;
                drop(buf);
                self.flushed_readset_gen
                    .fetch_max(generation, Ordering::Release);
                return Ok(());
            }
            buf.drain()
        };
        let stored = self.lock_journal().db().store_read_batch(&batch);
        if self.records_read_sources && (stored.is_err() || !batch.gaps.is_empty()) {
            let mut buf = self
                .pending_readsets
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if stored.is_ok() {
                buf.lost.clear();
            } else {
                buf.note_lost(&batch);
            }
        }
        if let Err(err) = stored {
            if should_trip_circuit_breaker(&err) {
                let msg = err.to_string();
                eprintln!("epochfs: readset batch upsert error: {msg}");
                self.set_last_error(guard, msg);
            }
            return Err(err);
        }
        self.flushed_readset_gen
            .fetch_max(drained_gen, Ordering::Release);
        Ok(())
    }

    fn pending_readset_deadline(&self, now: Instant) -> Option<Instant> {
        let buf = self
            .pending_readsets
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        buf.next_deadline(self.readset_flush_interval, now)
    }

    /// Returns `true` if a prior WAL/SQLite commit failed and tripped the circuit breaker.
    #[must_use]
    pub fn has_error(&self) -> bool {
        self.halted.load(Ordering::Acquire)
    }

    /// Returns the error message that tripped the circuit breaker, if any.
    #[must_use]
    pub fn last_error(&self) -> Option<String> {
        let guard = self.lock_inner_raw();
        guard.last_error.clone()
    }

    /// Records that `lower_dir` may hold a change without a committed event although the engine
    /// itself is healthy (e.g. an operation failed between changing `lower_dir` and committing).
    /// Writes stay enabled; [`Self::lower_realign_reason`] keeps the next mount from trusting
    /// `lower_dir`.
    pub fn mark_lower_diverged(&self, reason: &str) {
        if self.lower_divergence.set(reason.to_string()).is_ok() {
            eprintln!("epochfs: lower dir may differ from committed history: {reason}");
        }
    }

    /// Returns why `lower_dir` may disagree with committed history, or `None` when they agree.
    ///
    /// The durable side is the `recovery/<branch>.mounted` marker written before the mount starts
    /// serving: whoever unmounts must leave it in place while this returns `Some`, so the next
    /// mount realigns `lower_dir`. Relying on a marker that already exists keeps this correct when
    /// the failure is a full disk, where writing a new marker would fail as well.
    #[must_use]
    pub fn lower_realign_reason(&self) -> Option<String> {
        self.last_error()
            .or_else(|| self.lower_divergence.get().cloned())
    }

    /// Synchronously commits `events` through the underlying [`Journal`].
    pub fn commit_events(&self, events: Vec<WorkspaceEvent>) -> Result<()> {
        let guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        self.run_pipeline(guard, vec![plain_commits(events)])
    }

    /// Submits a tracked write event to the coalescer (folding same-session bursts within window).
    pub fn submit_write(&self, draft: DraftEvent) -> Result<()> {
        self.submit_write_deferred(draft, None, false)
    }

    /// Submits a tracked write event, optionally absorbing the initial unit when folding into `Create`.
    pub fn submit_write_with_create_flag(
        &self,
        draft: DraftEvent,
        absorb_create_unit: bool,
    ) -> Result<()> {
        self.submit_write_deferred(draft, None, absorb_create_unit)
    }

    /// Submits a tracked write event carrying an optional [`DeferredCasBlob`] snapshot.
    pub fn submit_write_deferred(
        &self,
        draft: DraftEvent,
        deferred_cas: Option<DeferredCasBlob>,
        absorb_create_unit: bool,
    ) -> Result<()> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let now = Instant::now();
        let immediate =
            guard
                .coalescer
                .submit_write_deferred(draft, deferred_cas, absorb_create_unit, now);
        self.cv.notify_one();
        if immediate.is_empty() {
            return Ok(());
        }
        self.run_pipeline(guard, coalescer_txs(immediate))
    }

    /// Commits a tracked [`OpKind::Unlink`] event: if `allow_ephemeral_buffer` is true and the path
    /// still has an uncommitted [`OpKind::Create`] from the same `(actor_id, session_id)` inside the
    /// coalesce window, buffers `[Create, Unlink]` for batched background commit; otherwise flushes
    /// any pending writes on `rel_path` and commits `Unlink` synchronously in one group commit.
    pub fn submit_unlink(&self, draft: DraftEvent, allow_ephemeral_buffer: bool) -> Result<()> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let draft = if allow_ephemeral_buffer {
            match guard
                .coalescer
                .try_buffer_ephemeral_unlink(draft, Instant::now())
            {
                None => {
                    self.cv.notify_one();
                    return Ok(());
                }
                Some(d) => d,
            }
        } else {
            draft
        };
        let branch_id = draft.branch_id.clone();
        let rel_path = draft.rel_path.clone();
        let flushed = guard
            .coalescer
            .flush_path_or_prefix_commits(&branch_id, &rel_path);
        let mut txs = coalescer_txs(flushed);
        txs.push(plain_commits(vec![draft.into_workspace_event()]));
        self.run_pipeline(guard, txs)
    }

    /// Submits a bypassed write event under `(branch_id, group_prefix)` with resolved `ident`.
    pub fn record_bypass_event(
        &self,
        branch_id: BranchId,
        group_prefix: RelPath,
        ident: AttributedIdentity,
        timestamp_ns: i64,
        matched_rule: &str,
    ) -> Result<()> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let immediate = guard.coalescer.record_bypass_write(
            branch_id,
            group_prefix,
            ident.actor_id,
            ident.session_id,
            ident.tool,
            ident.trust_level,
            ident.evidence,
            timestamp_ns,
            matched_rule,
            Instant::now(),
        );
        self.cv.notify_one();
        if immediate.is_empty() {
            return Ok(());
        }
        self.run_pipeline(guard, coalescer_txs(plain_commits(immediate)))
    }

    /// Flushes any buffered coalescer drafts and commits an immediate [`OpKind::GitTransition`]
    /// milestone event.
    pub fn record_git_transition_event(&self, event: WorkspaceEvent) -> Result<()> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let mut txs = coalescer_txs(guard.coalescer.drain_all_commits());
        txs.push(vec![CoalescedCommit {
            event,
            deferred_cas: None,
        }]);
        self.cv.notify_one();
        self.run_pipeline(guard, txs)
    }

    /// Returns `true` if the write coalescer currently buffers (or has in flight) a tracked write
    /// for `(branch_id, rel_path)`.
    #[must_use]
    pub fn has_pending_write(&self, branch_id: &BranchId, rel_path: &RelPath) -> bool {
        let guard = self.lock_inner_raw();
        guard.coalescer.has_pending_write(branch_id, rel_path)
            || guard.gc.has_in_flight_path(branch_id, rel_path)
    }

    /// Returns `true` if an unsolidified deferred CAS snapshot is buffered for `(branch_id, rel_path)`.
    #[must_use]
    pub fn has_deferred_cas(&self, branch_id: &BranchId, rel_path: &RelPath) -> bool {
        let guard = self.lock_inner_raw();
        guard.coalescer.has_deferred_cas(branch_id, rel_path)
    }

    /// Peeks the buffered `after_state` for any pending tracked write on `(branch_id, rel_path)`.
    #[must_use]
    pub fn peek_pending_write_state(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Option<FileState> {
        let guard = self.lock_inner_raw();
        guard
            .coalescer
            .peek_pending_write_state(branch_id, rel_path)
            .cloned()
    }

    /// Immediately solidifies any buffered deferred CAS write (and commits its WAL/SQLite event)
    /// on `(branch_id, rel_path)`, returning `Ok(true)` if a pending write was flushed.
    pub fn solidify_deferred_for_path(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Result<bool> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let flushed = guard
            .coalescer
            .flush_exact_path_commits(branch_id, rel_path);
        let did_flush = !flushed.is_empty();
        if !did_flush && !guard.gc.has_in_flight_path(branch_id, rel_path) {
            return Ok(false);
        }
        self.run_pipeline(guard, coalescer_txs(flushed))?;
        Ok(did_flush)
    }

    /// Flushes any buffered write on `(branch_id, rel_path)` when accessed by another `(actor_id, session_id)`.
    pub fn on_external_access(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
        actor_id: &ActorId,
        session_id: &SessionId,
    ) -> Result<()> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let flushed = guard
            .coalescer
            .on_external_access_commits(branch_id, rel_path, actor_id, session_id);
        if flushed.is_empty() && !guard.gc.has_in_flight_path(branch_id, rel_path) {
            return Ok(());
        }
        self.run_pipeline(guard, coalescer_txs(flushed))
    }

    /// Flushes and commits all buffered events on `branch_id` matching `prefix` or `prefix/...`.
    pub fn flush_path_or_prefix(&self, branch_id: &BranchId, prefix: &RelPath) -> Result<()> {
        self.flush_prefix_and_commit(branch_id, prefix, Vec::new())
    }

    /// Flushes buffered writes on `branch_id` matching `prefix` or `prefix/...` and commits them
    /// followed by `events` (e.g. the `Unlink` that removes the path) as separate WAL txs in one
    /// group commit: one lock-free CAS solidification pass, one WAL fsync, one SQLite transaction.
    pub fn flush_prefix_and_commit(
        &self,
        branch_id: &BranchId,
        prefix: &RelPath,
        events: Vec<WorkspaceEvent>,
    ) -> Result<()> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let flushed = guard
            .coalescer
            .flush_path_or_prefix_commits(branch_id, prefix);
        if flushed.is_empty()
            && events.is_empty()
            && !guard.gc.has_in_flight_prefix(branch_id, prefix)
        {
            return Ok(());
        }
        let mut txs = coalescer_txs(flushed);
        if !events.is_empty() {
            txs.push(plain_commits(events));
        }
        self.run_pipeline(guard, txs)
    }

    /// Drains and commits all currently buffered coalescer events and pending ReadSet entries
    /// without stopping the flusher thread.
    pub fn flush_all(&self) -> Result<()> {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.check_healthy()?;
        let remaining = guard.coalescer.drain_all_commits();
        self.run_pipeline(guard, coalescer_txs(remaining))?;
        let mut guard = self.lock_inner();
        guard.check_healthy()?;
        self.flush_pending_readsets_locked(&mut guard)
    }

    /// Invokes `f` with exclusive mutable access to the underlying [`Journal`], optionally
    /// flushing buffered coalescer drafts first (and always flushing pending ReadSet entries).
    ///
    /// Storage/I/O/serialization errors returned by `f` trip the circuit breaker, whereas
    /// user validation or lookup errors (`NotFound`, `Conflict`, `InvalidArgument`, `InvalidPath`,
    /// `InvalidHash`) are propagated without poisoning the engine.
    pub fn with_journal_mut<F, R>(&self, flush_coalescer: bool, f: F) -> Result<R>
    where
        F: FnOnce(&mut Journal) -> Result<R>,
    {
        self.with_journal_preflight_then_commit(
            flush_coalescer,
            |_| Ok(()),
            |journal, ()| f(journal),
        )
    }

    /// Runs a read-only `preflight` against [`MetaDb`] before invoking `commit` on [`Journal`],
    /// optionally flushing buffered coalescer drafts first (and always flushing pending ReadSets).
    ///
    /// Any error returned by `preflight` is propagated immediately **without** setting
    /// `last_error` (preserving engine health for subsequent writes), whereas errors from `commit`
    /// follow [`should_trip_circuit_breaker`].
    pub fn with_journal_preflight_then_commit<P, C, T, R>(
        &self,
        flush_coalescer: bool,
        preflight: P,
        commit: C,
    ) -> Result<R>
    where
        P: FnOnce(&MetaDb) -> Result<T>,
        C: FnOnce(&mut Journal, T) -> Result<R>,
    {
        let _held = HeldEngineGuard::enter(self);
        // Drain coalescer and wait for all in-flight tickets until `inner` stays held with zero
        // pending drafts or tickets. `lock_inner` alone is not enough: it releases `inner` while
        // waiting, and the flusher can then move expired drafts out of the coalescer into a newer
        // ticket. Those writes are in neither the coalescer nor the journal yet, so a checkpoint
        // taken now would silently miss them.
        let mut guard = loop {
            let mut guard = self.lock_inner();
            guard.check_healthy()?;
            if flush_coalescer {
                let remaining = guard.coalescer.drain_all_commits();
                if !remaining.is_empty() {
                    self.run_pipeline(guard, coalescer_txs(remaining))?;
                    continue;
                }
                if guard.gc.has_open_tickets() {
                    continue;
                }
            }
            break guard;
        };
        self.flush_pending_readsets_locked(&mut guard)?;
        let mut journal = self.lock_journal();
        let prepared = preflight(journal.db())?;
        let seq_before = journal.next_seq();
        match commit(&mut journal, prepared) {
            Ok(res) => {
                if journal.next_seq() != seq_before
                    && let Ok(updated_seqs) = journal.db().branch_max_seqs()
                {
                    *self.branch_seqs.write().unwrap_or_else(|e| e.into_inner()) = updated_seqs;
                }
                Ok(res)
            }
            Err(err) => {
                if should_trip_circuit_breaker(&err) {
                    let msg = err.to_string();
                    eprintln!("epochfs: journal operation error: {msg}");
                    self.set_last_error(&mut guard, msg);
                }
                Err(err)
            }
        }
    }

    /// Queries the indexed `ContentHash` of `(branch_id, rel_path)` when its recorded size matches
    /// `expected_size`, flushing any pending coalescer writes for that path first so same-size
    /// buffered overwrites on unreadable (`0o200`/`0o000`) files never return a stale tree hash
    /// or leave their base blob unsolidified in `cas/`.
    #[must_use]
    pub fn lookup_tree_hash(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
        expected_size: u64,
    ) -> Option<ContentHash> {
        // Check buffered and in-flight writes under one lock hold, before any wait: a write that
        // moves from the coalescer into a ticket during a wait would otherwise be missed.
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        let flushed = guard
            .coalescer
            .flush_path_or_prefix_commits(branch_id, rel_path);
        if !flushed.is_empty() || guard.gc.has_open_tickets() {
            if guard.check_healthy().is_err()
                || self.run_pipeline(guard, coalescer_txs(flushed)).is_err()
            {
                return None;
            }
            guard = self.lock_inner();
        }
        let result = self
            .lock_journal()
            .db()
            .get_tree_entry(branch_id, rel_path)
            .ok()
            .flatten()
            .filter(|entry| entry.size == expected_size)
            .and_then(|entry| entry.content_hash);
        drop(guard);
        result
    }

    /// Signals the background flusher to exit, drains all remaining buffered events and ReadSet
    /// entries, and commits them.
    pub fn stop_and_drain(&self) {
        let mut guard = self.lock_inner_raw();
        let _held = HeldEngineGuard::enter(self);
        guard.stop = true;
        let remaining = guard.coalescer.drain_all_commits();
        let _ = guard
            .check_healthy()
            .and_then(|()| self.run_pipeline(guard, coalescer_txs(remaining)));
        let mut guard = self.lock_inner();
        let _ = self.flush_pending_readsets_locked(&mut guard);
        self.cv.notify_all();
    }

    /// Stops and drains buffered events and pending ReadSet entries, then joins `flusher` if provided.
    pub fn shutdown(&self, flusher: Option<JoinHandle<()>>) {
        self.stop_and_drain();
        if let Some(handle) = flusher {
            let _ = handle.join();
        }
        let _ = self.flush_pending_readsets_sync();
    }
}

fn should_trip_circuit_breaker(err: &EpochError) -> bool {
    !matches!(
        err,
        EpochError::NotFound(_)
            | EpochError::Conflict(_)
            | EpochError::InvalidArgument(_)
            | EpochError::InvalidPath { .. }
            | EpochError::InvalidHash(_)
    )
}

fn flusher_loop(engine: Arc<EngineState>) {
    let mut guard = engine.inner.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        if guard.stop {
            let _ = engine.flush_pending_readsets_locked(&mut guard);
            break;
        }
        let now = Instant::now();
        let coalesce_dl = guard.coalescer.next_deadline();
        let readset_dl = engine.pending_readset_deadline(now);
        let next_dl = match (coalesce_dl, readset_dl) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        match next_dl {
            None => {
                guard = engine.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
            Some(deadline) => {
                if deadline <= now {
                    let expired = guard.coalescer.drain_expired_commits(now);
                    if !expired.is_empty() && guard.check_healthy().is_ok() {
                        let _ = engine.run_pipeline(guard, coalescer_txs(expired));
                        guard = engine.inner.lock().unwrap_or_else(|e| e.into_inner());
                    }
                    if readset_dl.is_some_and(|dl| dl <= now) {
                        let _ = engine.flush_pending_readsets_locked(&mut guard);
                    }
                } else {
                    let dur = deadline.saturating_duration_since(now);
                    let (next_guard, _) = engine
                        .cv
                        .wait_timeout(guard, dur)
                        .unwrap_or_else(|e| e.into_inner());
                    guard = next_guard;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Bounded 5-second LRU process attribution cache (`PidLruCache`)
// ---------------------------------------------------------------------------

/// Cached caller attribution entry stored in [`PidLruCache`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedPidEntry {
    pub starttime: u64,
    pub tool: ToolContext,
    pub actor_session: Option<(ActorId, SessionId)>,
    pub cached_at: Instant,
}

impl CachedPidEntry {
    /// Attaches an optional live-resolved `(TrustLevel, EvidenceSource)` pair to this entry.
    #[must_use]
    pub fn with_resolved_trust(
        self,
        resolved_trust: Option<(TrustLevel, EvidenceSource)>,
    ) -> CachedPidResolution {
        CachedPidResolution {
            starttime: self.starttime,
            tool: self.tool,
            actor_session: self.actor_session,
            resolved_trust,
            cached_at: self.cached_at,
        }
    }
}

/// Extended cached PID attribution entry carrying `resolved_trust` so repeated syscalls from a
/// live `(pid, starttime, exe_basename)` process return the original `(TrustLevel, EvidenceSource)`
/// directly, while post-exit (`ENOENT`) lookups still degrade to `(TrustLevel::L1, EvidenceSource::PidCache)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedPidResolution {
    pub starttime: u64,
    pub tool: ToolContext,
    pub actor_session: Option<(ActorId, SessionId)>,
    pub resolved_trust: Option<(TrustLevel, EvidenceSource)>,
    pub cached_at: Instant,
}

impl From<CachedPidResolution> for CachedPidEntry {
    fn from(res: CachedPidResolution) -> Self {
        Self {
            starttime: res.starttime,
            tool: res.tool,
            actor_session: res.actor_session,
            cached_at: res.cached_at,
        }
    }
}

#[derive(Debug)]
struct LruNode {
    pid: u32,
    entry: CachedPidEntry,
    resolved_trust: Option<(TrustLevel, EvidenceSource)>,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Bounded doubly-linked arena LRU cache with TTL expiration and `starttime` PID-reuse protection.
#[derive(Debug)]
pub struct PidLruCache {
    capacity: usize,
    ttl: Duration,
    index: HashMap<u32, usize>,
    nodes: Vec<Option<LruNode>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl Default for PidLruCache {
    fn default() -> Self {
        Self::new(DEFAULT_PID_CACHE_CAPACITY, DEFAULT_PID_CACHE_TTL)
    }
}

impl PidLruCache {
    /// Creates a new [`PidLruCache`] with bounded `capacity` (clamped to `>= 1`) and entry `ttl`.
    #[must_use]
    pub fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity: capacity.max(1),
            ttl,
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
        }
    }

    /// Returns the maximum number of entries retained by this cache.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the configured entry time-to-live.
    #[must_use]
    pub const fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Returns the current number of cached entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// Returns `true` if no entries are currently cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// Looks up `pid` at `now`, evicting and returning `None` if its TTL has expired.
    pub fn get(&mut self, pid: u32, now: Instant) -> Option<CachedPidEntry> {
        self.get_with_trust(pid, now).map(CachedPidEntry::from)
    }

    /// Looks up `pid` at `now` including any cached live `resolved_trust`, evicting if expired.
    pub fn get_with_trust(&mut self, pid: u32, now: Instant) -> Option<CachedPidResolution> {
        let idx = *self.index.get(&pid)?;
        let expired = {
            let node = self.nodes[idx].as_ref()?;
            now.saturating_duration_since(node.entry.cached_at) > self.ttl
        };
        if expired {
            self.remove_idx(idx);
            return None;
        }
        self.move_to_front(idx);
        self.nodes[idx]
            .as_ref()
            .map(|n| n.entry.clone().with_resolved_trust(n.resolved_trust))
    }

    /// Looks up `(pid, expected_starttime)` at `now`, evicting the entry and returning `None` if
    /// expired or if `entry.starttime != expected_starttime` (PID reuse detected).
    pub fn get_if_starttime(
        &mut self,
        pid: u32,
        expected_starttime: u64,
        now: Instant,
    ) -> Option<CachedPidEntry> {
        self.get_if_starttime_with_trust(pid, expected_starttime, now)
            .map(CachedPidEntry::from)
    }

    /// Looks up `(pid, expected_starttime)` at `now` including `resolved_trust`, evicting and
    /// returning `None` if expired or if `entry.starttime != expected_starttime`.
    pub fn get_if_starttime_with_trust(
        &mut self,
        pid: u32,
        expected_starttime: u64,
        now: Instant,
    ) -> Option<CachedPidResolution> {
        let res = self.get_with_trust(pid, now)?;
        if res.starttime != expected_starttime {
            self.remove(pid);
            return None;
        }
        Some(res)
    }

    /// Removes `pid` from the cache if present.
    pub fn remove(&mut self, pid: u32) -> Option<CachedPidEntry> {
        let idx = *self.index.get(&pid)?;
        self.remove_idx(idx)
    }

    /// Clears all entries from the cache.
    pub fn clear(&mut self) {
        self.index.clear();
        self.nodes.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
    }

    /// Inserts or updates `pid` at the MRU head (with `resolved_trust = None`), evicting the LRU tail if at capacity.
    pub fn put(&mut self, pid: u32, entry: CachedPidEntry) {
        self.put_with_trust(pid, entry, None);
    }

    /// Inserts or updates `pid` at the MRU head with an optional live `resolved_trust`, evicting the LRU tail if at capacity.
    pub fn put_with_trust(
        &mut self,
        pid: u32,
        entry: CachedPidEntry,
        resolved_trust: Option<(TrustLevel, EvidenceSource)>,
    ) {
        if let Some(&idx) = self.index.get(&pid) {
            if let Some(node) = self.nodes[idx].as_mut() {
                node.entry = entry;
                node.resolved_trust = resolved_trust;
            }
            self.move_to_front(idx);
            return;
        }

        if self.index.len() >= self.capacity
            && let Some(tail_idx) = self.tail
        {
            self.remove_idx(tail_idx);
        }

        let node = LruNode {
            pid,
            entry,
            resolved_trust,
            prev: None,
            next: self.head,
        };
        let idx = if let Some(free_idx) = self.free.pop() {
            self.nodes[free_idx] = Some(node);
            free_idx
        } else {
            let new_idx = self.nodes.len();
            self.nodes.push(Some(node));
            new_idx
        };

        if let Some(old_head) = self.head
            && let Some(h) = self.nodes[old_head].as_mut()
        {
            h.prev = Some(idx);
        }
        self.head = Some(idx);
        if self.tail.is_none() {
            self.tail = Some(idx);
        }
        self.index.insert(pid, idx);
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        if let Some(node) = self.nodes[idx].as_mut() {
            node.prev = None;
            node.next = self.head;
        }
        if let Some(old_head) = self.head
            && let Some(h) = self.nodes[old_head].as_mut()
        {
            h.prev = Some(idx);
        }
        self.head = Some(idx);
        if self.tail.is_none() {
            self.tail = Some(idx);
        }
    }

    fn unlink(&mut self, idx: usize) {
        let Some(node) = self.nodes[idx].as_ref() else {
            return;
        };
        let prev = node.prev;
        let next = node.next;
        if let Some(p) = prev {
            if let Some(pn) = self.nodes[p].as_mut() {
                pn.next = next;
            }
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            if let Some(nn) = self.nodes[n].as_mut() {
                nn.prev = prev;
            }
        } else {
            self.tail = prev;
        }
    }

    fn remove_idx(&mut self, idx: usize) -> Option<CachedPidEntry> {
        self.unlink(idx);
        if let Some(removed) = self.nodes[idx].take() {
            self.index.remove(&removed.pid);
            self.free.push(idx);
            return Some(removed.entry);
        }
        None
    }
}

// ---------------------------------------------------------------------------
// 4. Shared session, multi-view, and daemon control protocol structures
// ---------------------------------------------------------------------------

/// Validates a workspace identifier or alias (`ws_id` / `--name`).
///
/// Must be `1..=128` ASCII characters matching `[A-Za-z0-9._-]` and not `"."` or `".."`.
/// Rejects commas, backslashes, slashes, colons, whitespace, and control characters so
/// `fsname=epochfs:<ws_id>` FUSE mount options and `/proc/self/mountinfo` parsing remain unambiguous.
pub fn validate_ws_id(id: &str) -> Result<()> {
    if !(1..=128).contains(&id.len())
        || id == "."
        || id == ".."
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(EpochError::InvalidArgument(format!(
            "invalid workspace name '{id}': must be 1..=128 ASCII [A-Za-z0-9._-] characters and not '.' or '..'"
        )));
    }
    Ok(())
}

/// Returns `true` iff `token` is strictly 16..=64 lowercase ASCII hexadecimal characters (`[0-9a-f]`).
#[must_use]
pub fn is_valid_session_token(token: &str) -> bool {
    (16..=64).contains(&token.len())
        && token
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Persisted metadata for a controlled session launched via `epochfs run`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlledSessionRecord {
    pub token: String,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub root_pid: u32,
    pub root_starttime: u64,
    #[serde(default)]
    pub cgroup_scope: Option<String>,
    pub created_ns: i64,
    #[serde(default)]
    pub ended_ns: Option<i64>,
}

impl ControlledSessionRecord {
    /// Validates token format and non-empty `actor_id` / `session_id` invariants after deserialization.
    pub fn validate(&self) -> Result<()> {
        if !is_valid_session_token(&self.token) {
            return Err(EpochError::InvalidArgument(format!(
                "invalid session token '{}': must be 16..=64 lowercase hex chars [0-9a-f]",
                self.token
            )));
        }
        if self.actor_id.as_str().is_empty() || self.session_id.as_str().is_empty() {
            return Err(EpochError::InvalidArgument(
                "actor_id and session_id must not be empty".to_string(),
            ));
        }
        if self.actor_id.as_str().chars().any(char::is_control)
            || self.session_id.as_str().chars().any(char::is_control)
        {
            return Err(EpochError::InvalidArgument(
                "actor_id and session_id must not contain control characters".to_string(),
            ));
        }
        Ok(())
    }
}

/// Mount view isolation mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ViewKind {
    /// Primary shared workspace mountpoint (resolves via cgroup -> lineage -> token -> fallback).
    PrimaryShared,
    /// Per-session dedicated mount view (`L3` + `MountView` structural isolation).
    IsolatedSession,
}

/// Dynamic registration entry for a mounted workspace VFS view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewRegistration {
    pub view_id: String,
    pub mount_point: PathBuf,
    pub kind: ViewKind,
    pub default_actor: ActorId,
    pub default_session: SessionId,
}

/// Metadata describing an active primary or secondary workspace VFS view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveViewInfo {
    pub view_id: String,
    pub mountpoint: PathBuf,
    pub is_primary: bool,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub trust_level: TrustLevel,
}

/// Wire representation of an active in-flight `TrackedWritable` file handle.
pub type WireInFlightHandle = InFlightHandleInfo;

/// Wire representation of a workspace checkpoint returned over `daemon.sock`.
pub type WireCheckpointInfo = CheckpointRecord;

/// Wire representation of a workspace restore/rollback report returned over `daemon.sock`.
pub type WireRestoreReport = RestoreReport;

/// Wire representation of a conflict resolution report returned over `daemon.sock`.
pub type WireConflictResolveReport = ConflictResolveReport;

/// Control request sent over `<state_dir>/daemon.sock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DaemonRequest {
    Ping,
    ListViews,
    LockMetrics,
    CreateView {
        view_id: Option<String>,
        mountpoint: PathBuf,
        actor_id: ActorId,
        session_id: SessionId,
    },
    RemoveView {
        target: String,
    },
    Flush,
    FlushReadSets,
    CheckpointCreate {
        name: String,
        #[serde(default)]
        note: Option<String>,
        #[serde(default)]
        actor_id: Option<ActorId>,
        #[serde(default)]
        session_id: Option<SessionId>,
    },
    Restore {
        rev: String,
        #[serde(default)]
        paths: Vec<RelPath>,
        #[serde(default)]
        force: bool,
        #[serde(default)]
        is_rollback: bool,
        #[serde(default)]
        actor_id: Option<ActorId>,
        #[serde(default)]
        session_id: Option<SessionId>,
    },
    ResolveConflict {
        conflict: String,
        strategy: ConflictKeepStrategy,
        #[serde(default)]
        force: bool,
        #[serde(default)]
        actor_id: Option<ActorId>,
        #[serde(default)]
        session_id: Option<SessionId>,
    },
    /// Separate wire variants ensure an older daemon cannot silently ignore the precondition.
    RestorePreviewed {
        rev: String,
        paths: Vec<RelPath>,
        force: bool,
        preview_token: String,
    },
    ResolveConflictPreviewed {
        conflict: String,
        strategy: ConflictKeepStrategy,
        force: bool,
        preview_token: String,
    },
    /// Commits everything that is buffered, including ReadSets, ahead of a merge.
    SettleForMerge,
    /// Commits a merge into this branch.
    Merge {
        /// Names a stored [`PreparedMerge`](crate::merge::commit::PreparedMerge), which can be larger
        /// than a request.
        merge_id: String,
    },
}

/// Control response returned over `<state_dir>/daemon.sock`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DaemonResponse {
    Pong {
        pid: u32,
        ws_id: String,
        lower_dir: PathBuf,
        branch: String,
    },
    Views {
        views: Vec<ActiveViewInfo>,
    },
    LockMetrics {
        metrics: JournalLockStats,
    },
    ViewCreated {
        view: ActiveViewInfo,
    },
    ViewRemoved {
        view_id: String,
        mountpoint: PathBuf,
    },
    Flushed,
    CheckpointCreated {
        checkpoint: CheckpointRecord,
    },
    Restored {
        report: RestoreReport,
    },
    ConflictResolved {
        report: ConflictResolveReport,
    },
    PreviewStale,
    SettledForMerge {
        /// Files that are open and have changes that are in no event yet. The list may be cut short.
        unsaved: Vec<RelPath>,
        /// Whether the mount ignores build directories and the like.
        bypass_enabled: bool,
    },
    Merged {
        outcome: crate::merge::commit::CommitOutcome,
    },
    Error {
        message: String,
    },
}

// ---------------------------------------------------------------------------
// 5. Pure-string `/proc/self/mountinfo` unescaping & EpochFS mount discovery
// ---------------------------------------------------------------------------

/// Decodes 3-digit octal escapes (such as `\040` space, `\011` tab, `\012` newline, `\134`
/// backslash, and octal-escaped multi-byte UTF-8 sequences) from a `mountinfo` field into a `String`.
#[must_use]
pub fn unescape_mountinfo_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && (b'0'..=b'3').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

/// Parses `/proc/self/mountinfo` text lines (`pre - post` where `post`'s second field has the form
/// `epochfs:<ws_id>`) and returns matching `(ws_id, unescaped_mountpoint)` pairs.
///
/// When `filter_ws_id` is `Some(target)`, only entries with `ws_id == target` are returned; when
/// `None`, all active `epochfs:<ws_id>` mounts are returned in mountinfo order.
#[must_use]
pub fn parse_epochfs_mountinfo(raw: &str, filter_ws_id: Option<&str>) -> Vec<(String, String)> {
    let mut results = Vec::new();
    for line in raw.lines() {
        let Some((pre, post)) = line.split_once(" - ") else {
            continue;
        };
        let Some(mountpoint_field) = pre.split_whitespace().nth(4) else {
            continue;
        };
        let Some(src_field) = post.split_whitespace().nth(1) else {
            continue;
        };
        let src = unescape_mountinfo_path(src_field);
        let Some(ws_id) = src.strip_prefix("epochfs:") else {
            continue;
        };
        if ws_id.is_empty() {
            continue;
        }
        if let Some(expected) = filter_ws_id
            && ws_id != expected
        {
            continue;
        }
        results.push((ws_id.to_string(), unescape_mountinfo_path(mountpoint_field)));
    }
    results
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use tempfile::TempDir;

    use super::*;
    use crate::model::{EventMeta, EvidenceSource, FileKind, FileState, InodeId, OpKind};
    use crate::version::HistoryFilter;
    use crate::wal_meta::{MAX_PAYLOAD_LEN, MetaDb};

    fn sample_tool(pid: u32) -> ToolContext {
        ToolContext {
            tool_name: format!("tool-{pid}"),
            pid,
            ppid: 1,
            exe_basename: format!("tool-{pid}"),
        }
    }

    fn sample_draft(
        rel: &str,
        actor: &str,
        session: &str,
        op: OpKind,
        content: &[u8],
        ino: u64,
    ) -> DraftEvent {
        DraftEvent {
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new(actor),
            session_id: SessionId::new(session),
            tool: sample_tool(42),
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new(rel).unwrap(),
            dst_path: None,
            inode_id: InodeId(ino),
            before_state: FileState::default(),
            after_state: FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: content.len() as u64,
                mode: 0o644,
                content_hash: Some(ContentHash::of(content)),
            },
            meta: EventMeta {
                coalesced_count: 1,
                ..EventMeta::default()
            },
        }
    }

    #[test]
    fn shared_inode_table_transfers_future_pins_and_keeps_unnamed_ids_distinct() {
        let table = SharedInodeTable::new();
        let future = ROOT_INODE_ID + 1;
        table.pin(future);
        table.pin(future);
        table.unpin(future);
        assert_eq!(table.pin_count(future), 1);
        let path = Path::new("future");
        assert_eq!(table.get_or_alloc_ref(path), future);
        assert_eq!(table.pin_count(future), 1);
        assert_eq!(table.remove_path(path), Some(future));
        assert_eq!(table.get_rel(future).as_deref(), Some(path));
        table.unpin(future);
        assert!(table.get_rel(future).is_none());
        assert_eq!(table.pin_count(future), 0);

        let unnamed = table.alloc_unnamed();
        let ephemeral = table.peek_or_alloc_ephemeral(path);
        table.pin(unnamed);
        table.pin(ephemeral);
        let live = table.get_or_alloc(path.to_path_buf());
        assert!(future < unnamed && unnamed < ephemeral && ephemeral < live);
        assert_eq!(table.pin_count(live), 0);
        for ino in [unnamed, ephemeral] {
            assert!(table.get_rel(ino).is_none());
            assert_eq!(table.pin_count(ino), 1);
            table.unpin(ino);
            assert_eq!(table.pin_count(ino), 0);
        }
    }

    #[test]
    fn shared_inode_table_pin_unpin_racing_allocation_preserve_counts() {
        let table = SharedInodeTable::new();
        let ids = ROOT_INODE_ID + 1..=ROOT_INODE_ID + 256;
        for ino in ids.clone() {
            table.pin(ino);
            table.pin(ino);
        }
        let start = std::sync::Barrier::new(3);
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for ino in ids.clone() {
                    table.pin(ino);
                }
            });
            scope.spawn(|| {
                start.wait();
                for ino in ids.clone() {
                    table.unpin(ino);
                }
            });
            start.wait();
            for ino in ids.clone() {
                assert_eq!(table.get_or_alloc(PathBuf::from(ino.to_string())), ino);
                assert!((1..=3).contains(&table.pin_count(ino)));
            }
        });
        for ino in ids {
            assert_eq!(table.pin_count(ino), 2);
            table.unpin(ino);
            table.unpin(ino);
            assert_eq!(table.pin_count(ino), 0);
        }
        let inner = table.inner.read().unwrap();
        assert!(inner.unmapped_pins.lock().unwrap().is_empty());
    }

    #[test]
    fn shared_inode_table_read_paths_and_pin_unpin_share_read_lock_without_blocking() {
        use std::sync::mpsc;

        let table = Arc::new(SharedInodeTable::new());
        let ino = table.get_or_alloc(PathBuf::from("src/hot.rs"));
        table.pin(ino);
        assert!(table.is_unlocked());

        // Hold a shared read lock on this thread and verify a second thread can execute
        // `get_live_rel`, `get_ino`, `is_live`, existing-path `get_or_alloc`,
        // `peek_or_alloc_ephemeral`, `pin`, `unpin`, and `pin_count` concurrently without blocking.
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let t2 = Arc::clone(&table);
        let worker = thread::spawn(move || {
            started_rx.recv().unwrap();
            assert_eq!(t2.get_live_rel(ino), Some(PathBuf::from("src/hot.rs")));
            assert_eq!(t2.get_ino(Path::new("src/hot.rs")), Some(ino));
            assert!(t2.is_live(ino));
            assert_eq!(t2.get_or_alloc(PathBuf::from("src/hot.rs")), ino);
            assert_eq!(t2.peek_or_alloc_ephemeral(Path::new("src/hot.rs")), ino);
            let eph = t2.peek_or_alloc_ephemeral(Path::new("src/new_ephemeral.rs"));
            assert!(eph > ino);
            t2.pin(ino);
            assert_eq!(t2.pin_count(ino), 2);
            t2.unpin(ino);
            assert_eq!(t2.pin_count(ino), 1);
            let _ = done_tx.send(());
        });

        let completed_while_read_locked = table.with_read_lock_held(|| {
            assert!(!table.is_unlocked());
            started_tx.send(()).unwrap();
            done_rx.recv_timeout(Duration::from_secs(3)).is_ok()
        });
        worker.join().unwrap();
        assert!(
            completed_while_read_locked,
            "read-only lookups, existing-path get_or_alloc, and live pin/unpin must share RwLock read lock"
        );
        assert!(table.is_unlocked());
        table.unpin(ino);
        assert_eq!(table.pin_count(ino), 0);
    }

    #[test]
    fn shared_inode_table_concurrent_pin_unpin_unlink_rename_stress_leaves_no_orphan_leaks() {
        let table = Arc::new(SharedInodeTable::new());
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::new();

        for tid in 0..8usize {
            let t = Arc::clone(&table);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for round in 0..200usize {
                    let p_a = PathBuf::from(format!("d{}/f_{}.txt", tid % 2, round % 16));
                    let p_b = PathBuf::from(format!("d{}/g_{}.txt", tid % 2, round % 16));
                    let ino = t.get_or_alloc(p_a.clone());
                    t.pin(ino);
                    let _ = t.get_live_rel(ino);
                    let _ = t.is_live(ino);
                    let _ = t.get_ino(&p_a);
                    if (tid + round) % 5 == 0 {
                        let _ = t.rename(&p_a, &p_b, false);
                    } else if (tid + round) % 7 == 0 {
                        let _ = t.remove_path(&p_b);
                    }
                    t.unpin(ino);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(table.is_unlocked());
        // Remove all remaining live subtrees and verify every inode's pin_count is 0 and reclaimed.
        table.remove_path_or_subtree(Path::new("d0"));
        table.remove_path_or_subtree(Path::new("d1"));
        assert!(table.collect_prefix_entries(Path::new("d0")).is_empty());
        assert!(table.collect_prefix_entries(Path::new("d1")).is_empty());
        assert_eq!(table.get_rel(ROOT_INODE_ID), Some(PathBuf::new()));
        let inner = table.inner.read().unwrap();
        assert_eq!(inner.ino_to_entry.len(), 1);
        assert!(inner.unmapped_pins.lock().unwrap().is_empty());
    }

    #[test]
    fn shared_inode_table_preserves_root_and_unifies_multiview_inodes() {
        let table = Arc::new(SharedInodeTable::new());
        assert_eq!(table.get_rel(ROOT_INODE_ID), Some(PathBuf::new()));
        assert_eq!(table.get_ino(Path::new("")), Some(ROOT_INODE_ID));
        assert_eq!(table.remove_path(Path::new("")), None);
        table.remove_ino_if_unpinned(ROOT_INODE_ID);
        assert_eq!(table.get_rel(ROOT_INODE_ID), Some(PathBuf::new()));

        // Concurrent multi-view allocations of overlapping and distinct paths.
        let threads = 6usize;
        let barrier = Arc::new(Barrier::new(threads));
        let mut handles = Vec::new();
        for tid in 0..threads {
            let t = Arc::clone(&table);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                let shared_ino = t.get_or_alloc(PathBuf::from("src/shared.rs"));
                t.pin(shared_ino);
                let private_ino = t.get_or_alloc(PathBuf::from(format!("src/view_{tid}.rs")));
                t.pin(private_ino);
                (shared_ino, private_ino)
            }));
        }

        let results: Vec<(u64, u64)> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let shared_ino = results[0].0;
        assert!(shared_ino >= 2);
        for &(s_ino, p_ino) in &results {
            assert_eq!(s_ino, shared_ino);
            assert_ne!(p_ino, shared_ino);
        }

        let mut private_inos: Vec<u64> = results.iter().map(|r| r.1).collect();
        private_inos.sort_unstable();
        private_inos.dedup();
        assert_eq!(private_inos.len(), threads);
        assert_eq!(table.pin_count(shared_ino), threads as u64);

        // Unpinning all views keeps live directory entries stable across FORGET.
        for _ in 0..threads {
            table.unpin(shared_ino);
        }
        assert_eq!(table.pin_count(shared_ino), 0);
        assert_eq!(table.get_ino(Path::new("src/shared.rs")), Some(shared_ino));
        assert_eq!(
            table.get_rel(shared_ino),
            Some(PathBuf::from("src/shared.rs"))
        );
        assert_eq!(
            table.get_or_alloc(PathBuf::from("src/shared.rs")),
            shared_ino
        );
    }

    #[test]
    fn shared_inode_table_pin_unpin_unlink_rename_and_exchange() {
        let table = SharedInodeTable::new();

        // 1. Pinned unlink keeps `ino_to_rel` alive until last unpin, even if a new file reuses path.
        let ino_old = table.get_or_alloc(PathBuf::from("a.txt"));
        table.pin(ino_old);
        table.pin(ino_old);
        assert_eq!(table.remove_path(Path::new("a.txt")), Some(ino_old));
        assert_eq!(table.get_ino(Path::new("a.txt")), None);
        assert_eq!(table.get_rel(ino_old), Some(PathBuf::from("a.txt")));

        // Recreating `a.txt` allocates a fresh inode while `ino_old` remains pinned.
        let ino_recreated = table.get_or_alloc(PathBuf::from("a.txt"));
        assert_ne!(ino_recreated, ino_old);
        assert_eq!(table.get_ino(Path::new("a.txt")), Some(ino_recreated));

        table.unpin(ino_old);
        assert_eq!(table.get_rel(ino_old), Some(PathBuf::from("a.txt")));
        table.unpin(ino_old);
        assert_eq!(table.get_rel(ino_old), None);
        // Live recreated entry is untouched by orphan reclamation!
        assert_eq!(table.get_ino(Path::new("a.txt")), Some(ino_recreated));
        assert_eq!(table.get_rel(ino_recreated), Some(PathBuf::from("a.txt")));

        // 2. Unpinned unlink removes both maps immediately.
        let ino_temp = table.get_or_alloc(PathBuf::from("temp.txt"));
        assert_eq!(table.remove_path(Path::new("temp.txt")), Some(ino_temp));
        assert_eq!(table.get_rel(ino_temp), None);
        assert_eq!(table.get_ino(Path::new("temp.txt")), None);

        // 3. Rename overwrite with pinned vs unpinned target, plus directory prefix migration.
        let ino_dir = table.get_or_alloc(PathBuf::from("dir"));
        let ino_sub = table.get_or_alloc(PathBuf::from("dir/sub.rs"));
        let ino_dst_pinned = table.get_or_alloc(PathBuf::from("dst/old_pinned.rs"));
        let ino_dst_unpinned = table.get_or_alloc(PathBuf::from("dst/old_unpinned.rs"));
        table.pin(ino_dst_pinned);

        let mut expected_overwritten = vec![ino_dst_pinned, ino_dst_unpinned];
        expected_overwritten.sort_unstable();
        let overwritten = table.rename(Path::new("dir"), Path::new("dst"), false);
        assert_eq!(overwritten, expected_overwritten);

        // Unpinned overwritten inode is reclaimed immediately; pinned overwritten stays until unpinned.
        assert_eq!(table.get_rel(ino_dst_unpinned), None);
        assert_eq!(
            table.get_rel(ino_dst_pinned),
            Some(PathBuf::from("dst/old_pinned.rs"))
        );
        table.unpin(ino_dst_pinned);
        assert_eq!(table.get_rel(ino_dst_pinned), None);

        // Moved subtree preserves logical InodeIds at updated paths.
        assert_eq!(table.get_ino(Path::new("dir")), None);
        assert_eq!(table.get_ino(Path::new("dst")), Some(ino_dir));
        assert_eq!(table.get_rel(ino_dir), Some(PathBuf::from("dst")));
        assert_eq!(table.get_ino(Path::new("dst/sub.rs")), Some(ino_sub));
        assert_eq!(table.get_rel(ino_sub), Some(PathBuf::from("dst/sub.rs")));

        // 4. RENAME_EXCHANGE swaps subtrees without overwriting or dropping any inode.
        let ino_other = table.get_or_alloc(PathBuf::from("other"));
        let ino_other_child = table.get_or_alloc(PathBuf::from("other/item.txt"));
        let ex_overwritten = table.rename(Path::new("dst"), Path::new("other"), true);
        assert!(ex_overwritten.is_empty());
        assert_eq!(table.get_ino(Path::new("other")), Some(ino_dir));
        assert_eq!(table.get_ino(Path::new("other/sub.rs")), Some(ino_sub));
        assert_eq!(table.get_ino(Path::new("dst")), Some(ino_other));
        assert_eq!(
            table.get_ino(Path::new("dst/item.txt")),
            Some(ino_other_child)
        );

        // 5. `remove_ino_if_unpinned` respects active pins and evicts when unpinned.
        table.pin(ino_other);
        table.remove_ino_if_unpinned(ino_other);
        assert_eq!(table.get_ino(Path::new("dst")), Some(ino_other));
        table.unpin(ino_other);
        table.remove_ino_if_unpinned(ino_other);
        assert_eq!(table.get_ino(Path::new("dst")), None);
        assert_eq!(table.get_rel(ino_other), None);
    }

    #[test]
    fn engine_state_coalesces_flushes_and_trips_circuit_breaker_on_error() {
        let dir = TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let (journal, _) = Journal::open(&state_dir).unwrap();

        let (engine, flusher) = EngineState::spawn(journal, Duration::from_millis(60)).unwrap();
        assert!(!engine.has_error());
        assert_eq!(engine.last_error(), None);

        // Fold Create + first Write (absorbing create unit) + second Write in same session.
        let d_create = sample_draft("src/lib.rs", "agent:agy", "s1", OpKind::Create, b"", 2);
        let d_write1 = sample_draft("src/lib.rs", "agent:agy", "s1", OpKind::Write, b"v1", 2);
        let mut d_write2 =
            sample_draft("src/lib.rs", "agent:agy", "s1", OpKind::Write, b"hello", 2);
        d_write2.meta.coalesced_count = 2;

        engine.submit_write(d_create).unwrap();
        engine
            .submit_write_with_create_flag(d_write1, true)
            .unwrap();
        engine.submit_write(d_write2).unwrap();

        // `lookup_tree_hash` flushes buffered writes on demand when matching expected size.
        let expected_hash = ContentHash::of(b"hello");
        assert_eq!(
            engine.lookup_tree_hash(
                &BranchId::new("main"),
                &RelPath::new("src/lib.rs").unwrap(),
                5
            ),
            Some(expected_hash)
        );

        // External access by another session flushes pending write immediately.
        let d_other = sample_draft("src/other.rs", "agent:agy", "s1", OpKind::Write, b"abc", 3);
        engine.submit_write(d_other).unwrap();
        engine
            .on_external_access(
                &BranchId::new("main"),
                &RelPath::new("src/other.rs").unwrap(),
                &ActorId::new("user:local"),
                &SessionId::new("local"),
            )
            .unwrap();

        // Bypass event buffered and flushed by background thread upon deadline expiry.
        engine
            .record_bypass_event(
                BranchId::new("main"),
                RelPath::new("target").unwrap(),
                AttributedIdentity {
                    actor_id: ActorId::new("agent:codex"),
                    session_id: SessionId::new("c1"),
                    tool: sample_tool(99),
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::CgroupScope,
                },
                1_700_000_001_000_000_000,
                "**/target/**",
            )
            .unwrap();
        // The flusher commits it shortly after the 60 ms deadline; a busy disk can take longer.
        let db = MetaDb::open(state_dir.join("meta.db")).unwrap();
        let give_up = Instant::now() + Duration::from_secs(20);
        let events = loop {
            let events = db.query_history(&HistoryFilter::default()).unwrap();
            if events.len() >= 3 || Instant::now() > give_up {
                break events;
            }
            thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(events.len(), 3);
        // History is returned newest-first (`seq DESC`).
        assert_eq!(events[0].op, OpKind::BypassWrite);
        assert_eq!(events[1].rel_path.as_str(), "src/other.rs");
        assert_eq!(events[2].rel_path.as_str(), "src/lib.rs");
        assert_eq!(events[2].op, OpKind::Create);
        assert_eq!(events[2].meta.coalesced_count, 3);

        // Trip error circuit-breaker via an oversized WAL frame (> 16 MiB).
        let mut oversized =
            sample_draft("src/huge.rs", "user:local", "local", OpKind::Write, b"x", 9)
                .into_workspace_event();
        oversized.meta.audit_reason = Some("x".repeat(MAX_PAYLOAD_LEN + 64));
        assert!(engine.commit_events(vec![oversized]).is_err());
        assert!(engine.has_error());
        assert!(engine.last_error().is_some());

        // Subsequent operations fail fast while halted.
        let blocked = sample_draft(
            "src/after.rs",
            "user:local",
            "local",
            OpKind::Write,
            b"y",
            10,
        );
        assert!(engine.submit_write(blocked).is_err());
        assert!(
            engine
                .flush_path_or_prefix(&BranchId::new("main"), &RelPath::root())
                .is_err()
        );

        engine.shutdown(Some(flusher));
    }

    #[test]
    fn pid_lru_cache_enforces_ttl_lru_eviction_and_starttime_anti_reuse() {
        let mut cache = PidLruCache::new(3, Duration::from_secs(5));
        assert_eq!(cache.capacity(), 3);
        assert_eq!(cache.ttl(), Duration::from_secs(5));
        assert!(cache.is_empty());

        let t0 = Instant::now();
        for pid in 1..=3 {
            cache.put(
                pid,
                CachedPidEntry {
                    starttime: u64::from(pid) * 100,
                    tool: sample_tool(pid),
                    actor_session: Some((ActorId::new("agent:test"), SessionId::new("s1"))),
                    cached_at: t0,
                },
            );
        }
        assert_eq!(cache.len(), 3);

        // Touch PID 1 so PID 2 becomes the LRU tail, then insert PID 4.
        assert!(cache.get_if_starttime(1, 100, t0).is_some());
        cache.put(
            4,
            CachedPidEntry {
                starttime: 400,
                tool: sample_tool(4),
                actor_session: None,
                cached_at: t0,
            },
        );
        assert_eq!(cache.len(), 3);
        assert!(cache.get(2, t0).is_none());
        assert!(cache.get(1, t0).is_some());
        assert!(cache.get(3, t0).is_some());
        assert!(cache.get(4, t0).is_some());

        // PID reuse (`starttime` mismatch) evicts stale cached identity immediately.
        assert!(cache.get_if_starttime(3, 999, t0).is_none());
        assert!(cache.get(3, t0).is_none());
        assert_eq!(cache.len(), 2);

        // TTL expiration (> 5s) invalidates entries automatically.
        let expired_now = t0 + Duration::from_millis(5001);
        assert!(cache.get(1, expired_now).is_none());
        assert!(cache.get(4, expired_now).is_none());
        assert!(cache.is_empty());
    }

    #[test]
    fn session_record_and_daemon_protocol_serde_roundtrip_and_validation() {
        assert!(is_valid_session_token("0123456789abcdef"));
        assert!(is_valid_session_token(&"f".repeat(64)));
        for invalid in [
            "",
            "0123456789abcde",
            &"a".repeat(65),
            "0123456789ABCDEF",
            "../0123456789abcdef",
        ] {
            assert!(!is_valid_session_token(invalid));
        }

        let rec = ControlledSessionRecord {
            token: "0123456789abcdef0123456789abcdef".to_string(),
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s1"),
            root_pid: 4242,
            root_starttime: 987_654,
            cgroup_scope: Some("epochfs-run-0123456789abcdef0123456789abcdef.scope".to_string()),
            created_ns: 1_700_000_000_000_000_000,
            ended_ns: None,
        };
        rec.validate().unwrap();
        let rec_json = serde_json::to_string(&rec).unwrap();
        let rec_back: ControlledSessionRecord = serde_json::from_str(&rec_json).unwrap();
        rec_back.validate().unwrap();
        assert_eq!(rec_back, rec);

        // Reject invalid token, empty actor, or control characters on `validate()`.
        let mut bad_tok = rec.clone();
        bad_tok.token = "SHORT".to_string();
        assert!(bad_tok.validate().is_err());

        let mut bad_actor = rec.clone();
        bad_actor.actor_id = ActorId::new("");
        assert!(bad_actor.validate().is_err());

        let mut bad_ctrl = rec;
        bad_ctrl.session_id = SessionId::new("bad\0session");
        assert!(bad_ctrl.validate().is_err());

        let reg = ViewRegistration {
            view_id: "agy-s1".to_string(),
            mount_point: PathBuf::from("/tmp/ws_agy_a"),
            kind: ViewKind::IsolatedSession,
            default_actor: ActorId::new("agent:antigravity"),
            default_session: SessionId::new("agy-s1"),
        };
        assert_eq!(
            serde_json::from_str::<ViewRegistration>(&serde_json::to_string(&reg).unwrap())
                .unwrap(),
            reg
        );

        let view = ActiveViewInfo {
            view_id: "agy-s1".to_string(),
            mountpoint: PathBuf::from("/tmp/ws_agy_a"),
            is_primary: false,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s1"),
            trust_level: TrustLevel::L3,
        };
        let in_flight = WireInFlightHandle {
            pid: 4242,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s1"),
            rel_path: RelPath::new("src/main.rs").unwrap(),
            dirty: true,
        };
        let checkpoint = WireCheckpointInfo {
            cp_id: 7,
            name: "pre-refactor".to_string(),
            branch_id: BranchId::new("main"),
            seq: 42,
            tree_root: ContentHash::of(b"tree-root"),
            in_flight_handles: vec![in_flight.clone()],
            note: Some("baseline checkpoint".to_string()),
            created_ns: 1_700_000_000_000_000_000,
        };
        let report = WireRestoreReport {
            branch_id: BranchId::new("main"),
            target_rev: "pre-refactor".to_string(),
            target_seq: 42,
            audit_seq: 55,
            restored_files: 3,
            deleted_files: 1,
            skipped_git: true,
            skipped_bypass: true,
            detached_handles: 1,
        };
        let requests = [
            DaemonRequest::Ping,
            DaemonRequest::ListViews,
            DaemonRequest::LockMetrics,
            DaemonRequest::CreateView {
                view_id: Some("agy-s1".to_string()),
                mountpoint: PathBuf::from("/tmp/ws_agy_a"),
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("agy-s1"),
            },
            DaemonRequest::RemoveView {
                target: "agy-s1".to_string(),
            },
            DaemonRequest::Flush,
            DaemonRequest::FlushReadSets,
            DaemonRequest::CheckpointCreate {
                name: "pre-refactor".to_string(),
                note: Some("baseline checkpoint".to_string()),
                actor_id: Some(ActorId::new("agent:antigravity")),
                session_id: Some(SessionId::new("agy-s1")),
            },
            DaemonRequest::CheckpointCreate {
                name: "minimal".to_string(),
                note: None,
                actor_id: None,
                session_id: None,
            },
            DaemonRequest::Restore {
                rev: "pre-refactor".to_string(),
                paths: vec![RelPath::new("src/main.rs").unwrap()],
                force: true,
                is_rollback: false,
                actor_id: Some(ActorId::new("user:local")),
                session_id: None,
            },
            DaemonRequest::Restore {
                rev: "@5".to_string(),
                paths: Vec::new(),
                force: false,
                is_rollback: true,
                actor_id: None,
                session_id: None,
            },
            DaemonRequest::ResolveConflict {
                conflict: "cfl-7".to_string(),
                strategy: ConflictKeepStrategy::Prev,
                force: true,
                actor_id: Some(ActorId::new("user:local")),
                session_id: Some(SessionId::new("human-main")),
            },
        ];
        for req in requests {
            let encoded = serde_json::to_string(&req).unwrap();
            assert_eq!(
                serde_json::from_str::<DaemonRequest>(&encoded).unwrap(),
                req
            );
        }

        let conflict_report = ConflictResolveReport {
            conflict_id: "cfl-7".to_string(),
            branch_id: BranchId::new("main"),
            event_seq: 7,
            rel_path: RelPath::new("src/main.rs").unwrap(),
            strategy: ConflictKeepStrategy::Prev,
            audit_seq: 56,
            kept_hash: Some(ContentHash::of(b"prev")),
            removed_sidecar: Some(RelPath::new("src/main.rs.epochfs-conflict.s1.123").unwrap()),
            deleted_target: false,
            detached_handles: 0,
        };
        let responses = [
            DaemonResponse::Pong {
                pid: 100,
                ws_id: "demo".to_string(),
                lower_dir: PathBuf::from("/home/user/repo"),
                branch: "main".to_string(),
            },
            DaemonResponse::Views {
                views: vec![view.clone()],
            },
            DaemonResponse::LockMetrics {
                metrics: JournalLockStats::from_raw(10, 2, 50_000, 25_000),
            },
            DaemonResponse::ViewCreated { view },
            DaemonResponse::ViewRemoved {
                view_id: "agy-s1".to_string(),
                mountpoint: PathBuf::from("/tmp/ws_agy_a"),
            },
            DaemonResponse::Flushed,
            DaemonResponse::CheckpointCreated { checkpoint },
            DaemonResponse::Restored { report },
            DaemonResponse::ConflictResolved {
                report: conflict_report,
            },
            DaemonResponse::Error {
                message: "already exists".to_string(),
            },
        ];
        for resp in responses {
            let encoded = serde_json::to_string(&resp).unwrap();
            assert_eq!(
                serde_json::from_str::<DaemonResponse>(&encoded).unwrap(),
                resp
            );
        }
    }

    #[test]
    fn mountinfo_unescape_and_epochfs_parser_handle_octal_and_utf8() {
        assert_eq!(
            unescape_mountinfo_path(r"/home/user/my\040ws\011tab\012nl\134slash"),
            "/home/user/my ws\ttab\nnl\\slash"
        );
        // Raw multi-byte UTF-8 mixed with octal space, plus octal-encoded UTF-8 ("中文" = \344\270\255\346\226\207).
        assert_eq!(
            unescape_mountinfo_path(r"/tmp/工作区\040\344\270\255\346\226\207"),
            "/tmp/工作区 中文"
        );
        // Incomplete or out-of-range escapes remain literal.
        assert_eq!(
            unescape_mountinfo_path(r"/tmp/trailing\04"),
            r"/tmp/trailing\04"
        );
        assert_eq!(
            unescape_mountinfo_path(r"/tmp/out\400range"),
            r"/tmp/out\400range"
        );

        let mountinfo = "\
28 1 8:16 / / rw,relatime - ext4 /dev/sdb rw\n\
91 28 0:55 / /home/titi/ws rw,nosuid,nodev,relatime shared:1 - fuse.epochfs epochfs:demo rw,user_id=1000\n\
92 28 0:56 / /home/titi/ws\\040中文\\134a rw,nosuid,nodev,relatime - fuse.epochfs epochfs:demo rw,user_id=1000\n\
93 28 0:57 / /tmp/other_ws rw,nosuid,nodev - fuse.epochfs epochfs:alpha rw\n\
94 28 0:58 / /tmp/empty_src rw - fuse.epochfs epochfs: rw\n\
95 28 0:59 / /tmp/ssh rw - fuse.sshfs host:/dir rw\n";

        let all = parse_epochfs_mountinfo(mountinfo, None);
        assert_eq!(
            all,
            vec![
                ("demo".to_string(), "/home/titi/ws".to_string()),
                ("demo".to_string(), "/home/titi/ws 中文\\a".to_string()),
                ("alpha".to_string(), "/tmp/other_ws".to_string()),
            ]
        );

        let demo_only = parse_epochfs_mountinfo(mountinfo, Some("demo"));
        assert_eq!(
            demo_only,
            vec![
                ("demo".to_string(), "/home/titi/ws".to_string()),
                ("demo".to_string(), "/home/titi/ws 中文\\a".to_string()),
            ]
        );
        assert!(parse_epochfs_mountinfo(mountinfo, Some("missing")).is_empty());
    }

    #[test]
    fn shared_inode_table_is_live_and_get_live_rel_across_multiview_unlink_rename_and_exchange() {
        let table = SharedInodeTable::new();
        assert!(table.is_live(ROOT_INODE_ID));
        assert_eq!(table.get_live_rel(ROOT_INODE_ID), Some(PathBuf::new()));
        assert!(!table.is_live(9999));
        assert_eq!(table.get_live_rel(9999), None);

        // View A and View B both pin `shared.rs`.
        let ino_a = table.get_or_alloc(PathBuf::from("shared.rs"));
        table.pin(ino_a);
        table.pin(ino_a);
        assert!(table.is_live(ino_a));
        assert_eq!(table.get_live_rel(ino_a), Some(PathBuf::from("shared.rs")));

        // Normal rename keeps `ino_a` live at its updated path.
        assert!(
            table
                .rename(Path::new("shared.rs"), Path::new("renamed.rs"), false)
                .is_empty()
        );
        assert!(table.is_live(ino_a));
        assert_eq!(table.get_live_rel(ino_a), Some(PathBuf::from("renamed.rs")));

        // `RENAME_EXCHANGE` keeps both inodes live at their swapped paths.
        let ino_b = table.get_or_alloc(PathBuf::from("other.rs"));
        table.pin(ino_b);
        assert!(
            table
                .rename(Path::new("renamed.rs"), Path::new("other.rs"), true)
                .is_empty()
        );
        assert!(table.is_live(ino_a));
        assert_eq!(table.get_live_rel(ino_a), Some(PathBuf::from("other.rs")));
        assert!(table.is_live(ino_b));
        assert_eq!(table.get_live_rel(ino_b), Some(PathBuf::from("renamed.rs")));

        // View A unlinks `other.rs` while View B still holds pins:
        // `get_rel` retains diagnostic path, while `is_live` / `get_live_rel` become false/None immediately!
        assert_eq!(table.remove_path(Path::new("other.rs")), Some(ino_a));
        assert!(!table.is_live(ino_a));
        assert_eq!(table.get_live_rel(ino_a), None);
        assert_eq!(table.get_rel(ino_a), Some(PathBuf::from("other.rs")));

        // Recreating `other.rs` allocates a new inode; `ino_a` STILL stays non-live!
        let ino_c = table.get_or_alloc(PathBuf::from("other.rs"));
        assert_ne!(ino_c, ino_a);
        assert!(table.is_live(ino_c));
        assert_eq!(table.get_live_rel(ino_c), Some(PathBuf::from("other.rs")));
        assert!(!table.is_live(ino_a));
        assert_eq!(table.get_live_rel(ino_a), None);

        // Rename overwrite (`renamed.rs` -> `other.rs`) orphans `ino_c` even while pinned!
        table.pin(ino_c);
        let overwritten = table.rename(Path::new("renamed.rs"), Path::new("other.rs"), false);
        assert_eq!(overwritten, vec![ino_c]);
        assert!(!table.is_live(ino_c));
        assert_eq!(table.get_live_rel(ino_c), None);
        assert_eq!(table.get_rel(ino_c), Some(PathBuf::from("other.rs")));
        assert!(table.is_live(ino_b));
        assert_eq!(table.get_live_rel(ino_b), Some(PathBuf::from("other.rs")));

        table.unpin(ino_a);
        table.unpin(ino_a);
        table.unpin(ino_b);
        table.unpin(ino_c);
        assert_eq!(table.get_rel(ino_a), None);
        assert_eq!(table.get_rel(ino_c), None);
    }

    #[test]
    fn validate_ws_id_enforces_charset_bounds_and_rejects_mount_option_breakers() {
        for valid in [
            "a",
            "demo",
            "ws-1.0_rc2",
            "0123456789abcdef",
            &"x".repeat(128),
        ] {
            assert!(validate_ws_id(valid).is_ok(), "expected valid: {valid:?}");
        }

        for invalid in [
            "",
            ".",
            "..",
            &"x".repeat(129),
            "ws,suid",
            "ws with space",
            "ws\ttab",
            "ws\nnewline",
            r"ws\backslash",
            "ws/slash",
            "../escape",
            "epochfs:nested",
            "ws\0nul",
            "工作区",
        ] {
            assert!(
                validate_ws_id(invalid).is_err(),
                "expected invalid: {invalid:?}"
            );
        }
    }

    #[test]
    fn engine_state_and_coalescer_has_pending_write_distinguish_write_vs_bypass() {
        let dir = TempDir::new().unwrap();
        let (journal, _) = Journal::open(dir.path().join("state")).unwrap();
        let engine = EngineState::new(journal, Duration::from_secs(5));
        let main = BranchId::new("main");
        let rel = RelPath::new("src/main.rs").unwrap();
        let bypass_rel = RelPath::new("target").unwrap();

        assert!(!engine.has_pending_write(&main, &rel));
        engine
            .record_bypass_event(
                main.clone(),
                bypass_rel.clone(),
                AttributedIdentity {
                    actor_id: ActorId::new("user:local"),
                    session_id: SessionId::new("local"),
                    tool: sample_tool(10),
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::UntrackedUid,
                },
                1_700_000_000_000_000_000,
                "**/target/**",
            )
            .unwrap();
        assert!(!engine.has_pending_write(&main, &bypass_rel));

        engine
            .submit_write(sample_draft(
                "src/main.rs",
                "agent:agy",
                "s1",
                OpKind::Write,
                b"fn main() {}",
                2,
            ))
            .unwrap();
        assert!(engine.has_pending_write(&main, &rel));
        assert!(!engine.has_pending_write(&BranchId::new("other"), &rel));

        engine.flush_all().unwrap();
        assert!(!engine.has_pending_write(&main, &rel));
    }

    #[test]
    fn pid_lru_cache_preserves_resolved_trust_and_clears() {
        let mut cache = PidLruCache::new(4, Duration::from_secs(5));
        let now = Instant::now();
        cache.put_with_trust(
            77,
            CachedPidEntry {
                starttime: 555,
                tool: sample_tool(77),
                actor_session: Some((ActorId::new("agent:codex"), SessionId::new("c1"))),
                cached_at: now,
            },
            Some((TrustLevel::L3, EvidenceSource::CgroupScope)),
        );

        let hit = cache.get_if_starttime_with_trust(77, 555, now).unwrap();
        assert_eq!(
            hit.resolved_trust,
            Some((TrustLevel::L3, EvidenceSource::CgroupScope))
        );
        assert_eq!(cache.get_if_starttime_with_trust(77, 556, now), None);
        assert!(cache.is_empty());

        cache.put(
            88,
            CachedPidEntry {
                starttime: 111,
                tool: sample_tool(88),
                actor_session: None,
                cached_at: now,
            },
        );
        assert_eq!(cache.len(), 1);
        cache.clear();
        assert!(cache.is_empty());
    }

    #[test]
    fn engine_state_with_journal_mut_flushes_and_preserves_health_on_user_errors() {
        let dir = TempDir::new().unwrap();
        let (journal, _) = Journal::open(dir.path().join("state")).unwrap();
        let engine = EngineState::new(journal, Duration::from_secs(10));
        let main = BranchId::new("main");
        let rel = RelPath::new("src/app.rs").unwrap();

        engine
            .submit_write(sample_draft(
                "src/app.rs",
                "agent:agy",
                "s1",
                OpKind::Write,
                b"v1",
                2,
            ))
            .unwrap();
        assert!(engine.has_pending_write(&main, &rel));

        // `flush_coalescer = false` leaves pending coalescer draft buffered.
        let max_before = engine
            .with_journal_mut(false, |j| j.db().max_seq())
            .unwrap();
        assert_eq!(max_before, None);
        assert!(engine.has_pending_write(&main, &rel));

        // User validation/lookup errors must NOT poison the engine.
        for err in [
            EpochError::NotFound("cp-missing".into()),
            EpochError::Conflict("dirty handle".into()),
            EpochError::InvalidArgument("bad rev".into()),
        ] {
            let res: Result<()> = engine.with_journal_mut(false, |_| Err(err));
            assert!(res.is_err());
            assert!(!engine.has_error());
            assert_eq!(engine.last_error(), None);
        }

        // `flush_coalescer = true` drains & commits coalescer before running `f`.
        let max_after = engine.with_journal_mut(true, |j| j.db().max_seq()).unwrap();
        assert_eq!(max_after, Some(1));
        assert!(!engine.has_pending_write(&main, &rel));

        // Storage errors trip the circuit breaker and block subsequent calls.
        let storage_err: Result<()> =
            engine.with_journal_mut(false, |_| Err(EpochError::Storage("wal io failed".into())));
        assert!(storage_err.is_err());
        assert!(engine.has_error());
        assert!(engine.last_error().is_some());
        assert!(
            engine
                .with_journal_mut(false, |j| j.db().max_seq())
                .is_err()
        );
    }

    fn write_event(rel: &str, session: &str, content: &[u8], ino: u64) -> WorkspaceEvent {
        sample_draft(rel, "agent:agy", session, OpKind::Write, content, ino).into_workspace_event()
    }

    fn committed_events(engine: &EngineState) -> Vec<WorkspaceEvent> {
        engine
            .with_journal_mut(false, |j| j.db().events_after(0, 10_000))
            .unwrap()
    }

    #[test]
    fn engine_group_commit_folds_queued_tickets_into_one_journal_batch_without_holding_inner() {
        let dir = TempDir::new().unwrap();
        let (journal, _) = Journal::open(dir.path().join("state")).unwrap();
        let engine = EngineState::new(journal, Duration::ZERO);

        // Stall the first leader inside the journal critical section.
        let stalled = engine.journal.lock().unwrap();
        let handles: Vec<_> = (0..8u64)
            .map(|i| {
                let e = Arc::clone(&engine);
                thread::spawn(move || {
                    e.commit_events(vec![write_event(
                        &format!("f{i}.txt"),
                        &format!("s{i}"),
                        format!("v{i}").as_bytes(),
                        10 + i,
                    )])
                })
            })
            .collect();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            {
                let g = engine.inner.lock().unwrap();
                if g.gc.leader_active && g.gc.next_commit + g.gc.ready.len() as u64 == 8 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "followers never queued");
            thread::sleep(Duration::from_millis(1));
        }
        // The parked leader waits on the journal while `inner` stays free for followers.
        assert!(engine.inner.try_lock().is_ok());
        drop(stalled);
        for h in handles {
            h.join().unwrap().unwrap();
        }

        let batches = engine.wal_batches.load(Ordering::Relaxed);
        assert!(
            (1..=2).contains(&batches),
            "expected 8 concurrent tickets to fold into <= 2 WAL batches, got {batches}"
        );
        let events = committed_events(&engine);
        assert_eq!(
            events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            (1..=8).collect::<Vec<_>>()
        );
        let txs: std::collections::BTreeSet<_> = events.iter().map(|e| e.tx_id).collect();
        assert_eq!(txs.len(), 8);
        assert_eq!(engine.current_branch_seq(&BranchId::new("main")), 8);
        assert!(engine.is_journal_unlocked());
    }

    #[test]
    fn flush_prefix_and_commit_solidifies_and_commits_write_plus_unlink_in_one_batch() {
        let dir = TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
        let engine = EngineState::new_with_cas(journal, cas.clone(), Duration::from_secs(60));
        let main = BranchId::new("main");
        let rel = RelPath::new("dir/a.txt").unwrap();

        let content = vec![7u8; 100_000];
        let pending = dir.path().join("a.pending");
        std::fs::write(&pending, &content).unwrap();
        let hash = ContentHash::of(&content);
        let blob = DeferredCasBlob::from_existing(pending.clone(), hash, content.len() as u64);
        let mut draft = sample_draft("dir/a.txt", "agent:agy", "s1", OpKind::Write, &content, 5);
        draft.after_state.content_hash = Some(hash);
        engine
            .submit_write_deferred(draft, Some(blob), false)
            .unwrap();
        assert!(engine.has_pending_write(&main, &rel));

        let mut unlink = sample_draft("dir/a.txt", "agent:agy", "s1", OpKind::Unlink, b"", 5)
            .into_workspace_event();
        unlink.after_state = FileState::default();
        engine
            .flush_prefix_and_commit(&main, &RelPath::new("dir").unwrap(), vec![unlink])
            .unwrap();

        assert_eq!(engine.wal_batches.load(Ordering::Relaxed), 1);
        assert!(!engine.has_pending_write(&main, &rel));
        assert!(cas.contains(&hash));
        assert!(!pending.exists());
        let events = committed_events(&engine);
        assert_eq!(
            events
                .iter()
                .map(|e| (e.seq, e.tx_id, e.op))
                .collect::<Vec<_>>(),
            vec![(1, 1, OpKind::Write), (2, 2, OpKind::Unlink)]
        );
        let tree = engine
            .with_journal_mut(false, |j| j.db().list_tree_entries(&main))
            .unwrap();
        assert!(tree.is_empty());
    }

    #[test]
    fn engine_solidify_failure_outside_lock_trips_breaker_and_later_tickets_fail_fast() {
        let dir = TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, crate::cas::CasConfig::default()).unwrap();
        let engine = EngineState::new_with_cas(journal, cas, Duration::ZERO);

        engine
            .commit_events(vec![write_event("ok.txt", "s1", b"ok", 3)])
            .unwrap();
        let missing = DeferredCasBlob::from_existing(
            dir.path().join("gone.pending"),
            ContentHash::of(b"never-written-anywhere"),
            22,
        );
        let draft = sample_draft("bad.txt", "agent:agy", "s1", OpKind::Write, b"x", 4);
        assert!(
            engine
                .submit_write_deferred(draft, Some(missing), false)
                .is_err()
        );
        assert!(engine.has_error());
        assert!(
            engine
                .commit_events(vec![write_event("after.txt", "s1", b"a", 5)])
                .is_err()
        );
        assert_eq!(committed_events_raw(&engine).len(), 1);
    }

    #[test]
    fn full_disk_keeps_its_errno_through_a_failed_group_commit() {
        use crate::intercept::backing::commit_errno;
        use crate::intercept::errno;
        use std::io::{Error, ErrorKind};

        let through_pipeline =
            |err: EpochError| commit_errno(&EpochError::from(CommitFailure::from(err)));
        for (kind, expected) in [
            (ErrorKind::StorageFull, errno::ENOSPC),
            (ErrorKind::QuotaExceeded, errno::EDQUOT),
            (ErrorKind::Other, errno::EIO),
        ] {
            assert_eq!(through_pipeline(Error::from(kind).into()), expected);
        }
        let storage = EpochError::Storage("bad frame".into());
        assert_eq!(through_pipeline(storage), errno::EIO);
    }

    fn committed_events_raw(engine: &EngineState) -> Vec<WorkspaceEvent> {
        engine
            .journal
            .lock()
            .unwrap()
            .db()
            .events_after(0, 100)
            .unwrap()
    }

    /// Concurrent 8-thread group-commit smoke test (default 96 commits, ~25 ms).
    /// Set `EPOCHFS_RUN_MICROBENCH=1` (and optional `EPOCHFS_GC_BENCH_DIR=/path`) for the full
    /// 1,600-commit throughput benchmark:
    /// `EPOCHFS_RUN_MICROBENCH=1 cargo test -p epochfs-core --release --lib group_commit_8_thread_bench -- --nocapture`.
    #[test]
    fn group_commit_8_thread_bench() {
        let full_bench = std::env::var("EPOCHFS_RUN_MICROBENCH").as_deref() == Ok("1");
        let base =
            std::env::var_os("EPOCHFS_GC_BENCH_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
        let dir = tempfile::tempdir_in(base).unwrap();
        let (journal, _) = Journal::open(dir.path().join("state")).unwrap();
        let engine = EngineState::new(journal, Duration::ZERO);
        let threads = 8u64;
        let per_thread = if full_bench { 200u64 } else { 12u64 };
        let start = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let e = Arc::clone(&engine);
                thread::spawn(move || {
                    for i in 0..per_thread {
                        let rel = format!("v{t}/f{i}.txt");
                        e.commit_events(vec![write_event(
                            &rel,
                            &format!("s{t}"),
                            rel.as_bytes(),
                            100 + i,
                        )])
                        .unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let elapsed = start.elapsed();
        let total = threads * per_thread;
        let batches = engine.wal_batches.load(Ordering::Relaxed);
        if full_bench {
            println!(
                "[group-commit-bench] {total} commits / {threads} threads in {elapsed:?}: {:.0} ops/s, {batches} WAL fsync batches ({:.2} tx/batch)",
                total as f64 / elapsed.as_secs_f64(),
                total as f64 / batches.max(1) as f64
            );
        }
        assert!(batches >= 1 && batches <= total);
        let count = engine
            .with_journal_mut(false, |j| j.db().event_count())
            .unwrap();
        assert_eq!(count, total);
        assert_eq!(engine.current_branch_seq(&BranchId::new("main")), total);
    }

    #[test]
    fn unrelated_path_queries_do_not_stall_on_in_flight_wal_sync_while_same_path_waits() {
        let dir = TempDir::new().unwrap();
        let (journal, _) = Journal::open(dir.path().join("state")).unwrap();
        let engine = EngineState::new(journal, Duration::from_secs(60));
        let main = BranchId::new("main");
        let p1 = RelPath::new("v1/a.txt").unwrap();
        let p2 = RelPath::new("v2/b.txt").unwrap();

        // Buffer a write on v1/a.txt, then stall journal while v1/a.txt flushes through the pipeline.
        engine
            .submit_write(sample_draft(
                "v1/a.txt",
                "agent:agy",
                "s1",
                OpKind::Write,
                b"v1",
                11,
            ))
            .unwrap();
        let stalled = engine.journal.lock().unwrap();
        let e1 = Arc::clone(&engine);
        let p1_clone = p1.clone();
        let main_clone = main.clone();
        let flusher = thread::spawn(move || e1.solidify_deferred_for_path(&main_clone, &p1_clone));

        // Wait until the leader is active and parked on `engine.journal`.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !engine.inner.lock().unwrap().gc.leader_active {
            assert!(Instant::now() < deadline, "leader never started");
            thread::sleep(Duration::from_millis(1));
        }

        // Unrelated-path queries and circuit-breaker checks MUST return immediately without waiting
        // for v1/a.txt's WAL fsync (critical for E6 views concurrency).
        assert!(!engine.has_error());
        assert_eq!(engine.last_error(), None);
        assert!(!engine.has_pending_write(&main, &p2));
        assert_eq!(engine.peek_pending_write_state(&main, &p2), None);
        engine
            .on_external_access(
                &main,
                &p2,
                &ActorId::new("user:local"),
                &SessionId::new("s2"),
            )
            .unwrap();
        engine.flush_path_or_prefix(&main, &p2).unwrap();

        // Same-path query MUST still see v1/a.txt as pending while it is in flight in the pipeline.
        assert!(engine.has_pending_write(&main, &p1));

        // Another thread calling on_external_access on v1/a.txt MUST wait for v1/a.txt to commit.
        let e2 = Arc::clone(&engine);
        let waiter_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waiter_done_c = Arc::clone(&waiter_done);
        let p1_c = p1.clone();
        let main_c = main.clone();
        let waiter = thread::spawn(move || {
            e2.on_external_access(
                &main_c,
                &p1_c,
                &ActorId::new("user:local"),
                &SessionId::new("s2"),
            )
            .unwrap();
            waiter_done_c.store(true, Ordering::Release);
        });
        thread::sleep(Duration::from_millis(20));
        assert!(
            !waiter_done.load(Ordering::Acquire),
            "same-path external access must wait for in-flight commit"
        );

        drop(stalled);
        assert!(flusher.join().unwrap().unwrap());
        waiter.join().unwrap();
        assert!(!engine.has_pending_write(&main, &p1));
        assert_eq!(engine.current_branch_seq(&main), 1);
    }

    #[test]
    fn shared_inode_table_remove_path_or_subtree_reclaims_unpinned_and_keeps_pinned() {
        let table = SharedInodeTable::new();
        assert!(table.remove_path_or_subtree(Path::new("")).is_empty());

        let ino_dir = table.get_or_alloc(PathBuf::from("dir"));
        let ino_a = table.get_or_alloc(PathBuf::from("dir/a.txt"));
        let ino_b = table.get_or_alloc(PathBuf::from("dir/sub/b.txt"));
        let ino_sibling = table.get_or_alloc(PathBuf::from("dir2/keep.txt"));
        table.pin(ino_a);

        let mut expected = vec![ino_dir, ino_a, ino_b];
        expected.sort_unstable();
        let removed = table.remove_path_or_subtree(Path::new("dir"));
        assert_eq!(removed, expected);

        assert_eq!(table.get_ino(Path::new("dir")), None);
        assert_eq!(table.get_ino(Path::new("dir/a.txt")), None);
        assert_eq!(table.get_ino(Path::new("dir/sub/b.txt")), None);
        assert_eq!(table.get_rel(ino_dir), None);
        assert_eq!(table.get_rel(ino_b), None);
        assert_eq!(table.get_rel(ino_a), Some(PathBuf::from("dir/a.txt")));
        assert!(!table.is_live(ino_a));

        table.unpin(ino_a);
        assert_eq!(table.get_rel(ino_a), None);

        // Sibling prefix `dir2` must stay completely intact.
        assert_eq!(table.get_ino(Path::new("dir2/keep.txt")), Some(ino_sibling));
        assert!(table.is_live(ino_sibling));
    }

    /// Runs `op` on another thread while group commit goes through the interleaving behind N5:
    /// `op` starts waiting for ticket 0, and ticket 1 (carrying `late`) is already issued by the
    /// time ticket 0 completes. Ticket 1 is only committed afterwards. Returns what `op` returned.
    fn run_across_late_ticket<T: Send + 'static>(
        engine: &Arc<EngineState>,
        late: WorkspaceEvent,
        op: impl FnOnce(&EngineState) -> T + Send + 'static,
    ) -> T {
        engine.lock_inner_raw().gc.next_ticket = 1;
        let waiter = {
            let engine = Arc::clone(engine);
            thread::spawn(move || op(&engine))
        };
        // The pauses only give `op` time to reach its wait (and, if the wait is wrong, to finish
        // too early). Slow scheduling can hide a defect here but never fail correct code.
        thread::sleep(Duration::from_millis(100));
        {
            let paths = vec![(late.branch_id.clone(), late.rel_path.clone())];
            let mut guard = engine.lock_inner_raw();
            guard.gc.next_ticket = 2;
            guard.gc.track_paths(&paths);
            guard.gc.ticket_paths.insert(1, paths);
            guard.gc.next_commit = 1;
            guard.gc.completed = 1;
            engine.gc_cv.notify_all();
        }
        thread::sleep(Duration::from_millis(100));
        {
            let mut guard = engine.lock_inner_raw();
            guard.gc.ready.insert(1, Ok(vec![vec![late]]));
            let mut guard = engine.lead_group_commit(guard);
            assert!(guard.gc.done.remove(&1).unwrap().is_ok());
        }
        waiter.join().unwrap()
    }

    #[test]
    fn flushing_journal_access_waits_for_tickets_issued_while_it_was_waiting() {
        let dir = TempDir::new().unwrap();
        let (journal, _) = Journal::open(dir.path().join("state")).unwrap();
        let engine = EngineState::new(journal, Duration::from_secs(10));

        let late = write_event("late.txt", "s1", b"late", 7);
        let seen = run_across_late_ticket(&engine, late, |e| {
            e.with_journal_mut(true, |j| j.db().max_seq())
        });
        assert_eq!(
            seen.unwrap(),
            Some(1),
            "journal was handed out before late.txt"
        );
    }

    #[test]
    fn lookup_tree_hash_waits_for_path_ticket_issued_while_it_was_waiting() {
        let dir = TempDir::new().unwrap();
        let (journal, _) = Journal::open(dir.path().join("state")).unwrap();
        let engine = EngineState::new(journal, Duration::from_secs(10));

        let late = write_event("late.txt", "s1", b"late", 7);
        let hash = run_across_late_ticket(&engine, late, |e| {
            e.lookup_tree_hash(
                &BranchId::new("main"),
                &RelPath::new("late.txt").unwrap(),
                4,
            )
        });
        assert_eq!(hash, Some(ContentHash::of(b"late")));
    }
}
