//! Five concurrency scenario policies, refcounted dual-key locks,
//! conflict sidecar materialization, path tombstones, readset deduplication, and conflict resolution.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::cas::CasStore;
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, ConflictKeepStrategy, ConflictMode, ConflictResolutionMeta,
    ConflictResolveReport, ConflictStatusFilter, ContentHash, EpochError, EventMeta,
    EvidenceSource, FileKind, FileState, InodeId, LookupKind, OpKind, ReadSources, RelPath,
    RestoreEventMeta, Result, Seq, SessionId, ToolContext, TreeDeltaEntry, TreeItemSnapshot,
    TrustLevel, WorkspaceEvent,
};
use crate::staging::metadata_mode;
use crate::wal_meta::{Journal, MetaDb, PrepareIntent, RestoreIntent};

const CONFLICT_SIDECAR_MARKER: &str = ".epochfs-conflict.";
const CONFLICT_PROMOTE_SUBPREFIX: &str = ".epochfs-promote.conflict.";
const RESOLVE_PROMOTE_SUBPREFIX: &str = ".epochfs-promote.resolve.";

/// Entries kept to skip repeated lookups; paths that never existed are otherwise unbounded.
const LOOKUP_SEEN_CAPACITY: usize = 65_536;

static PROMOTE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Ordered lock key preventing AB-BA deadlocks across concurrent path/inode mutations.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LockKey {
    Path(RelPath),
    Inode(u64),
}

/// Hierarchical lock mode (`Shared` on strict ancestor directories, `Exclusive` on target paths/inodes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LockMode {
    Shared,
    Exclusive,
}

type ReadsetSeenKey = (SessionId, BranchId, RelPath);

type AcquiredLockSlot = (LockKey, LockMode, Arc<RwLock<()>>);

#[derive(Debug)]
struct LockEntry {
    lock: Arc<RwLock<()>>,
    refs: usize,
}

/// Tombstone recorded when an unlinked tracked file leaves a path vacant until recreated (`CONC-3`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TombstoneRecord {
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub unlinked_ino: u64,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub unlinked_at_ns: i64,
}

/// Coordinates refcounted sorted [`LockKey`] locks, conflict mode policy, path tombstones,
/// and read-set / concurrent-read event deduplication across all views sharing a workspace runtime.
#[derive(Debug)]
pub struct ConcurrencyManager {
    locks: Mutex<HashMap<LockKey, LockEntry>>,
    conflict_mode: AtomicU8,
    tombstones: Mutex<HashMap<(BranchId, RelPath), TombstoneRecord>>,
    /// Latest recorded hash and the sources recorded for it. A source that is not in the set yet still
    /// has to be recorded, or the first reader would hide every later one.
    readset_seen: Mutex<HashMap<ReadsetSeenKey, (ContentHash, ReadSources)>>,
    lookup_seen: Mutex<HashMap<(SessionId, BranchId, RelPath, LookupKind), ReadSources>>,
    readset_gen: AtomicU64,
    concurrent_read_seen: Mutex<HashSet<(SessionId, BranchId, RelPath, ContentHash)>>,
}

impl Default for ConcurrencyManager {
    fn default() -> Self {
        Self::new(ConflictMode::Sidecar)
    }
}

impl ConcurrencyManager {
    /// Creates a new [`ConcurrencyManager`] initialized with `conflict_mode`.
    #[must_use]
    pub fn new(conflict_mode: ConflictMode) -> Self {
        Self {
            locks: Mutex::new(HashMap::new()),
            conflict_mode: AtomicU8::new(encode_conflict_mode(conflict_mode)),
            tombstones: Mutex::new(HashMap::new()),
            readset_seen: Mutex::new(HashMap::new()),
            lookup_seen: Mutex::new(HashMap::new()),
            readset_gen: AtomicU64::new(1),
            concurrent_read_seen: Mutex::new(HashSet::new()),
        }
    }

    /// Returns the active [`ConflictMode`] (`Sidecar` by default or `Reject`).
    #[must_use]
    pub fn conflict_mode(&self) -> ConflictMode {
        decode_conflict_mode(self.conflict_mode.load(Ordering::Acquire))
    }

    /// Updates the active [`ConflictMode`].
    pub fn set_conflict_mode(&self, mode: ConflictMode) {
        self.conflict_mode
            .store(encode_conflict_mode(mode), Ordering::Release);
    }

    /// Acquires sorted, deduplicated [`LockKey`] locks exclusively in canonical order without
    /// holding the lock-table mutex while waiting, and prunes zero-ref keys on drop.
    pub fn acquire<'a>(&'a self, keys: impl IntoIterator<Item = LockKey>) -> MultiLockGuard<'a> {
        self.acquire_with_modes(keys.into_iter().map(|k| (k, LockMode::Exclusive)))
    }

    /// Acquires sorted, deduplicated `(LockKey, LockMode)` locks in canonical [`LockKey`] order
    /// (upgrading duplicate keys to [`LockMode::Exclusive`] when both modes are requested) without
    /// holding the lock-table mutex while waiting.
    pub fn acquire_with_modes<'a>(
        &'a self,
        reqs: impl IntoIterator<Item = (LockKey, LockMode)>,
    ) -> MultiLockGuard<'a> {
        let mut sorted: Vec<(LockKey, LockMode)> = reqs.into_iter().collect();
        // Sort by `LockKey` ascending, and for identical `LockKey` put `Exclusive` before `Shared`
        // so `dedup_by` retains the stronger `Exclusive` mode.
        sorted.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
        sorted.dedup_by(|a, b| a.0 == b.0);

        let entries: Box<[AcquiredLockSlot]> = {
            let mut table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::with_capacity(sorted.len());
            for (key, mode) in sorted {
                let entry = table.entry(key.clone()).or_insert_with(|| LockEntry {
                    lock: Arc::new(RwLock::new(())),
                    refs: 0,
                });
                entry.refs += 1;
                out.push((key, mode, Arc::clone(&entry.lock)));
            }
            out.into_boxed_slice()
        };

        let mut guard = MultiLockGuard {
            manager: self,
            guards: Vec::with_capacity(entries.len()),
            entries,
        };

        for (_, mode, rw) in &guard.entries {
            let held = match mode {
                LockMode::Shared => {
                    let g = rw.read().unwrap_or_else(|e| e.into_inner());
                    // SAFETY: `guard.entries` is a heap-allocated boxed slice that does not move or
                    // drop while `guard.guards` exists, and `MultiLockGuard::drop` clears
                    // `guard.guards` before dropping `guard.entries` or decrementing refcounts.
                    HeldLockGuard::Read(unsafe {
                        std::mem::transmute::<RwLockReadGuard<'_, ()>, RwLockReadGuard<'a, ()>>(g)
                    })
                }
                LockMode::Exclusive => {
                    let g = rw.write().unwrap_or_else(|e| e.into_inner());
                    // SAFETY: Same lifetime invariant as `Read` above.
                    HeldLockGuard::Write(unsafe {
                        std::mem::transmute::<RwLockWriteGuard<'_, ()>, RwLockWriteGuard<'a, ()>>(g)
                    })
                }
            };
            guard.guards.push(held);
        }

        guard
    }

    /// Returns the number of currently tracked keys in the refcounted lock table.
    #[must_use]
    pub fn active_lock_keys_count(&self) -> usize {
        self.locks.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Records an unlink tombstone for `(record.branch_id, record.rel_path)`.
    pub fn record_unlink_tombstone(&self, record: TombstoneRecord) {
        let mut map = self.tombstones.lock().unwrap_or_else(|e| e.into_inner());
        map.insert((record.branch_id.clone(), record.rel_path.clone()), record);
    }

    /// Removes and returns any unlink tombstone for `(branch_id, rel_path)` upon file creation.
    #[must_use]
    pub fn take_tombstone_on_create(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Option<TombstoneRecord> {
        let mut map = self.tombstones.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&(branch_id.clone(), rel_path.clone()))
    }

    /// Clears tombstones matching `paths` (or all tombstones on `branch_id` when `paths` is empty).
    pub fn clear_tombstones_for_paths(&self, branch_id: &BranchId, paths: &[RelPath]) {
        let mut map = self.tombstones.lock().unwrap_or_else(|e| e.into_inner());
        if paths.is_empty() {
            map.retain(|(b, _), _| b != branch_id);
        } else {
            map.retain(|(b, p), _| {
                if b != branch_id {
                    return true;
                }
                !paths.iter().any(|target| {
                    target.is_root()
                        || p == target
                        || p.as_str()
                            .strip_prefix(target.as_str())
                            .is_some_and(|rest| rest.starts_with('/'))
                })
            });
        }
    }

    /// Returns the current monotonic `ReadSet` cache generation counter (always `>= 1`).
    #[must_use]
    pub fn readset_generation(&self) -> u64 {
        self.readset_gen.load(Ordering::Acquire)
    }

    /// Atomically checks whether `content_hash` is the most recently recorded `readsets` hash
    /// for `(session_id, branch_id, rel_path)` and was recorded with `sources`, and returns
    /// `(is_recorded, generation)`. [`ReadSources::UNKNOWN`] checks the hash alone.
    #[must_use]
    pub fn check_readset_recorded(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: ContentHash,
        sources: ReadSources,
    ) -> (bool, u64) {
        let seen = self.readset_seen.lock().unwrap_or_else(|e| e.into_inner());
        let recorded = seen
            .get(&(session_id.clone(), branch_id.clone(), rel_path.clone()))
            .is_some_and(|(hash, known)| *hash == content_hash && known.contains(sources));
        let generation = self.readset_gen.load(Ordering::Relaxed);
        (recorded, generation)
    }

    /// Records `content_hash` as the most recently recorded `readsets` hash for
    /// `(session_id, branch_id, rel_path)`, adding `sources` to those already recorded for it.
    /// Returns the settled generation, which advances only when the hash changed: a new source for
    /// known content does not make other handles check again.
    pub fn mark_readset_recorded(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: ContentHash,
        sources: ReadSources,
    ) -> u64 {
        let mut seen = self.readset_seen.lock().unwrap_or_else(|e| e.into_inner());
        let key = (session_id.clone(), branch_id.clone(), rel_path.clone());
        let same_hash = match seen.entry(key) {
            Entry::Occupied(mut occ) if occ.get().0 == content_hash => {
                let known = &mut occ.get_mut().1;
                *known = known.union(sources);
                true
            }
            Entry::Occupied(mut occ) => {
                occ.insert((content_hash, sources));
                false
            }
            Entry::Vacant(vac) => {
                vac.insert((content_hash, sources));
                false
            }
        };
        if same_hash {
            self.readset_gen.load(Ordering::Relaxed)
        } else {
            self.readset_gen.fetch_add(1, Ordering::Release) + 1
        }
    }

    /// Returns `true` when this lookup, from these `sources`, was not marked before.
    pub fn should_record_lookup(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        kind: LookupKind,
        sources: ReadSources,
    ) -> bool {
        let mut seen = self.lookup_seen.lock().unwrap_or_else(|e| e.into_inner());
        if seen.len() >= LOOKUP_SEEN_CAPACITY {
            // Recording a lookup twice is harmless, so forgetting is safe.
            seen.clear();
        }
        let key = (
            session_id.clone(),
            branch_id.clone(),
            rel_path.clone(),
            kind,
        );
        match seen.entry(key) {
            Entry::Occupied(occ) if occ.get().contains(sources) => false,
            Entry::Occupied(mut occ) => {
                let known = occ.get_mut();
                *known = known.union(sources);
                true
            }
            Entry::Vacant(vac) => {
                vac.insert(sources);
                true
            }
        }
    }

    /// Clears cached `readset_seen` entries matching `paths` (or all paths on `branch_id` when `paths` is empty).
    pub fn invalidate_readset_paths(&self, branch_id: &BranchId, paths: &[RelPath]) {
        let mut seen = self.readset_seen.lock().unwrap_or_else(|e| e.into_inner());
        let before_len = seen.len();
        if paths.is_empty() {
            seen.retain(|(_, b, _), _| b != branch_id);
        } else {
            seen.retain(|(_, b, p), _| {
                if b != branch_id {
                    return true;
                }
                !paths.iter().any(|target| {
                    target.is_root()
                        || p == target
                        || p.as_str()
                            .strip_prefix(target.as_str())
                            .is_some_and(|rest| rest.starts_with('/'))
                })
            });
        }
        if seen.len() != before_len {
            self.readset_gen.fetch_add(1, Ordering::Release);
        }
    }

    /// Returns `true` if `(session_id, branch_id, rel_path, content_hash)` has already emitted a
    /// cross-session `concurrent_active_writer` `OpKind::Read` event.
    #[must_use]
    pub fn is_concurrent_read_event_emitted(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: ContentHash,
    ) -> bool {
        let seen = self
            .concurrent_read_seen
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        seen.contains(&(
            session_id.clone(),
            branch_id.clone(),
            rel_path.clone(),
            content_hash,
        ))
    }

    /// Marks `(session_id, branch_id, rel_path, content_hash)` as having emitted a
    /// cross-session `concurrent_active_writer` `OpKind::Read` event.
    pub fn mark_concurrent_read_event_emitted(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: ContentHash,
    ) {
        let mut seen = self
            .concurrent_read_seen
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        seen.insert((
            session_id.clone(),
            branch_id.clone(),
            rel_path.clone(),
            content_hash,
        ));
    }

    /// Returns `true` the first time `(session_id, branch_id, rel_path, content_hash)` triggers a
    /// cross-session `concurrent_active_writer` `OpKind::Read` event.
    pub fn should_emit_concurrent_read_event(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: ContentHash,
    ) -> bool {
        let mut seen = self
            .concurrent_read_seen
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        seen.insert((
            session_id.clone(),
            branch_id.clone(),
            rel_path.clone(),
            content_hash,
        ))
    }

    fn release_refs(&self, entries: &[AcquiredLockSlot]) {
        let mut table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        for (key, _, _) in entries {
            if let Some(entry) = table.get_mut(key) {
                entry.refs = entry.refs.saturating_sub(1);
                if entry.refs == 0 {
                    table.remove(key);
                }
            }
        }
    }
}

#[derive(Debug)]
enum HeldLockGuard<'a> {
    #[allow(dead_code)]
    Read(RwLockReadGuard<'a, ()>),
    #[allow(dead_code)]
    Write(RwLockWriteGuard<'a, ()>),
}

/// RAII guard holding sorted per-key shared/exclusive locks and pruning zero-ref lock entries after unlocking.
#[derive(Debug)]
pub struct MultiLockGuard<'a> {
    manager: &'a ConcurrencyManager,
    guards: Vec<HeldLockGuard<'a>>,
    entries: Box<[AcquiredLockSlot]>,
}

impl Drop for MultiLockGuard<'_> {
    fn drop(&mut self) {
        // Drop all per-key mutex guards BEFORE decrementing refcounts and pruning table entries.
        self.guards.clear();
        self.manager.release_refs(&self.entries);
    }
}

const fn encode_conflict_mode(mode: ConflictMode) -> u8 {
    match mode {
        ConflictMode::Sidecar => 0,
        ConflictMode::Reject => 1,
    }
}

const fn decode_conflict_mode(raw: u8) -> ConflictMode {
    match raw {
        1 => ConflictMode::Reject,
        _ => ConflictMode::Sidecar,
    }
}

/// Returns `true` if `name` matches the EpochFS conflict sidecar naming convention.
#[must_use]
pub fn is_conflict_sidecar_name(name: &str) -> bool {
    name.split_once(CONFLICT_SIDECAR_MARKER)
        .is_some_and(|(_, tail)| !tail.is_empty())
}

const MAX_COMPONENT_BYTES: usize = 255;
const MAX_SUFFIX_RESERVE: usize = 21;
const MAX_SESSION_TOKEN_BYTES: usize = 64;

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Sanitizes `session_id` to `[A-Za-z0-9._-]` and formats a non-colliding sidecar path
/// `<parent>/<filename>.epochfs-conflict.<sanitized_session>.<ts_ms>[-<suffix>]`,
/// bounding the filename component within 255 bytes to avoid `ENAMETOOLONG`.
pub fn format_conflict_sidecar_rel(
    lower_dir: &Path,
    target_rel: &RelPath,
    session_id: &SessionId,
    ts_ms: u128,
) -> Result<RelPath> {
    if target_rel.is_root() {
        return Err(EpochError::InvalidArgument(
            "cannot build conflict sidecar for workspace root".into(),
        ));
    }
    let (parent_prefix, file_name) = match target_rel.as_str().rsplit_once('/') {
        Some((p, f)) => (Some(p), f),
        None => (None, target_rel.as_str()),
    };
    let sanitized = sanitize_session_token(session_id.as_str());
    let ts_str = ts_ms.to_string();
    let fixed_overhead = CONFLICT_SIDECAR_MARKER.len() + 1 + ts_str.len() + MAX_SUFFIX_RESERVE;
    let component_budget = MAX_COMPONENT_BYTES.saturating_sub(fixed_overhead);

    let (bounded_name, bounded_session) = if file_name.len() + sanitized.len() <= component_budget {
        (file_name, sanitized)
    } else {
        let session_cap = MAX_SESSION_TOKEN_BYTES
            .min(
                component_budget
                    .saturating_sub(file_name.len())
                    .max(component_budget / 3),
            )
            .max(1);
        let mut sess = truncate_utf8_bytes(&sanitized, session_cap).to_string();
        if sess.is_empty() || sess == "." || sess == ".." {
            sess = "u".to_string();
        }
        let name_budget = component_budget.saturating_sub(sess.len()).max(1);
        let mut name = truncate_utf8_bytes(file_name, name_budget);
        if name.is_empty() || name == "." || name == ".." {
            name = "file";
        }
        (name, sess)
    };

    let sidecar_name = format!("{bounded_name}{CONFLICT_SIDECAR_MARKER}{bounded_session}.{ts_str}");
    let base_rel = match parent_prefix {
        Some(p) => format!("{p}/{sidecar_name}"),
        None => sidecar_name,
    };
    match fs::symlink_metadata(lower_dir.join(&base_rel)) {
        Err(e) if e.kind() == ErrorKind::NotFound => return RelPath::new(&base_rel),
        Ok(_) => {}
        Err(e) => return Err(EpochError::Io(e)),
    }
    for suffix in 1u64.. {
        let candidate = format!("{base_rel}-{suffix}");
        match fs::symlink_metadata(lower_dir.join(&candidate)) {
            Err(e) if e.kind() == ErrorKind::NotFound => return RelPath::new(&candidate),
            Ok(_) => {}
            Err(e) => return Err(EpochError::Io(e)),
        }
    }
    Err(EpochError::Storage(
        "exhausted conflict sidecar filename suffixes".into(),
    ))
}

fn sanitize_session_token(raw: &str) -> String {
    let sanitized: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() || sanitized == "." || sanitized == ".." {
        "unknown".to_string()
    } else {
        sanitized
    }
}

/// Materializes the displaced `prev_state` bytes to `lower_dir/<sidecar_rel>` atomically via
/// `.epochfs-promote.conflict.<pid>.<seq>`, `sync_all`, and `rename`.
pub fn materialize_conflict_sidecar(
    lower_dir: &Path,
    target_rel: &RelPath,
    sidecar_rel: &RelPath,
    cas: &CasStore,
    prev_state: &FileState,
) -> Result<()> {
    let bytes = read_prev_bytes(lower_dir, target_rel, cas, prev_state)?;
    let target_abs = lower_dir.join(sidecar_rel.as_str());
    let mode = if prev_state.mode == 0 {
        0o644
    } else {
        prev_state.mode & 0o7777
    };
    atomic_write_promote_file(
        &target_abs,
        &bytes,
        mode,
        CONFLICT_PROMOTE_SUBPREFIX,
        lower_dir,
    )
}

fn read_prev_bytes(
    lower_dir: &Path,
    target_rel: &RelPath,
    cas: &CasStore,
    prev_state: &FileState,
) -> Result<Vec<u8>> {
    if let Some(hash) = prev_state.content_hash
        && let Ok(bytes) = cas.get(&hash)
    {
        return Ok(bytes);
    }
    if prev_state.size == 0 {
        return Ok(Vec::new());
    }
    let abs = lower_dir.join(target_rel.as_str());
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let mut file = opts.open(&abs)?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    Ok(buf)
}

fn atomic_write_promote_file(
    dst: &Path,
    bytes: &[u8],
    mode: u32,
    prefix: &str,
    fallback_dir: &Path,
) -> Result<()> {
    let parent = dst.parent().unwrap_or(fallback_dir);
    let seq = PROMOTE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!("{prefix}{}.{seq}", std::process::id()));
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    fsutil::open_nofollow(&mut opts);
    let mut tmp_file = opts.open(&tmp_path)?;
    let mut guard = crate::staging::PromoteTmpGuard {
        path: Some(tmp_path.clone()),
    };
    tmp_file.write_all(bytes)?;
    fsutil::set_file_mode(&tmp_file, mode & 0o7777)?;
    tmp_file.sync_all()?;
    drop(tmp_file);

    crate::staging::replace_file_atomic(&tmp_path, dst)?;
    guard.path = None;
    fsutil::fsync_dir(parent)?;
    Ok(())
}

/// Validated, pre-staged payload and metadata deltas for resolving an open conflict without
/// mutating the WAL, `meta.db`, or workspace disk until [`commit_prepared_conflict_resolve`].
#[derive(Debug)]
pub struct PreparedConflictResolve {
    conflict_id: String,
    branch_id: BranchId,
    event_seq: Seq,
    rel_path: RelPath,
    sidecar_path: Option<RelPath>,
    strategy: ConflictKeepStrategy,
    actor_id: ActorId,
    session_id: SessionId,
    target_hash: Option<ContentHash>,
    target_bytes: Option<Vec<u8>>,
    target_mode: u32,
    before_snap: Option<TreeItemSnapshot>,
    after_snap: Option<TreeItemSnapshot>,
    deltas: Vec<TreeDeltaEntry>,
    restored_files: u64,
    deleted_files: u64,
    intent: PrepareIntent,
}

/// Validates and prepares an open conflict resolution against read-only [`MetaDb`], [`CasStore`],
/// and workspace paths with zero WAL, `meta.db`, or workspace disk mutations.
pub fn prepare_conflict_resolve(
    db: &MetaDb,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    conflict_selector: &str,
    strategy: ConflictKeepStrategy,
    actor: Option<(ActorId, SessionId)>,
) -> Result<PreparedConflictResolve> {
    let conflict = db
        .get_conflict_by_id_or_seq(branch_id, conflict_selector)?
        .ok_or_else(|| {
            EpochError::NotFound(format!(
                "conflict '{conflict_selector}' not found on branch '{branch_id}'"
            ))
        })?;
    if conflict.status == "Resolved" {
        return Err(EpochError::Conflict(format!(
            "conflict '{}' is already resolved",
            conflict.conflict_id
        )));
    }

    let (target_hash, target_mode, target_size_hint, target_mode_hint) = match strategy {
        ConflictKeepStrategy::Curr => (
            conflict.curr_hash,
            conflict.curr_mode.unwrap_or(0o644),
            conflict.curr_size,
            conflict.curr_mode,
        ),
        ConflictKeepStrategy::Prev => (
            conflict.prev_hash,
            conflict.prev_mode.or(conflict.curr_mode).unwrap_or(0o644),
            conflict.prev_size,
            conflict.prev_mode,
        ),
        ConflictKeepStrategy::Base => (
            conflict.base_hash,
            conflict
                .base_mode
                .or(conflict.prev_mode)
                .or(conflict.curr_mode)
                .unwrap_or(0o644),
            conflict.base_size,
            conflict.base_mode,
        ),
    };

    let unavailable_err = || {
        EpochError::Storage(format!(
            "CAS payload unavailable for {strategy} version of '{}' (existed without content_hash)",
            conflict.rel_path
        ))
    };

    let (target_hash, target_bytes, target_size) = if let Some(hash) = target_hash {
        if !cas.verify(&hash)? {
            return Err(EpochError::Storage(format!(
                "CAS object integrity verification failed for '{}' ({hash})",
                conflict.rel_path
            )));
        }
        let bytes = cas.get(&hash)?;
        let size = target_size_hint.unwrap_or(bytes.len() as u64);
        (Some(hash), Some(bytes), size)
    } else if target_size_hint.is_none() && target_mode_hint.is_none() {
        (None, None, 0)
    } else if strategy == ConflictKeepStrategy::Prev
        && let Some(ref sc_rel) = conflict.sidecar_path
    {
        preflight_resolve_paths(work_dir, &conflict.rel_path, Some(sc_rel), true)?;
        let sc_abs = work_dir.join(sc_rel.as_str());
        let sc_meta = fs::symlink_metadata(&sc_abs).map_err(|_| unavailable_err())?;
        if sc_meta.file_type().is_symlink() || !sc_meta.is_file() {
            return Err(unavailable_err());
        }
        let mut opts = OpenOptions::new();
        opts.read(true);
        fsutil::open_nofollow(&mut opts);
        let mut file = opts.open(&sc_abs).map_err(|_| unavailable_err())?;
        let opened_meta = file.metadata().map_err(|_| unavailable_err())?;
        if !opened_meta.is_file() {
            return Err(unavailable_err());
        }
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|_| unavailable_err())?;
        let outcome = cas.put_bytes(&bytes)?;
        if !outcome.stored {
            return Err(unavailable_err());
        }
        (Some(outcome.hash), Some(bytes), outcome.size)
    } else {
        return Err(unavailable_err());
    };

    let current_entry = db.get_tree_entry(branch_id, &conflict.rel_path)?;
    let before_snap = current_entry.as_ref().map(|e| TreeItemSnapshot {
        kind: e.kind,
        mode: e.mode,
        size: e.size,
        content_hash: e.content_hash,
    });
    let after_snap = target_hash.map(|h| TreeItemSnapshot {
        kind: FileKind::File,
        mode: target_mode,
        size: target_size,
        content_hash: Some(h),
    });

    let deltas = if before_snap != after_snap {
        vec![TreeDeltaEntry {
            rel_path: conflict.rel_path.clone(),
            before: before_snap.clone(),
            after: after_snap.clone(),
        }]
    } else {
        Vec::new()
    };
    let restored_files = u64::from(after_snap.is_some() && before_snap != after_snap);
    let deleted_files = u64::from(after_snap.is_none() && before_snap.is_some());

    let intent = PrepareIntent::ConflictResolve(RestoreIntent {
        branch_id: branch_id.clone(),
        target_rev: format!("conflict:{}", conflict.conflict_id),
        target_seq: conflict.event_seq,
        paths: vec![conflict.rel_path.clone()],
    });

    let (actor_id, session_id) = actor.unwrap_or_else(|| {
        (
            ActorId::new("system:epochfs"),
            SessionId::new("conflict-resolve"),
        )
    });

    // Preflight validation BEFORE `commit_with_prepare` so invalid workspace paths
    // (symlinked/non-directory ancestors, directory targets, or directory sidecars) fail cleanly
    // with zero WAL or `meta.db` mutations.
    preflight_resolve_paths(
        work_dir,
        &conflict.rel_path,
        conflict.sidecar_path.as_ref(),
        target_bytes.is_some(),
    )?;

    Ok(PreparedConflictResolve {
        conflict_id: conflict.conflict_id,
        branch_id: branch_id.clone(),
        event_seq: conflict.event_seq,
        rel_path: conflict.rel_path,
        sidecar_path: conflict.sidecar_path,
        strategy,
        actor_id,
        session_id,
        target_hash,
        target_bytes,
        target_mode,
        before_snap,
        after_snap,
        deltas,
        restored_files,
        deleted_files,
        intent,
    })
}

/// Executes disk materialization/cleanup and commits the append-only `OpKind::Restore` audit
/// event for a [`PreparedConflictResolve`], returning `(report, kind_changed)`.
pub fn commit_prepared_conflict_resolve(
    journal: &mut Journal,
    work_dir: &Path,
    prepared: PreparedConflictResolve,
) -> Result<(ConflictResolveReport, bool)> {
    let kind_changed = prepared
        .before_snap
        .as_ref()
        .zip(prepared.after_snap.as_ref())
        .is_some_and(|(b, a)| b.kind != a.kind);
    let deleted_target = prepared.target_bytes.is_none();
    // Recovery rolls back `rel_path` only: sidecars are not tracked. So the sidecar must survive
    // until the resolution is committed; `remove_resolved_sidecars` finishes an interrupted removal.
    let mut removed_sidecar = prepared.sidecar_path.clone().filter(|rel| {
        fs::symlink_metadata(work_dir.join(rel.as_str())).is_ok_and(|meta| meta.is_file())
    });

    let receipt = journal.commit_with_prepare(&prepared.intent, |_db, audit_seq| {
        let mut dir_guard = DirModeRestoreGuard::default();
        let target_abs = work_dir.join(prepared.rel_path.as_str());
        if let Some(ref bytes) = prepared.target_bytes {
            ensure_safe_parent_dirs(work_dir, &prepared.rel_path, &mut dir_guard.0)?;
            atomic_write_promote_file(
                &target_abs,
                bytes,
                prepared.target_mode,
                RESOLVE_PROMOTE_SUBPREFIX,
                work_dir,
            )?;
        } else {
            ensure_existing_parent_writable(work_dir, &prepared.rel_path, &mut dir_guard.0)?;
            remove_non_dir_if_exists(&target_abs)?;
        }

        dir_guard.restore_all()?;

        let before_state = prepared
            .before_snap
            .as_ref()
            .map(|s| FileState {
                exists: true,
                kind: Some(s.kind),
                size: s.size,
                mode: s.mode,
                content_hash: s.content_hash,
            })
            .unwrap_or_default();
        let after_state = prepared
            .after_snap
            .as_ref()
            .map(|s| FileState {
                exists: true,
                kind: Some(s.kind),
                size: s.size,
                mode: s.mode,
                content_hash: s.content_hash,
            })
            .unwrap_or_default();

        Ok(WorkspaceEvent {
            seq: audit_seq,
            tx_id: 0,
            timestamp_ns: fsutil::now_unix_ns(),
            actor_id: prepared.actor_id,
            session_id: prepared.session_id,
            tool: ToolContext {
                tool_name: "epochfs-resolve-conflict".to_string(),
                pid: std::process::id(),
                ppid: 0,
                exe_basename: "epochfs".to_string(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Restore,
            branch_id: prepared.branch_id.clone(),
            rel_path: prepared.rel_path.clone(),
            dst_path: None,
            inode_id: InodeId(0),
            before_state,
            after_state,
            meta: EventMeta {
                coalesced_count: 1,
                audit_reason: Some(crate::security_gc::redact::redact_str(&format!(
                    "resolve conflict {} keeping {} ({})",
                    prepared.conflict_id, prepared.strategy, prepared.rel_path
                ))),
                restore: Some(RestoreEventMeta {
                    target_rev: format!("conflict:{}", prepared.conflict_id),
                    target_seq: prepared.event_seq,
                    paths: vec![prepared.rel_path.clone()],
                    restored_files: prepared.restored_files,
                    deleted_files: prepared.deleted_files,
                    deltas: prepared.deltas,
                    target_branch: Some(prepared.branch_id.clone()),
                    skipped_paths: Vec::new(),
                }),
                conflict_resolution: Some(ConflictResolutionMeta {
                    conflict_id: prepared.conflict_id.clone(),
                    event_seq: prepared.event_seq,
                    rel_path: prepared.rel_path.clone(),
                    strategy: prepared.strategy,
                    kept_hash: prepared.target_hash,
                    removed_sidecar: removed_sidecar.clone(),
                }),
                ..EventMeta::default()
            },
        })
    })?;
    if let Some(rel) = &removed_sidecar
        && let Err(err) = remove_sidecar(work_dir, rel)
    {
        eprintln!("warning: cannot remove '{rel}' of a resolved conflict: {err}");
        removed_sidecar = None;
    }

    Ok((
        ConflictResolveReport {
            conflict_id: prepared.conflict_id,
            branch_id: prepared.branch_id,
            event_seq: prepared.event_seq,
            rel_path: prepared.rel_path,
            strategy: prepared.strategy,
            audit_seq: receipt.seqs[0],
            kept_hash: prepared.target_hash,
            removed_sidecar,
            deleted_target,
            detached_handles: 0,
        },
        kind_changed,
    ))
}

fn remove_sidecar(work_dir: &Path, rel: &RelPath) -> Result<bool> {
    let mut dir_guard = DirModeRestoreGuard::default();
    ensure_existing_parent_writable(work_dir, rel, &mut dir_guard.0)?;
    let removed = remove_regular_nonsymlink_if_exists(&work_dir.join(rel.as_str()))?;
    dir_guard.restore_all()?;
    Ok(removed)
}

/// Removes sidecars left behind when a resolution was interrupted after its commit. A sidecar that
/// no longer holds the recorded content was edited since and is kept.
pub(crate) fn remove_resolved_sidecars(
    db: &MetaDb,
    work_dir: &Path,
    branch_id: &BranchId,
) -> Result<()> {
    let resolved = db.list_conflicts(Some(branch_id), ConflictStatusFilter::Resolved, None)?;
    for conflict in resolved {
        let (Some(rel), Some(hash)) = (conflict.sidecar_path, conflict.prev_hash) else {
            continue;
        };
        if !is_conflict_sidecar_name(rel.as_str())
            || validate_existing_ancestors_under_work_dir(work_dir, &rel).is_err()
        {
            continue;
        }
        let path = work_dir.join(rel.as_str());
        if fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_file())
            && ContentHash::of(&fs::read(&path)?) == hash
        {
            remove_sidecar(work_dir, &rel)?;
        }
    }
    Ok(())
}

/// Resolves an open conflict on `branch_id` (by `conflict_id`, `@seq:<n>`, or `event_seq`),
/// validates the selected CAS payload, materializes or unlinks `work_dir/<rel_path>`, safely
/// unlinks any regular non-symlink sidecar, and commits an append-only `OpKind::Restore` audit event.
pub fn resolve_conflict_with_journal(
    journal: &mut Journal,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    conflict_selector: &str,
    strategy: ConflictKeepStrategy,
    actor: Option<(ActorId, SessionId)>,
) -> Result<ConflictResolveReport> {
    let _dirs = fsutil::open_recorded_unreadable_dirs(journal.db(), branch_id, work_dir)?;
    let prepared = prepare_conflict_resolve(
        journal.db(),
        work_dir,
        branch_id,
        cas,
        conflict_selector,
        strategy,
        actor,
    )?;
    let (report, _) = commit_prepared_conflict_resolve(journal, work_dir, prepared)?;
    Ok(report)
}

fn preflight_resolve_paths(
    work_dir: &Path,
    rel_path: &RelPath,
    sidecar_path: Option<&RelPath>,
    has_target_bytes: bool,
) -> Result<()> {
    let work_meta = fs::symlink_metadata(work_dir)?;
    if work_meta.file_type().is_symlink() || !work_meta.is_dir() {
        return Err(EpochError::Storage(format!(
            "working directory '{}' is not a regular directory",
            work_dir.display()
        )));
    }
    validate_existing_ancestors_under_work_dir(work_dir, rel_path)?;
    let target_abs = work_dir.join(rel_path.as_str());
    check_non_dir_target(&target_abs, "target path", has_target_bytes)?;

    if let Some(sidecar_rel) = sidecar_path {
        validate_existing_ancestors_under_work_dir(work_dir, sidecar_rel)?;
        let sidecar_abs = work_dir.join(sidecar_rel.as_str());
        check_non_dir_target(&sidecar_abs, "sidecar path", false)?;
    }
    Ok(())
}

fn validate_existing_ancestors_under_work_dir(work_dir: &Path, rel_path: &RelPath) -> Result<()> {
    let mut cur = work_dir.to_path_buf();
    if let Some(parent) = Path::new(rel_path.as_str()).parent() {
        for comp in parent.components() {
            cur.push(comp);
            match fs::symlink_metadata(&cur) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() || !meta.is_dir() {
                        return Err(EpochError::Storage(format!(
                            "unsafe non-directory or symlinked ancestor '{}' under work_dir",
                            cur.display()
                        )));
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotFound => break,
                Err(e) => return Err(EpochError::Io(e)),
            }
        }
    }
    Ok(())
}

fn check_non_dir_target(path: &Path, label: &str, reject_symlink_to_dir: bool) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.is_dir() {
                return Err(EpochError::Storage(format!(
                    "expected file at {label} '{}', found directory",
                    path.display()
                )));
            }
            if reject_symlink_to_dir
                && meta.file_type().is_symlink()
                && fs::metadata(path).is_ok_and(|target| target.is_dir())
            {
                return Err(EpochError::Storage(format!(
                    "expected file at {label} '{}', found symlinked directory",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(EpochError::Io(e)),
    }
}

fn ensure_safe_parent_dirs(
    work_dir: &Path,
    rel_path: &RelPath,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
) -> Result<()> {
    let work_meta = fs::symlink_metadata(work_dir)?;
    if work_meta.file_type().is_symlink() || !work_meta.is_dir() {
        return Err(EpochError::Storage(format!(
            "working directory '{}' is not a regular directory",
            work_dir.display()
        )));
    }
    let mut cur = work_dir.to_path_buf();
    if let Some(parent) = Path::new(rel_path.as_str()).parent() {
        for comp in parent.components() {
            let parent_dir = cur.clone();
            cur.push(comp);
            match fs::symlink_metadata(&cur) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() || !meta.is_dir() {
                        return Err(EpochError::Storage(format!(
                            "unsafe non-directory or symlinked ancestor '{}' under work_dir",
                            cur.display()
                        )));
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    ensure_dir_writable_temporarily(&parent_dir, dirs_to_restore)?;
                    match fs::create_dir(&cur) {
                        Ok(()) => {
                            fsutil::set_path_mode(&cur, 0o755)?;
                            fsutil::fsync_dir(&parent_dir)?;
                        }
                        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                            let meta = fs::symlink_metadata(&cur)?;
                            if meta.file_type().is_symlink() || !meta.is_dir() {
                                return Err(EpochError::Storage(format!(
                                    "unsafe non-directory or symlinked ancestor '{}' under work_dir",
                                    cur.display()
                                )));
                            }
                        }
                        Err(e) => return Err(EpochError::Io(e)),
                    }
                }
                Err(e) => return Err(EpochError::Io(e)),
            }
        }
    }
    ensure_dir_writable_temporarily(&cur, dirs_to_restore)?;
    Ok(())
}

fn ensure_existing_parent_writable(
    work_dir: &Path,
    rel_path: &RelPath,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
) -> Result<()> {
    let abs = work_dir.join(rel_path.as_str());
    let Some(parent) = abs.parent() else {
        return Ok(());
    };
    match fs::symlink_metadata(parent) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(EpochError::Storage(format!(
                    "unsafe non-directory or symlinked ancestor '{}' under work_dir",
                    parent.display()
                )));
            }
            ensure_dir_writable_temporarily(parent, dirs_to_restore)
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(EpochError::Io(e)),
    }
}

fn ensure_dir_writable_temporarily(
    dir: &Path,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
) -> Result<()> {
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(EpochError::Storage(format!(
            "expected non-symlink directory at '{}'",
            dir.display()
        )));
    }
    let cur = metadata_mode(&meta);
    if (cur & 0o700) != 0o700 {
        dirs_to_restore.entry(dir.to_path_buf()).or_insert(cur);
        fsutil::set_path_mode(dir, cur | 0o700)?;
    }
    Ok(())
}

#[derive(Default)]
struct DirModeRestoreGuard(BTreeMap<PathBuf, u32>);

impl DirModeRestoreGuard {
    fn restore_all(&mut self) -> Result<()> {
        let map = std::mem::take(&mut self.0);
        let mut restore_list: Vec<(PathBuf, u32)> = map.into_iter().collect();
        restore_list.sort_by(|a, b| {
            b.0.components()
                .count()
                .cmp(&a.0.components().count())
                .then_with(|| b.0.cmp(&a.0))
        });
        for (dir_path, mode) in restore_list {
            if let Ok(meta) = fs::symlink_metadata(&dir_path)
                && !meta.file_type().is_symlink()
                && meta.is_dir()
            {
                fsutil::set_path_mode(&dir_path, mode)?;
            }
        }
        Ok(())
    }
}

impl Drop for DirModeRestoreGuard {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            let _ = self.restore_all();
        }
    }
}

fn remove_non_dir_if_exists(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.file_type().is_symlink() && meta.is_dir() {
                return Err(EpochError::Storage(format!(
                    "expected file at '{}', found directory",
                    path.display()
                )));
            }
            crate::staging::remove_file_clearing_readonly(path)?;
            if let Some(parent) = path.parent() {
                fsutil::fsync_dir(parent)?;
            }
            Ok(())
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(EpochError::Io(e)),
    }
}

fn remove_regular_nonsymlink_if_exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Ok(false);
            }
            match crate::staging::remove_file_clearing_readonly(path) {
                Ok(()) => {
                    if let Some(parent) = path.parent() {
                        fsutil::fsync_dir(parent)?;
                    }
                    Ok(true)
                }
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
                Err(e) => Err(EpochError::Io(e)),
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(EpochError::Io(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn w1_replace_and_remove_readonly_conflict_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sidecar");
        for bytes in [b"one", b"two"] {
            atomic_write_promote_file(&path, bytes, 0o444, CONFLICT_PROMOTE_SUBPREFIX, dir.path())
                .unwrap();
            assert_eq!(fs::read(&path).unwrap(), bytes);
            assert!(fs::metadata(&path).unwrap().permissions().readonly());
        }
        assert!(remove_regular_nonsymlink_if_exists(&path).unwrap());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn sidecar_name_detection_and_sanitization() {
        let dir = tempfile::TempDir::new().unwrap();
        let target = RelPath::new("src/main.rs").unwrap();
        fs::create_dir_all(dir.path().join("src")).unwrap();

        let sidecar1 = format_conflict_sidecar_rel(
            dir.path(),
            &target,
            &SessionId::new("agy/s1:bad..name"),
            1_700_000_000_000,
        )
        .unwrap();
        assert_eq!(
            sidecar1.as_str(),
            "src/main.rs.epochfs-conflict.agy_s1_bad..name.1700000000000"
        );
        assert!(is_conflict_sidecar_name(sidecar1.as_str()));
        assert!(is_conflict_sidecar_name(".epochfs-conflict.s1.123"));
        assert!(!is_conflict_sidecar_name("src/main.rs"));
        assert!(!is_conflict_sidecar_name("main.rs.epochfs-conflict."));

        // Existing collision gets `-1` suffix.
        fs::write(dir.path().join(sidecar1.as_str()), b"prev").unwrap();
        let sidecar2 = format_conflict_sidecar_rel(
            dir.path(),
            &target,
            &SessionId::new("agy/s1:bad..name"),
            1_700_000_000_000,
        )
        .unwrap();
        assert_eq!(
            sidecar2.as_str(),
            "src/main.rs.epochfs-conflict.agy_s1_bad..name.1700000000000-1"
        );
    }

    #[test]
    fn multi_lock_guard_prunes_keys_and_handles_panic_cleanup() {
        let mgr = ConcurrencyManager::default();
        let p = RelPath::new("a.rs").unwrap();
        {
            let _g1 = mgr.acquire([
                LockKey::Inode(7),
                LockKey::Path(p.clone()),
                LockKey::Inode(7),
            ]);
            assert_eq!(mgr.active_lock_keys_count(), 2);
        }
        assert_eq!(mgr.active_lock_keys_count(), 0);

        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _g = mgr.acquire([LockKey::Path(p.clone()), LockKey::Inode(9)]);
            assert_eq!(mgr.active_lock_keys_count(), 2);
            panic!("simulated panic while holding multi-lock");
        }));
        assert!(res.is_err());
        assert_eq!(mgr.active_lock_keys_count(), 0);

        // Subsequent acquisition still succeeds cleanly without poison cascade.
        let _g2 = mgr.acquire([LockKey::Path(p), LockKey::Inode(9)]);
        assert_eq!(mgr.active_lock_keys_count(), 2);
    }

    #[test]
    fn shared_ancestors_run_concurrently_while_exclusive_ancestor_blocks_and_dedup_upgrades() {
        use std::sync::Barrier;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        let mgr = Arc::new(ConcurrencyManager::default());
        let anc = RelPath::new("views_work").unwrap();
        let c1 = RelPath::new("views_work/v0/a.txt").unwrap();
        let c2 = RelPath::new("views_work/v1/b.txt").unwrap();

        // Duplicate key with Shared + Exclusive must deduplicate to Exclusive without self-deadlock.
        {
            let _g = mgr.acquire_with_modes([
                (LockKey::Path(anc.clone()), LockMode::Shared),
                (LockKey::Path(anc.clone()), LockMode::Exclusive),
            ]);
            assert_eq!(mgr.active_lock_keys_count(), 1);
        }

        // Two threads holding Shared on `views_work` and Exclusive on disjoint children overlap at Barrier.
        let bar = Arc::new(Barrier::new(2));
        let m1 = Arc::clone(&mgr);
        let b1 = Arc::clone(&bar);
        let anc1 = anc.clone();
        let t1 = std::thread::spawn(move || {
            let _g = m1.acquire_with_modes([
                (LockKey::Path(anc1), LockMode::Shared),
                (LockKey::Path(c1), LockMode::Exclusive),
            ]);
            b1.wait();
        });
        let m2 = Arc::clone(&mgr);
        let b2 = Arc::clone(&bar);
        let anc2 = anc.clone();
        let t2 = std::thread::spawn(move || {
            let _g = m2.acquire_with_modes([
                (LockKey::Path(anc2), LockMode::Shared),
                (LockKey::Path(c2), LockMode::Exclusive),
            ]);
            b2.wait();
        });
        t1.join().unwrap();
        t2.join().unwrap();

        // While a child holds Shared on `views_work`, Exclusive on `views_work` (e.g. dir rename) blocks.
        let g_shared = mgr.acquire_with_modes([(LockKey::Path(anc.clone()), LockMode::Shared)]);
        let acquired = Arc::new(AtomicBool::new(false));
        let acq2 = Arc::clone(&acquired);
        let m3 = Arc::clone(&mgr);
        let t3 = std::thread::spawn(move || {
            let _g_excl = m3.acquire_with_modes([(LockKey::Path(anc), LockMode::Exclusive)]);
            acq2.store(true, Ordering::Release);
        });
        std::thread::sleep(Duration::from_millis(25));
        assert!(!acquired.load(Ordering::Acquire));
        drop(g_shared);
        t3.join().unwrap();
        assert!(acquired.load(Ordering::Acquire));
        assert_eq!(mgr.active_lock_keys_count(), 0);
    }

    #[test]
    fn sidecar_name_bounded_within_component_limit_and_handles_collision() {
        let dir = tempfile::TempDir::new().unwrap();
        let long_name = "a".repeat(250);
        let long_rel = RelPath::new(&format!("nested/{long_name}")).unwrap();
        let long_session = SessionId::new("sess_".to_string() + &"x".repeat(200));
        fs::create_dir_all(dir.path().join("nested")).unwrap();

        let sidecar1 =
            format_conflict_sidecar_rel(dir.path(), &long_rel, &long_session, 1_700_000_000_000)
                .unwrap();
        let comp1 = sidecar1.as_str().rsplit('/').next().unwrap();
        assert!(
            comp1.len() <= MAX_COMPONENT_BYTES - MAX_SUFFIX_RESERVE,
            "base sidecar component too long: {}",
            comp1.len()
        );
        assert!(is_conflict_sidecar_name(comp1));

        // Writing the sidecar file on disk must succeed without ENAMETOOLONG.
        fs::write(dir.path().join(sidecar1.as_str()), b"prev-1").unwrap();
        let sidecar2 =
            format_conflict_sidecar_rel(dir.path(), &long_rel, &long_session, 1_700_000_000_000)
                .unwrap();
        let comp2 = sidecar2.as_str().rsplit('/').next().unwrap();
        assert!(comp2.len() <= MAX_COMPONENT_BYTES);
        assert!(comp2.ends_with("-1"));
        fs::write(dir.path().join(sidecar2.as_str()), b"prev-2").unwrap();
    }
}
