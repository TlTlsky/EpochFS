//! Reference-counted CAS garbage collection (`epochfs gc`).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::cas::{CasConfig, CasStore};
use crate::failpoint;
use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, Result, Seq};
use crate::runtime::validate_ws_id;
use crate::wal_meta::{
    Journal, MetaDb, SnapshotReport, TombstoneReason, collect_cas_references,
    collect_event_cas_hashes, v2_backup_references,
};

use super::exclusion::ObjectDeletion;
use super::purge::resume_purge;

const DEFAULT_GRACE_SECS: u64 = 300;
const HISTORY_PAGE_SIZE: usize = 1000;

/// Configuration options for [`run_gc`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcOptions {
    /// Optional branch used to scope `--keep-events N` (live refs are always workspace-wide).
    pub branch: Option<BranchId>,
    /// When `true`, scans and reports collectable objects without deleting or writing tombstones.
    pub dry_run: bool,
    /// Minimum object age in seconds before an unreferenced object or temp file is collected.
    pub grace_secs: u64,
    /// Optional number of trailing events whose CAS references remain protected. With `branch` set,
    /// only that branch's own events are counted.
    pub keep_events: Option<u64>,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            branch: None,
            dry_run: false,
            grace_secs: DEFAULT_GRACE_SECS,
            keep_events: None,
        }
    }
}

/// Summary report returned by [`run_gc`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    pub dry_run: bool,
    pub objects_scanned: usize,
    pub live_objects: usize,
    pub deleted_objects: usize,
    pub deleted_bytes: u64,
    pub skipped_recent: usize,
    pub tombstoned: usize,
    /// Deleted chunk manifests of large files.
    #[serde(default)]
    pub deleted_manifests: usize,
    /// Chunk manifests that could not be read. If there are any, no object was deleted.
    #[serde(default)]
    pub unreadable_manifests: usize,
    /// Snapshot taken before the deletions, for a v3 workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotReport>,
}

/// Executes reference-counted CAS garbage collection for the workspace at `state_dir`.
///
/// Live CAS references are always collected across ALL branches (`tree_entries`, reconstructed
/// `checkpoints`, `conflicts`, `readsets`, `claim_deps`, and kept `events`) so GC on one branch
/// never removes objects needed by another branch.
pub fn run_gc(state_dir: &Path, opts: &GcOptions) -> Result<GcReport> {
    if let Some(ref branch_id) = opts.branch {
        validate_ws_id(branch_id.as_str())?;
    }
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;

    if opts.dry_run {
        let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
        let cas = CasStore::open_read_only(state_dir, CasConfig::default());
        Ok(plan_gc(&db, &cas, opts)?.report)
    } else {
        let status = Journal::inspect(state_dir)?;
        if status.locked {
            return Err(EpochError::Conflict(
                "workspace is currently mounted or locked by another epochfs process; unmount before running gc"
                    .into(),
            ));
        }
        let (mut journal, _open_report) = Journal::open(state_dir)?;
        let _exclusive = ObjectDeletion::acquire(state_dir, &BranchId::new("main"))?;
        let cas = CasStore::open(state_dir, CasConfig::default())?;
        resume_purge(&mut journal, state_dir, &cas)?;
        let mut plan = plan_gc(journal.db(), &cas, opts)?;
        let now_ns = fsutil::now_unix_ns();
        for (hash, seq) in &plan.tombstones {
            journal
                .db()
                .insert_tombstone(hash, TombstoneReason::Gc, None, Some(*seq), now_ns)?;
        }
        failpoint::hit(failpoint::GC_TOMBSTONED);
        // The tombstones are only in `meta.db`. Without them in the snapshot too, a rebuilt
        // `meta.db` would report the deleted objects as lost.
        plan.report.snapshot = journal.snapshot_before_delete()?;
        // Manifests go first: a manifest must never outlive its chunks.
        remove_and_sync(&plan.dead_manifests)?;
        failpoint::hit(failpoint::GC_MID_DELETE);
        remove_and_sync(&plan.dead_objects)?;
        Ok(plan.report)
    }
}

/// What a collection will delete, fixed before the first change.
struct GcPlan {
    report: GcReport,
    /// With the newest pruned event that refers to the object.
    tombstones: BTreeMap<ContentHash, Seq>,
    dead_manifests: Vec<PathBuf>,
    dead_objects: Vec<PathBuf>,
}

fn plan_gc(db: &MetaDb, cas: &CasStore, opts: &GcOptions) -> Result<GcPlan> {
    if let Some(ref branch_id) = opts.branch
        && db.get_branch(branch_id)?.is_none()
    {
        return Err(EpochError::NotFound(format!(
            "branch '{}' not found",
            branch_id
        )));
    }

    // Reachability must not depend on the size threshold: an object that is on disk and referenced
    // is live, whatever limit applied when it was stored.
    let threshold = u64::MAX;
    let collected = collect_cas_references(db, threshold, false)?;
    // A checkpoint tree that cannot be rebuilt faithfully has unknown references. Everything it can
    // refer to was once written by an event, so keeping all event references is a safe superset.
    let refs_incomplete = !collected.errors.is_empty();
    if refs_incomplete && opts.keep_events.is_some() {
        eprintln!(
            "warning: keeping the content of all events, some references cannot be resolved (run `epochfs fsck`): {}",
            collected.errors.join("; ")
        );
    }
    let mut live_hashes: HashSet<ContentHash> = collected.ref_map.into_keys().collect();

    for rs in db.list_readset(None, None)? {
        live_hashes.insert(rs.content_hash);
    }
    for (_rel, hash) in db.list_all_claim_dep_hashes()? {
        live_hashes.insert(hash);
    }

    if let Some(state_dir) = cas.cas_dir().parent() {
        live_hashes.extend(v2_backup_references(state_dir)?);
    }

    let cutoff_seq = opts
        .keep_events
        .filter(|_| !refs_incomplete)
        .map(|keep_n| last_pruned_seq(db, opts.branch.as_ref(), keep_n))
        .transpose()?;

    let mut pruned_event_refs: BTreeMap<ContentHash, Seq> = BTreeMap::new();
    let mut after_seq = 0;
    loop {
        let batch = db.events_after(after_seq, HISTORY_PAGE_SIZE)?;
        if batch.is_empty() {
            break;
        }
        for ev in &batch {
            after_seq = ev.seq;
            let is_pruned = match (cutoff_seq, &opts.branch) {
                (Some(cutoff), Some(target_branch)) => {
                    ev.branch_id == *target_branch && ev.seq <= cutoff
                }
                (Some(cutoff), None) => ev.seq <= cutoff,
                (None, _) => false,
            };
            for hash in collect_event_cas_hashes(ev, threshold) {
                if is_pruned {
                    pruned_event_refs
                        .entry(hash)
                        .and_modify(|s| *s = (*s).max(ev.seq))
                        .or_insert(ev.seq);
                } else {
                    live_hashes.insert(hash);
                }
            }
        }
        if batch.len() < HISTORY_PAGE_SIZE {
            break;
        }
    }
    pruned_event_refs.retain(|hash, _| !live_hashes.contains(hash));

    let now = SystemTime::now();

    let mut objects_scanned = 0usize;
    let mut live_objects = 0usize;
    let mut deleted_objects = 0usize;
    let mut deleted_bytes = 0u64;
    let mut skipped_recent = 0usize;
    let mut tombstones: BTreeMap<ContentHash, Seq> = BTreeMap::new();
    let mut dead_objects: Vec<PathBuf> = Vec::new();
    let mut dead_manifests: Vec<PathBuf> = Vec::new();
    let chunks = ChunkReachability::collect(cas, &live_hashes, now, opts.grace_secs)?;

    let cas_dir = cas.cas_dir();
    if fsutil::is_real_dir(cas_dir)? {
        for shard_entry in fs::read_dir(cas_dir)? {
            let shard_entry = shard_entry?;
            let shard_name = shard_entry.file_name();
            let Some(shard_str) = shard_name.to_str() else {
                continue;
            };
            let shard_path = shard_entry.path();
            let shard_meta = fs::symlink_metadata(&shard_path)?;
            if shard_meta.file_type().is_symlink() {
                continue;
            }
            if shard_meta.is_file() {
                if shard_str.ends_with(".tmp")
                    && is_older_than_grace(shard_meta.modified()?, now, opts.grace_secs)
                    && !opts.dry_run
                {
                    fsutil::remove_if_exists(&shard_path)?;
                }
                continue;
            }
            if !shard_meta.is_dir() {
                continue;
            }
            if shard_str == "tmp" {
                clean_stale_tmp_dir(&shard_path, now, opts.grace_secs, opts.dry_run)?;
                continue;
            }
            if shard_str.len() != 2 || !shard_str.bytes().all(|b| b.is_ascii_hexdigit()) {
                continue;
            }

            for obj_entry in fs::read_dir(&shard_path)? {
                let obj_entry = obj_entry?;
                let obj_name = obj_entry.file_name();
                let Some(obj_str) = obj_name.to_str() else {
                    continue;
                };
                let obj_path = obj_entry.path();
                let obj_meta = fs::symlink_metadata(&obj_path)?;
                if obj_meta.file_type().is_symlink() || !obj_meta.is_file() {
                    continue;
                }
                let old_enough = is_older_than_grace(obj_meta.modified()?, now, opts.grace_secs);
                if obj_str.ends_with(".tmp") {
                    if old_enough && !opts.dry_run {
                        fsutil::remove_if_exists(&obj_path)?;
                        fsutil::fsync_dir(&shard_path)?;
                    }
                    continue;
                }
                if obj_str.len() != 64 || !obj_str.bytes().all(|b| b.is_ascii_hexdigit()) {
                    continue;
                }
                let Ok(hash) = ContentHash::from_str(obj_str) else {
                    continue;
                };

                objects_scanned += 1;
                if live_hashes.contains(&hash) || chunks.live.contains(&hash) {
                    live_objects += 1;
                    continue;
                }
                if !old_enough {
                    skipped_recent += 1;
                    continue;
                }
                // Any object may be a chunk of the file whose manifest cannot be read.
                if chunks.unreadable > 0 {
                    continue;
                }

                deleted_objects += 1;
                deleted_bytes = deleted_bytes.saturating_add(obj_meta.len());
                if let Some(&seq) = pruned_event_refs.get(&hash) {
                    tombstones.insert(hash, seq);
                }
                dead_objects.push(obj_path);
            }
        }
    }
    for hash in &chunks.dead {
        let path = cas.manifest_path(hash);
        deleted_bytes = deleted_bytes.saturating_add(fs::symlink_metadata(&path)?.len());
        if let Some(&seq) = pruned_event_refs.get(hash)
            && !cas.has_single(hash)
        {
            tombstones.insert(*hash, seq);
        }
        dead_manifests.push(path);
    }

    Ok(GcPlan {
        report: GcReport {
            dry_run: opts.dry_run,
            objects_scanned,
            live_objects,
            deleted_objects,
            deleted_bytes,
            skipped_recent,
            tombstoned: tombstones.len(),
            deleted_manifests: dead_manifests.len(),
            unreadable_manifests: chunks.unreadable,
            snapshot: None,
        },
        tombstones,
        dead_manifests,
        dead_objects,
    })
}

/// What the chunk manifests on disk keep alive.
#[derive(Default)]
struct ChunkReachability {
    /// Chunks of every manifest that stays.
    live: HashSet<ContentHash>,
    /// Files whose manifest is unreferenced and past the grace period.
    dead: Vec<ContentHash>,
    unreadable: usize,
}

impl ChunkReachability {
    fn collect(
        cas: &CasStore,
        live_hashes: &HashSet<ContentHash>,
        now: SystemTime,
        grace_secs: u64,
    ) -> Result<Self> {
        let mut out = Self::default();
        for (hash, manifest) in cas.chunk_references()? {
            let modified = fs::symlink_metadata(cas.manifest_path(&hash))?.modified()?;
            let stays =
                live_hashes.contains(&hash) || !is_older_than_grace(modified, now, grace_secs);
            if !stays {
                out.dead.push(hash);
            }
            match manifest {
                Ok(m) if stays => out.live.extend(m.chunks()),
                Ok(_) => {}
                Err(err) => {
                    eprintln!("warning: gc keeps all unreferenced objects: {err}");
                    out.unreadable += 1;
                }
            }
        }
        Ok(out)
    }
}

/// Deletes `paths`, then makes the deletions durable.
fn remove_and_sync(paths: &[PathBuf]) -> Result<()> {
    let mut dirs: BTreeSet<&Path> = BTreeSet::new();
    for path in paths {
        fsutil::remove_if_exists(path)?;
        dirs.extend(path.parent());
    }
    for dir in dirs {
        fsutil::fsync_dir(dir)?;
    }
    Ok(())
}

/// Returns the highest event `seq` outside the newest `keep_n` events, or `0` when all are kept.
///
/// Sequence numbers are shared by all branches, so `max_seq - keep_n` would count other branches'
/// events against this branch's retention. The retained events have to be counted instead.
fn last_pruned_seq(db: &MetaDb, branch: Option<&BranchId>, keep_n: u64) -> Result<Seq> {
    let offset = i64::try_from(keep_n).unwrap_or(i64::MAX);
    let seq: Option<i64> = db
        .conn()
        .query_row(
            "SELECT seq FROM events WHERE ?1 IS NULL OR branch_id = ?1 \
             ORDER BY seq DESC LIMIT 1 OFFSET ?2",
            params![branch.map(BranchId::as_str), offset],
            |r| r.get(0),
        )
        .optional()?;
    seq.map_or(Ok(0), |s| {
        Seq::try_from(s).map_err(|_| EpochError::Storage(format!("negative seq in events: {s}")))
    })
}

fn clean_stale_tmp_dir(
    tmp_dir: &Path,
    now: SystemTime,
    grace_secs: u64,
    dry_run: bool,
) -> Result<()> {
    let mut removed_any = false;
    for entry in fs::read_dir(tmp_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !(name_str.ends_with(".tmp") || name_str.ends_with(".part")) {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        if is_older_than_grace(meta.modified()?, now, grace_secs) && !dry_run {
            fsutil::remove_if_exists(&path)?;
            removed_any = true;
        }
    }
    if removed_any {
        fsutil::fsync_dir(tmp_dir)?;
    }
    Ok(())
}

fn is_older_than_grace(mtime: SystemTime, now: SystemTime, grace_secs: u64) -> bool {
    if grace_secs == 0 {
        return true;
    }
    match now.duration_since(mtime) {
        Ok(age) => age >= Duration::from_secs(grace_secs),
        Err(_) => false,
    }
}
