//! Physical purge of a sensitive path's history (`epochfs purge`).

use std::collections::{BTreeSet, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::cas::{CasConfig, CasStore};
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, ConflictStatusFilter, ContentHash, EpochError, EventMeta, EvidenceSource,
    FileKind, FileState, InodeId, OpKind, RelPath, Result, Seq, SessionId, ToolContext, TrustLevel,
    WorkspaceEvent,
};
use crate::version::branch_work_dir;
use crate::wal_meta::{Journal, LostFoundManifest, MetaDb, TombstoneReason};

const STREAM_BUF_SIZE: usize = 64 * 1024;
const HISTORY_PAGE_SIZE: usize = 1000;
const WIPE_FILE_MODE: u32 = 0o600;

/// Configuration options for [`run_purge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgeOptions {
    /// Normalized workspace-relative path to physically purge from CAS and history.
    pub path: RelPath,
    /// When `true`, computes the purge plan without deleting objects or mutating `meta.db` / `wal.log`.
    pub dry_run: bool,
    /// Optional caller actor id recorded on the `OpKind::Purge` audit event.
    pub actor_id: Option<ActorId>,
    /// Optional caller session id recorded on the `OpKind::Purge` audit event.
    pub session_id: Option<SessionId>,
    /// Optional tool context recorded on the `OpKind::Purge` audit event.
    pub tool: Option<ToolContext>,
}

/// Summary report returned by [`run_purge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeReport {
    pub path: String,
    pub dry_run: bool,
    pub purged_objects: Vec<ContentHash>,
    pub shared_objects_kept: usize,
    /// Chunks of large files that were wiped.
    #[serde(default)]
    pub purged_chunks: usize,
    /// Parts of the purged large files that stay, because other content contains the same bytes.
    #[serde(default)]
    pub shared_chunks_kept: usize,
    pub events_scrubbed: usize,
    pub lost_found_removed: usize,
    pub checkpoints_affected: Vec<String>,
    pub purge_event_seq: Option<Seq>,
}

/// Physically purges all unshared CAS history and metadata traces for `opts.path`.
///
/// Refuses if `opts.path` still exists in any branch's live `tree_entries` or working directory
/// (including `lower_dir`), or if the workspace is currently mounted/locked when `!opts.dry_run`.
pub fn run_purge(state_dir: &Path, lower_dir: &Path, opts: &PurgeOptions) -> Result<PurgeReport> {
    if opts.path.is_root() {
        return Err(EpochError::InvalidArgument(
            "cannot purge workspace root '.'".into(),
        ));
    }
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;

    if opts.dry_run {
        let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
        let cas = CasStore::open_read_only(state_dir, CasConfig::default());
        let plan = build_purge_plan(&db, state_dir, lower_dir, &cas, &opts.path)?;
        let events_scrubbed = count_events_for_path(&db, &opts.path)?;
        let lost_found_removed =
            process_lost_found_for_purge(state_dir, &opts.path, &plan.to_tombstone_set, true)?;

        return Ok(PurgeReport {
            path: opts.path.as_str().to_string(),
            dry_run: true,
            purged_objects: plan.purged_objects,
            shared_objects_kept: plan.shared_objects_kept,
            purged_chunks: plan.purged_chunks.len(),
            shared_chunks_kept: plan.shared_chunks_kept,
            events_scrubbed,
            lost_found_removed,
            checkpoints_affected: plan.checkpoints_affected,
            purge_event_seq: None,
        });
    }

    let status = Journal::inspect(state_dir)?;
    if status.locked {
        return Err(EpochError::Conflict(
            "workspace is currently mounted or locked by another epochfs process; unmount before running purge"
                .into(),
        ));
    }

    let (mut journal, _open_report) = Journal::open(state_dir)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    let plan = build_purge_plan(journal.db(), state_dir, lower_dir, &cas, &opts.path)?;

    let lost_found_removed = wipe_purged(state_dir, &cas, &plan.wipe_list(&opts.path))?;

    let events_scrubbed = journal.db().scrub_purged_path(&opts.path)?;

    let purge_ev = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: fsutil::now_unix_ns(),
        actor_id: opts
            .actor_id
            .clone()
            .unwrap_or_else(|| ActorId::new("system:epochfs")),
        session_id: opts
            .session_id
            .clone()
            .unwrap_or_else(|| SessionId::new("purge")),
        tool: opts.tool.clone().unwrap_or_else(default_purge_tool),
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Purge,
        branch_id: BranchId::new("main"),
        rel_path: opts.path.clone(),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some(format!("purged path {}", opts.path)),
            ..EventMeta::default()
        },
    };
    let receipt = journal.commit(vec![purge_ev])?;
    let purge_seq = receipt.seqs[0];

    let now_ns = fsutil::now_unix_ns();
    for hash in &plan.to_tombstone {
        journal.db().insert_tombstone(
            hash,
            TombstoneReason::Purge,
            Some(&opts.path),
            Some(purge_seq),
            now_ns,
        )?;
    }

    journal.db().secure_vacuum_and_checkpoint()?;

    Ok(PurgeReport {
        path: opts.path.as_str().to_string(),
        dry_run: false,
        purged_objects: plan.purged_objects,
        shared_objects_kept: plan.shared_objects_kept,
        purged_chunks: plan.purged_chunks.len(),
        shared_chunks_kept: plan.shared_chunks_kept,
        events_scrubbed,
        lost_found_removed,
        checkpoints_affected: plan.checkpoints_affected,
        purge_event_seq: Some(purge_seq),
    })
}

/// Everything a purge has to wipe, fixed before the first deletion. It can be stored, so that an
/// interrupted purge can be finished: once a manifest is gone, nothing else names its chunks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PurgeWipeList {
    pub(crate) path: RelPath,
    /// Purged contents, for `lost+found` and staging as well as CAS.
    pub(crate) contents: Vec<ContentHash>,
    /// Manifests of unfinished writes that share chunks with the purged files.
    pub(crate) orphan_manifests: Vec<ContentHash>,
    pub(crate) chunks: Vec<ContentHash>,
}

/// Wipes what `list` names and returns the number of files removed from `lost+found`. Repeating it
/// after an interruption finishes the job, provided nothing was stored in between.
pub(crate) fn wipe_purged(state_dir: &Path, cas: &CasStore, list: &PurgeWipeList) -> Result<usize> {
    // Manifests go first: a manifest must never outlive its chunks.
    for hash in list.contents.iter().chain(&list.orphan_manifests) {
        wipe_object(cas, &cas.manifest_path(hash))?;
    }
    for hash in list.contents.iter().chain(&list.chunks) {
        wipe_object(cas, &cas.object_path(hash))?;
    }
    let contents: HashSet<ContentHash> = list.contents.iter().copied().collect();
    let lost_found_removed = process_lost_found_for_purge(state_dir, &list.path, &contents, false)?;
    clean_staging_for_purge(state_dir, &list.path, &contents)?;
    Ok(lost_found_removed)
}

impl PurgePlan {
    fn wipe_list(&self, path: &RelPath) -> PurgeWipeList {
        PurgeWipeList {
            path: path.clone(),
            contents: self.to_tombstone.clone(),
            orphan_manifests: self.orphan_manifests.iter().copied().collect(),
            chunks: self.purged_chunks.iter().copied().collect(),
        }
    }
}

struct PurgePlan {
    purged_objects: Vec<ContentHash>,
    to_tombstone: Vec<ContentHash>,
    to_tombstone_set: HashSet<ContentHash>,
    shared_objects_kept: usize,
    purged_chunks: BTreeSet<ContentHash>,
    shared_chunks_kept: usize,
    /// Manifests that nothing refers to, left by a crash, and that contain purged chunks.
    orphan_manifests: BTreeSet<ContentHash>,
    checkpoints_affected: Vec<String>,
}

fn build_purge_plan(
    db: &MetaDb,
    state_dir: &Path,
    lower_dir: &Path,
    cas: &CasStore,
    target_path: &RelPath,
) -> Result<PurgePlan> {
    ensure_path_absent_everywhere(db, state_dir, lower_dir, target_path)?;

    cas.learn_format(db)?;
    let threshold = cas.reference_limit()?;
    let mut p_hashes: BTreeSet<ContentHash> = BTreeSet::new();
    let mut other_hashes: HashSet<ContentHash> = HashSet::new();

    // 1. Live tree_entries across ALL branches (target_path is already confirmed absent).
    {
        let mut stmt = db
            .conn()
            .prepare("SELECT kind, size, blake3 FROM tree_entries")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let kind_str: String = row.get(0)?;
            let size_i64: i64 = row.get(1)?;
            let blake3_hex: Option<String> = row.get(2)?;
            let kind: FileKind = serde_json::from_value(serde_json::Value::String(kind_str))?;
            let size = u64::try_from(size_i64).map_err(|_| {
                EpochError::Storage(format!("negative size in tree_entries: {size_i64}"))
            })?;
            if matches!(kind, FileKind::File | FileKind::Symlink)
                && (kind == FileKind::Symlink || size <= threshold)
                && let Some(hex) = blake3_hex.as_deref()
                && let Ok(hash) = hex.parse::<ContentHash>()
            {
                other_hashes.insert(hash);
            }
        }
    }

    // 2. Checkpoints across ALL branches.
    let checkpoints = db.list_checkpoints(None)?;
    let mut checkpoint_hashes: Vec<(String, HashSet<ContentHash>)> = Vec::new();
    for cp in &checkpoints {
        let entries = db.reconstruct_tree_at_seq(&cp.branch_id, cp.seq)?;
        let mut cp_target_hashes = HashSet::new();
        for entry in entries {
            if matches!(entry.kind, FileKind::File | FileKind::Symlink)
                && (entry.kind == FileKind::Symlink || entry.size <= threshold)
                && let Some(hash) = entry.content_hash
            {
                if entry.rel_path == *target_path {
                    p_hashes.insert(hash);
                    cp_target_hashes.insert(hash);
                } else {
                    other_hashes.insert(hash);
                }
            }
        }
        if !cp_target_hashes.is_empty() {
            checkpoint_hashes.push((cp.name.clone(), cp_target_hashes));
        }
    }

    // 3. Events across ALL branches.
    let mut after_seq = 0;
    loop {
        let batch = db.events_after(after_seq, HISTORY_PAGE_SIZE)?;
        if batch.is_empty() {
            break;
        }
        for ev in &batch {
            after_seq = ev.seq;
            collect_event_hashes_split(
                ev,
                target_path,
                threshold,
                &mut p_hashes,
                &mut other_hashes,
            );
        }
        if batch.len() < HISTORY_PAGE_SIZE {
            break;
        }
    }

    // 4. Conflicts across ALL branches.
    for c in db.list_conflicts(None, ConflictStatusFilter::All, None)? {
        let is_target = c.rel_path == *target_path;
        let mut record = |hash_opt: Option<ContentHash>, size_opt: Option<u64>| {
            if let Some(h) = hash_opt
                && size_opt.unwrap_or(0) <= threshold
            {
                if is_target {
                    p_hashes.insert(h);
                } else {
                    other_hashes.insert(h);
                }
            }
        };
        record(c.base_hash, c.base_size);
        record(c.prev_hash, c.prev_size);
        record(c.curr_hash, c.curr_size);
    }

    // 5. ReadSets across ALL branches/sessions.
    for rs in db.list_readset(None, None)? {
        if rs.rel_path == *target_path {
            p_hashes.insert(rs.content_hash);
        } else {
            other_hashes.insert(rs.content_hash);
        }
    }

    // 6. Claim dependencies across ALL branches/claims.
    for (rel_str, hash) in db.list_all_claim_dep_hashes()? {
        if rel_str == target_path.as_str() {
            p_hashes.insert(hash);
        } else {
            other_hashes.insert(hash);
        }
    }

    let mut purged_objects = Vec::new();
    let mut to_tombstone = Vec::new();
    let mut to_tombstone_set = HashSet::new();
    let mut shared_objects_kept = 0usize;

    for hash in p_hashes {
        if other_hashes.contains(&hash) {
            shared_objects_kept += 1;
        } else {
            if cas.contains(&hash) {
                purged_objects.push(hash);
            }
            to_tombstone.push(hash);
            to_tombstone_set.insert(hash);
        }
    }

    let ChunkPlan {
        chunks: purged_chunks,
        shared: shared_chunks_kept,
        orphan_manifests,
    } = plan_chunks(cas, &to_tombstone_set, &other_hashes)?;

    let mut checkpoints_affected = Vec::new();
    let mut seen_cps = HashSet::new();
    for (cp_name, cp_hashes) in checkpoint_hashes {
        if cp_hashes.iter().any(|h| to_tombstone_set.contains(h))
            && seen_cps.insert(cp_name.clone())
        {
            checkpoints_affected.push(cp_name);
        }
    }

    Ok(PurgePlan {
        purged_objects,
        to_tombstone,
        to_tombstone_set,
        shared_objects_kept,
        purged_chunks,
        shared_chunks_kept,
        orphan_manifests,
        checkpoints_affected,
    })
}

struct ChunkPlan {
    chunks: BTreeSet<ContentHash>,
    shared: usize,
    orphan_manifests: BTreeSet<ContentHash>,
}

/// Finds the chunks that only the `purged` files use. Refuses if a manifest cannot be read, because
/// it might share chunks with them, or be the one that says where their content is.
fn plan_chunks(
    cas: &CasStore,
    purged: &HashSet<ContentHash>,
    others: &HashSet<ContentHash>,
) -> Result<ChunkPlan> {
    let mut manifests = Vec::new();
    for (hash, manifest) in cas.chunk_references()? {
        let manifest = manifest.map_err(|err| {
            EpochError::Conflict(format!(
                "cannot purge: {err}; without it the parts that large files share are unknown \
                 (nothing was changed)"
            ))
        })?;
        manifests.push((hash, manifest));
    }
    let kept: HashSet<ContentHash> = manifests
        .iter()
        .filter(|(hash, _)| others.contains(hash))
        .flat_map(|(_, m)| m.chunks())
        .chain(others)
        .copied()
        .collect();

    let mut doomed: BTreeSet<ContentHash> = BTreeSet::new();
    let mut orphan_manifests = BTreeSet::new();
    for (_, manifest) in manifests.iter().filter(|(hash, _)| purged.contains(hash)) {
        doomed.extend(manifest.chunks());
    }
    // An unfinished write of the same file can hold more of its content. Repeat, because the
    // chunks found this way may lead to further leftovers.
    loop {
        let before = orphan_manifests.len();
        for (hash, manifest) in &manifests {
            if !purged.contains(hash)
                && !others.contains(hash)
                && !orphan_manifests.contains(hash)
                && manifest
                    .chunks()
                    .iter()
                    .any(|c| doomed.contains(c) && !kept.contains(c))
            {
                orphan_manifests.insert(*hash);
                doomed.extend(manifest.chunks());
            }
        }
        if orphan_manifests.len() == before {
            break;
        }
    }
    let all = doomed.len();
    doomed.retain(|chunk| !kept.contains(chunk));
    Ok(ChunkPlan {
        shared: all - doomed.len(),
        chunks: doomed,
        orphan_manifests,
    })
}

/// Wipes a file inside `cas/`. It loses its name first: a half-wiped object under a valid name
/// would be taken for the content when the same bytes are stored again.
fn wipe_object(cas: &CasStore, path: &Path) -> Result<()> {
    if !fsutil::is_regular_file(path)? {
        return Ok(());
    }
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("object");
    let doomed = cas.tmp_dir().join(format!("purge-{name}.part"));
    fs::rename(path, &doomed)?;
    if let Some(shard) = path.parent() {
        fsutil::fsync_dir(shard)?;
    }
    secure_wipe_and_remove_file(&doomed)
}

fn ensure_path_absent_everywhere(
    db: &MetaDb,
    state_dir: &Path,
    lower_dir: &Path,
    target_path: &RelPath,
) -> Result<()> {
    let existing_branch: Option<String> = db
        .conn()
        .query_row(
            "SELECT branch_id FROM tree_entries WHERE rel_path = ?1 LIMIT 1",
            params![target_path.as_str()],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(branch) = existing_branch {
        return Err(EpochError::Conflict(format!(
            "cannot purge '{}': file still exists in branch '{}' live tree; delete the file first",
            target_path, branch
        )));
    }

    let branches = db.list_branches()?;
    let mut work_dirs: Vec<(&str, PathBuf)> = vec![("main", lower_dir.to_path_buf())];
    for b in &branches {
        if b.branch_id.as_str() != "main" {
            work_dirs.push((
                b.branch_id.as_str(),
                branch_work_dir(state_dir, lower_dir, &b.branch_id),
            ));
        }
    }

    for (branch_name, work_dir) in work_dirs {
        let abs = work_dir.join(target_path.as_str());
        match fs::symlink_metadata(&abs) {
            Ok(_) => {
                return Err(EpochError::Conflict(format!(
                    "cannot purge '{}': file still exists on disk in branch '{}' ({}); delete the file first",
                    target_path,
                    branch_name,
                    abs.display()
                )));
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(EpochError::Io(e)),
        }
    }
    Ok(())
}

fn collect_event_hashes_split(
    ev: &WorkspaceEvent,
    target_path: &RelPath,
    threshold: u64,
    p_hashes: &mut BTreeSet<ContentHash>,
    other_hashes: &mut HashSet<ContentHash>,
) {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Unlink
        | OpKind::Symlink
        | OpKind::Chmod => {
            if ev.rel_path == *target_path {
                collect_file_state_into_btree(&ev.before_state, threshold, p_hashes);
                collect_file_state_into_btree(&ev.after_state, threshold, p_hashes);
            } else {
                collect_file_state_into_hash(&ev.before_state, threshold, other_hashes);
                collect_file_state_into_hash(&ev.after_state, threshold, other_hashes);
            }
        }
        OpKind::Rename => {
            let src_is_target = ev.rel_path == *target_path;
            let dst_is_target = ev.dst_path.as_ref() == Some(target_path);
            if src_is_target && dst_is_target {
                collect_file_state_into_btree(&ev.before_state, threshold, p_hashes);
                collect_file_state_into_btree(&ev.after_state, threshold, p_hashes);
            } else if src_is_target {
                // Renamed target_path -> other: after_state moved from target_path; before_state belonged to dst.
                collect_file_state_into_btree(&ev.after_state, threshold, p_hashes);
                collect_file_state_into_hash(&ev.before_state, threshold, other_hashes);
            } else if dst_is_target {
                collect_file_state_into_btree(&ev.before_state, threshold, p_hashes);
                collect_file_state_into_btree(&ev.after_state, threshold, p_hashes);
            } else {
                collect_file_state_into_hash(&ev.before_state, threshold, other_hashes);
                collect_file_state_into_hash(&ev.after_state, threshold, other_hashes);
            }
        }
        OpKind::Restore | OpKind::Merge => {
            if let Some(deltas) = ev.meta.tree_deltas(ev.op) {
                for delta in deltas {
                    let is_target = delta.rel_path == *target_path;
                    for snap in [delta.before.as_ref(), delta.after.as_ref()]
                        .into_iter()
                        .flatten()
                    {
                        if matches!(snap.kind, FileKind::File | FileKind::Symlink)
                            && (snap.kind == FileKind::Symlink || snap.size <= threshold)
                            && let Some(hash) = snap.content_hash
                        {
                            if is_target {
                                p_hashes.insert(hash);
                            } else {
                                other_hashes.insert(hash);
                            }
                        }
                    }
                }
            }
        }
        OpKind::BypassWrite
        | OpKind::GitTransition
        | OpKind::Read
        | OpKind::Mkdir
        | OpKind::Rmdir
        | OpKind::Checkpoint
        | OpKind::Fork
        | OpKind::RecoverySync
        | OpKind::Purge => {}
    }
}

fn collect_file_state_into_btree(
    state: &FileState,
    threshold: u64,
    out: &mut BTreeSet<ContentHash>,
) {
    if let Some(hash) = extract_state_hash(state, threshold) {
        out.insert(hash);
    }
}

fn collect_file_state_into_hash(state: &FileState, threshold: u64, out: &mut HashSet<ContentHash>) {
    if let Some(hash) = extract_state_hash(state, threshold) {
        out.insert(hash);
    }
}

fn extract_state_hash(state: &FileState, threshold: u64) -> Option<ContentHash> {
    if matches!(state.kind, Some(FileKind::File | FileKind::Symlink))
        && (state.kind == Some(FileKind::Symlink) || state.size <= threshold)
    {
        state.content_hash
    } else {
        None
    }
}

fn count_events_for_path(db: &MetaDb, target_path: &RelPath) -> Result<usize> {
    let count: i64 = db.conn().query_row(
        "SELECT COUNT(*) FROM events WHERE rel_path = ?1 OR dst_path = ?1",
        params![target_path.as_str()],
        |r| r.get(0),
    )?;
    Ok(usize::try_from(count).unwrap_or(0))
}

fn process_lost_found_for_purge(
    state_dir: &Path,
    target_path: &RelPath,
    purged_set: &HashSet<ContentHash>,
    dry_run: bool,
) -> Result<usize> {
    let lf_root = state_dir.join("lost+found");
    if !fsutil::is_real_dir(&lf_root)? {
        return Ok(0);
    }

    let mut removed_count = 0usize;
    let mut rec_dirs = Vec::new();
    for entry in fs::read_dir(&lf_root)? {
        let entry = entry?;
        let path = entry.path();
        if fsutil::is_real_dir(&path)? {
            rec_dirs.push(path);
        }
    }
    rec_dirs.sort();

    for rec_dir in rec_dirs {
        let mut removed_paths: HashSet<PathBuf> = HashSet::new();
        for subdir in ["lower", "promote"] {
            let candidate = rec_dir.join(subdir).join(target_path.as_str());
            if fsutil::is_regular_file(&candidate)? {
                if !dry_run {
                    secure_wipe_and_remove_file(&candidate)?;
                }
                removed_paths.insert(candidate);
                removed_count += 1;
            }
        }

        let manifest_path = rec_dir.join("manifest.json");
        if fsutil::is_regular_file(&manifest_path)? {
            let raw = fs::read(&manifest_path)?;
            if let Ok(mut manifest) = serde_json::from_slice::<LostFoundManifest>(&raw) {
                let before_len = manifest.items.len();
                let mut extra_stage_files = Vec::new();
                manifest.items.retain(|item| {
                    let matches = item.original_path == target_path.as_str()
                        || (!purged_set.is_empty() && purged_set.contains(&item.blake3));
                    if matches && item.original_path.starts_with("staging/") {
                        extra_stage_files.push(rec_dir.join(&item.original_path));
                    }
                    !matches
                });
                for stage_file in extra_stage_files {
                    if !removed_paths.contains(&stage_file) && fsutil::is_regular_file(&stage_file)?
                    {
                        if !dry_run {
                            secure_wipe_and_remove_file(&stage_file)?;
                        }
                        removed_paths.insert(stage_file);
                        removed_count += 1;
                    }
                }
                if manifest.items.len() != before_len && !dry_run {
                    let bytes = serde_json::to_vec_pretty(&manifest)?;
                    fsutil::write_private_file_atomic(&manifest_path, &bytes, WIPE_FILE_MODE)?;
                }
            }
        }
    }

    Ok(removed_count)
}

fn clean_staging_for_purge(
    state_dir: &Path,
    target_path: &RelPath,
    purged_set: &HashSet<ContentHash>,
) -> Result<()> {
    let staging_root = state_dir.join("staging");
    if !fsutil::is_real_dir(&staging_root)? {
        return Ok(());
    }

    let mut dirs_to_scan = vec![staging_root.clone()];
    for entry in fs::read_dir(&staging_root)? {
        let entry = entry?;
        let p = entry.path();
        if fsutil::is_real_dir(&p)? {
            dirs_to_scan.push(p);
        }
    }

    for dir in dirs_to_scan {
        let named_candidate = dir.join(target_path.as_str());
        if fsutil::is_regular_file(&named_candidate)? {
            secure_wipe_and_remove_file(&named_candidate)?;
        }

        if purged_set.is_empty() {
            continue;
        }
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if !name.ends_with(".stage") || !fsutil::is_regular_file(&path)? {
                continue;
            };
            if let Ok((hash, _)) = fsutil::hash_path_blake3(&path)
                && purged_set.contains(&hash)
            {
                secure_wipe_and_remove_file(&path)?;
            }
        }
    }

    Ok(())
}

fn secure_wipe_and_remove_file(path: &Path) -> Result<()> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(EpochError::Io(e)),
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(EpochError::Storage(format!(
            "refusing to wipe non-regular file '{}'",
            path.display()
        )));
    }

    fsutil::set_path_mode(path, WIPE_FILE_MODE)?;
    {
        let mut opts = OpenOptions::new();
        opts.write(true);
        fsutil::open_nofollow(&mut opts);
        let mut file = opts.open(path)?;
        let len = file.metadata()?.len();
        file.seek(SeekFrom::Start(0))?;
        let zeros = [0u8; STREAM_BUF_SIZE];
        let mut remaining = len;
        while remaining > 0 {
            let chunk =
                usize::try_from(remaining.min(STREAM_BUF_SIZE as u64)).unwrap_or(STREAM_BUF_SIZE);
            file.write_all(&zeros[..chunk])?;
            remaining -= chunk as u64;
        }
        file.sync_all()?;
    }
    fsutil::remove_if_exists(path)?;
    if let Some(parent) = path.parent() {
        fsutil::fsync_dir(parent)?;
    }
    Ok(())
}

fn default_purge_tool() -> ToolContext {
    let exe_basename = std::env::current_exe()
        .ok()
        .and_then(|p| p.file_name().and_then(|n| n.to_str()).map(str::to_owned))
        .unwrap_or_else(|| "epochfs".to_string());
    ToolContext {
        tool_name: "epochfs-purge".to_string(),
        pid: std::process::id(),
        ppid: fsutil::parent_pid(),
        exe_basename,
    }
}
