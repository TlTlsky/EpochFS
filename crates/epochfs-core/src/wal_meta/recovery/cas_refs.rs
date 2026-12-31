//! Collection and verification of CAS references.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::str::FromStr;

use rusqlite::params;

use crate::cas::CasStore;
use crate::fsutil;
use crate::model::{
    BranchId, CheckpointRecord, ConflictStatusFilter, ContentHash, EpochError, EventMeta, FileKind,
    FileState, OpKind, RelPath, Result, Seq, WorkspaceEvent,
};
use crate::version::TreeEntry;
use crate::wal_meta::sqlite::MetaDb;

use super::fsck::{CasVerifyReport, DanglingRef};
use super::unwind::{
    fail_damaged_branch_states, load_branch_trees_for_unwind, parse_file_kind, parse_op_kind,
    prepare_checkpoint_unwind_states, scan_events_single_pass_with_checkpoints,
    unwind_checkpoints_only,
};
use super::{row_i64, row_opt_str, row_str};

/// Reference provenance collected for a single [`ContentHash`] across workspace metadata.
#[derive(Debug, Default)]
pub struct CasRefInfo {
    pub references: BTreeSet<String>,
    pub checkpoints: BTreeSet<String>,
}

/// Aggregated CAS hash references and metadata integrity errors collected from `meta.db`.
#[derive(Debug, Default)]
pub struct CollectedCasRefs {
    pub ref_map: BTreeMap<ContentHash, CasRefInfo>,
    pub damaged_checkpoints: BTreeSet<String>,
    pub errors: Vec<String>,
}

pub(super) struct CasPhaseResult {
    pub(super) report: CasVerifyReport,
    pub(super) tombstoned_refs: usize,
    pub(super) dangling: Vec<DanglingRef>,
    pub(super) damaged_checkpoints: Vec<String>,
    pub(super) errors: Vec<String>,
}

impl CasPhaseResult {
    pub(super) fn empty() -> Self {
        Self {
            report: CasVerifyReport::default(),
            tombstoned_refs: 0,
            dangling: Vec::new(),
            damaged_checkpoints: Vec::new(),
            errors: Vec::new(),
        }
    }
}

/// Collects all CAS hashes referenced by `tree_entries`, reconstructed `checkpoints`,
/// `conflicts`, and optionally `events` across ALL branches in `db`.
pub fn collect_cas_references(
    db: &MetaDb,
    threshold: u64,
    include_events: bool,
) -> Result<CollectedCasRefs> {
    let mut ref_map: BTreeMap<ContentHash, CasRefInfo> = BTreeMap::new();
    let mut damaged_cps: BTreeSet<String> = BTreeSet::new();
    let mut errors = Vec::new();

    let all_checkpoints = db.list_checkpoints(None)?;
    let (mut branch_states, mut branch_tree_errors) =
        prepare_checkpoint_unwind_states(db, all_checkpoints, &mut damaged_cps, &mut errors)?;

    // 1. tree_entries across ALL branches (also seeds per-branch HEAD maps for checkpoint unwind).
    {
        let mut stmt = db.conn().prepare(
            "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let branch = row_str(row, 0)?;
            let rel_path_raw = row_str(row, 1)?;
            let kind_str = row_str(row, 2)?;
            let mode_i64 = row_i64(row, 3)?;
            let size_i64 = row_i64(row, 4)?;
            let blake3_hex = row_opt_str(row, 5)?;
            let updated_seq_i64 = row_i64(row, 6)?;

            let kind = parse_file_kind(kind_str)?;
            let size = u64::try_from(size_i64).map_err(|_| {
                EpochError::Storage(format!("negative size in tree_entries: {size_i64}"))
            })?;

            let parsed_hash_for_refs = if matches!(kind, FileKind::File | FileKind::Symlink)
                && (kind == FileKind::Symlink || size <= threshold)
            {
                match blake3_hex.map(str::parse::<ContentHash>) {
                    Some(Ok(hash)) => {
                        ref_map
                            .entry(hash)
                            .or_default()
                            .references
                            .insert(format!("tree:{branch}:{rel_path_raw}"));
                        Some(Ok(hash))
                    }
                    Some(Err(err)) => {
                        errors.push(format!(
                            "invalid blake3 hash on tree_entries ({branch}:{rel_path_raw}): {err}"
                        ));
                        Some(Err(err))
                    }
                    None => {
                        errors.push(format!(
                            "missing blake3 hash on tree_entries ({branch}:{rel_path_raw})"
                        ));
                        None
                    }
                }
            } else {
                None
            };

            if let Some(st) = branch_states.get_mut(branch)
                && !st.failed
            {
                let entry_res = (|| -> Result<TreeEntry> {
                    let mode = u32::try_from(mode_i64).map_err(|_| {
                        EpochError::Storage(format!("mode out of range: {mode_i64}"))
                    })?;
                    let updated_seq = u64::try_from(updated_seq_i64).map_err(|_| {
                        EpochError::Storage(format!("negative updated_seq: {updated_seq_i64}"))
                    })?;
                    let content_hash = match parsed_hash_for_refs {
                        Some(Ok(h)) => Some(h),
                        Some(Err(err)) => return Err(err),
                        None => blake3_hex.map(ContentHash::from_str).transpose()?,
                    };
                    Ok(TreeEntry {
                        branch_id: BranchId::new(branch),
                        rel_path: RelPath::parse_or_root(rel_path_raw)?,
                        kind,
                        mode,
                        size,
                        content_hash,
                        updated_seq,
                    })
                })();
                match entry_res {
                    Ok(entry) => {
                        st.tree.insert(entry.rel_path.clone(), entry);
                    }
                    Err(err) => {
                        st.failed = true;
                        branch_tree_errors.insert(branch.to_string(), err.to_string());
                    }
                }
            }
        }
    }

    fail_damaged_branch_states(
        &mut branch_states,
        &branch_tree_errors,
        &mut damaged_cps,
        &mut errors,
    );

    // 2 & 3. Single-pass descending event scan unwinding all checkpoints (+ event CAS refs).
    if include_events {
        scan_events_single_pass_with_checkpoints(
            db,
            threshold,
            &mut branch_states,
            &mut ref_map,
            &mut damaged_cps,
            &mut errors,
        )?;
    } else {
        unwind_checkpoints_only(
            db,
            threshold,
            &mut branch_states,
            &mut ref_map,
            &mut damaged_cps,
            &mut errors,
        )?;
    }

    // 4. conflict records (base/prev/curr).
    collect_conflict_cas_refs(db, threshold, None, &mut ref_map)?;

    Ok(CollectedCasRefs {
        ref_map,
        damaged_checkpoints: damaged_cps,
        errors,
    })
}

/// Describes every object that committed metadata refers to and that is missing or does not match its
/// hash, and every checkpoint that cannot be reconstructed.
pub(in crate::wal_meta) fn missing_cas_objects(db: &MetaDb, cas: &CasStore) -> Result<Vec<String>> {
    let phase = verify_cas_references(db, cas, true)?;
    let missing = phase
        .dangling
        .iter()
        .map(|d| format!("content {} is missing", d.hash));
    Ok(phase.errors.iter().cloned().chain(missing).collect())
}

pub(super) fn verify_cas_references(
    db: &MetaDb,
    cas: &CasStore,
    verify_content: bool,
) -> Result<CasPhaseResult> {
    let CollectedCasRefs {
        ref_map,
        damaged_checkpoints: mut damaged_cps,
        mut errors,
    } = {
        cas.learn_format(db)?;
        collect_cas_references(db, cas.reference_limit()?, true)?
    };
    let tombstones = db.tombstoned_hash_set()?;

    let objects_scanned = count_cas_objects_on_disk(cas.cas_dir())?;
    let mut objects_verified = 0usize;
    let mut hash_mismatches = 0usize;
    let mut tombstoned_refs = 0usize;
    let mut unstored_refs = 0usize;
    let mut dangling = Vec::new();

    for (hash, info) in &ref_map {
        if !cas.contains(hash) {
            if tombstones.contains(hash) {
                tombstoned_refs += 1;
            } else if db.is_unstored(hash)? {
                unstored_refs += 1;
            } else {
                for cp in &info.checkpoints {
                    damaged_cps.insert(cp.clone());
                }
                let refs: Vec<String> = info.references.iter().cloned().collect();
                errors.push(format!(
                    "dangling CAS object {hash} referenced by {}",
                    refs.join(", ")
                ));
                dangling.push(DanglingRef {
                    hash: *hash,
                    references: refs,
                });
            }
        } else if !verify_content && !cas.is_complete(hash) {
            hash_mismatches += 1;
            damaged_cps.extend(info.checkpoints.iter().cloned());
            errors.push(format!(
                "large file {hash}: its chunk manifest is unreadable or chunks are missing"
            ));
        } else if verify_content {
            objects_verified += 1;
            match cas.verify(hash) {
                Ok(true) => {}
                Ok(false) => {
                    hash_mismatches += 1;
                    for cp in &info.checkpoints {
                        damaged_cps.insert(cp.clone());
                    }
                    errors.push(format!("CAS content hash mismatch for {hash}"));
                }
                Err(err) => {
                    hash_mismatches += 1;
                    for cp in &info.checkpoints {
                        damaged_cps.insert(cp.clone());
                    }
                    errors.push(format!("CAS verification error for {hash}: {err}"));
                }
            }
        }
    }

    Ok(CasPhaseResult {
        report: CasVerifyReport {
            referenced_hashes: ref_map.len(),
            objects_scanned,
            objects_verified,
            hash_mismatches,
            unstored_refs,
        },
        tombstoned_refs,
        dangling,
        damaged_checkpoints: damaged_cps.into_iter().collect(),
        errors,
    })
}

fn collect_cas_references_incremental(
    db: &MetaDb,
    threshold: u64,
    after_seq: Seq,
) -> Result<CollectedCasRefs> {
    let mut ref_map: BTreeMap<ContentHash, CasRefInfo> = BTreeMap::new();
    let mut damaged_cps: BTreeSet<String> = BTreeSet::new();
    let mut errors = Vec::new();
    let after_seq_i64 = i64::try_from(after_seq).unwrap_or(i64::MAX);

    // 1. tree_entries updated strictly after `after_seq`.
    {
        let mut stmt = db.conn().prepare(
            "SELECT branch_id, rel_path, kind, size, blake3 FROM tree_entries WHERE updated_seq > ?1",
        )?;
        let mut rows = stmt.query(params![after_seq_i64])?;
        while let Some(row) = rows.next()? {
            let branch: String = row.get(0)?;
            let rel_path: String = row.get(1)?;
            let kind_str: String = row.get(2)?;
            let size_i64: i64 = row.get(3)?;
            let blake3_hex: Option<String> = row.get(4)?;

            let kind: FileKind = serde_json::from_value(serde_json::Value::String(kind_str))?;
            let size = u64::try_from(size_i64).map_err(|_| {
                EpochError::Storage(format!("negative size in tree_entries: {size_i64}"))
            })?;

            if matches!(kind, FileKind::File | FileKind::Symlink)
                && (kind == FileKind::Symlink || size <= threshold)
            {
                match blake3_hex.as_deref().map(str::parse::<ContentHash>) {
                    Some(Ok(hash)) => {
                        ref_map
                            .entry(hash)
                            .or_default()
                            .references
                            .insert(format!("tree:{branch}:{rel_path}"));
                    }
                    Some(Err(err)) => {
                        errors.push(format!(
                            "invalid blake3 hash on tree_entries ({branch}:{rel_path}): {err}"
                        ));
                    }
                    None => {
                        errors.push(format!(
                            "missing blake3 hash on tree_entries ({branch}:{rel_path})"
                        ));
                    }
                }
            }
        }
    }

    // 2. New checkpoints created after `after_seq` (single-pass backward unwind per branch).
    let new_checkpoints: Vec<CheckpointRecord> = db
        .list_checkpoints(None)?
        .into_iter()
        .filter(|cp| cp.seq > after_seq)
        .collect();
    if !new_checkpoints.is_empty() {
        let (mut branch_states, mut branch_tree_errors) =
            prepare_checkpoint_unwind_states(db, new_checkpoints, &mut damaged_cps, &mut errors)?;
        load_branch_trees_for_unwind(db, &mut branch_states, &mut branch_tree_errors)?;
        fail_damaged_branch_states(
            &mut branch_states,
            &branch_tree_errors,
            &mut damaged_cps,
            &mut errors,
        );
        unwind_checkpoints_only(
            db,
            threshold,
            &mut branch_states,
            &mut ref_map,
            &mut damaged_cps,
            &mut errors,
        )?;
    }

    // 3. New events with `seq > after_seq` (single streaming pass).
    {
        let mut stmt = db.conn().prepare(
            "SELECT seq, op, rel_path, before_state, after_state, meta FROM events WHERE seq > ?1 ORDER BY seq ASC",
        )?;
        let mut rows = stmt.query(params![after_seq_i64])?;
        while let Some(row) = rows.next()? {
            let seq_i64 = row_i64(row, 0)?;
            let seq = u64::try_from(seq_i64)
                .map_err(|_| EpochError::Storage(format!("negative seq in events: {seq_i64}")))?;
            let op = parse_op_kind(row_str(row, 1)?)?;
            if !op_has_event_cas_refs(op) {
                continue;
            }
            let rel_path = RelPath::parse_or_root(row_str(row, 2)?)?;
            if matches!(op, OpKind::Restore | OpKind::Merge) {
                let meta: EventMeta = serde_json::from_str(row_str(row, 5)?)?;
                collect_delta_cas_refs(seq, op, &meta, threshold, &mut ref_map);
            } else {
                let before_state: FileState = serde_json::from_str(row_str(row, 3)?)?;
                let after_state: FileState = serde_json::from_str(row_str(row, 4)?)?;
                collect_tracked_event_cas_refs(
                    seq,
                    &rel_path,
                    &before_state,
                    &after_state,
                    threshold,
                    &mut ref_map,
                );
            }
        }
    }

    // 4. All currently `Open` conflicts plus any conflicts created after `after_seq`.
    collect_conflict_cas_refs(db, threshold, Some(after_seq), &mut ref_map)?;

    Ok(CollectedCasRefs {
        ref_map,
        damaged_checkpoints: damaged_cps,
        errors,
    })
}

pub(super) fn verify_cas_references_incremental(
    db: &MetaDb,
    cas: &CasStore,
    verify_content: bool,
    after_seq: Seq,
) -> Result<CasPhaseResult> {
    let CollectedCasRefs {
        ref_map,
        damaged_checkpoints,
        errors,
    } = {
        cas.learn_format(db)?;
        collect_cas_references_incremental(db, cas.reference_limit()?, after_seq)?
    };
    if !errors.is_empty() || !damaged_checkpoints.is_empty() {
        return verify_cas_references(db, cas, verify_content);
    }

    let tombstones = db.tombstoned_hash_set()?;
    let mut objects_verified = 0usize;
    let mut tombstoned_refs = 0usize;
    let mut unstored_refs = 0usize;
    let mut found_anomaly = false;

    for hash in ref_map.keys() {
        if !cas.contains(hash) {
            if tombstones.contains(hash) {
                tombstoned_refs += 1;
            } else if db.is_unstored(hash)? {
                unstored_refs += 1;
            } else {
                found_anomaly = true;
                break;
            }
        } else if !verify_content && !cas.is_complete(hash) {
            found_anomaly = true;
            break;
        } else if verify_content {
            objects_verified += 1;
            match cas.verify(hash) {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    found_anomaly = true;
                    break;
                }
            }
        }
    }

    // When a dangling or corrupt CAS object is detected, resolve full co-references across all
    // checkpoints/events so `dangling_refs`, `dangling`, `damaged_checkpoints`, and `errors`
    // match a full `fsck` report 100% identically.
    if found_anomaly {
        return verify_cas_references(db, cas, verify_content);
    }

    Ok(CasPhaseResult {
        report: CasVerifyReport {
            referenced_hashes: ref_map.len(),
            objects_scanned: ref_map.len(),
            objects_verified,
            hash_mismatches: 0,
            unstored_refs,
        },
        tombstoned_refs,
        dangling: Vec::new(),
        damaged_checkpoints: Vec::new(),
        errors: Vec::new(),
    })
}

pub(super) const fn op_has_event_cas_refs(op: OpKind) -> bool {
    matches!(
        op,
        OpKind::Create
            | OpKind::Write
            | OpKind::Truncate
            | OpKind::Unlink
            | OpKind::Rename
            | OpKind::Symlink
            | OpKind::Chmod
            | OpKind::Restore
            | OpKind::Merge
    )
}

fn collect_conflict_cas_refs(
    db: &MetaDb,
    threshold: u64,
    after_seq_filter: Option<Seq>,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) -> Result<()> {
    for c in db.list_conflicts(None, ConflictStatusFilter::All, None)? {
        if let Some(after_seq) = after_seq_filter
            && c.status != "Open"
            && c.event_seq <= after_seq
        {
            continue;
        }
        if let Some(h) = c.base_hash
            && c.base_size.unwrap_or(0) <= threshold
        {
            ref_map.entry(h).or_default().references.insert(format!(
                "conflict:{}:{}:{}:base",
                c.conflict_id, c.branch_id, c.rel_path
            ));
        }
        if let Some(h) = c.prev_hash
            && c.prev_size.unwrap_or(0) <= threshold
        {
            ref_map.entry(h).or_default().references.insert(format!(
                "conflict:{}:{}:{}:prev",
                c.conflict_id, c.branch_id, c.rel_path
            ));
        }
        if let Some(h) = c.curr_hash
            && c.curr_size.unwrap_or(0) <= threshold
        {
            ref_map.entry(h).or_default().references.insert(format!(
                "conflict:{}:{}:{}:curr",
                c.conflict_id, c.branch_id, c.rel_path
            ));
        }
    }
    Ok(())
}

/// Extracts all CAS [`ContentHash`]es referenced by `ev` within `threshold` (reusable by `fsck` and `gc`).
pub fn collect_event_cas_hashes(ev: &WorkspaceEvent, threshold: u64) -> Vec<ContentHash> {
    let mut map = BTreeMap::new();
    collect_event_cas_refs(ev, threshold, &mut map);
    map.into_keys().collect()
}

fn collect_event_cas_refs(
    ev: &WorkspaceEvent,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Unlink
        | OpKind::Rename
        | OpKind::Symlink
        | OpKind::Chmod => {
            collect_tracked_event_cas_refs(
                ev.seq,
                &ev.rel_path,
                &ev.before_state,
                &ev.after_state,
                threshold,
                ref_map,
            );
        }
        OpKind::Restore | OpKind::Merge => {
            collect_delta_cas_refs(ev.seq, ev.op, &ev.meta, threshold, ref_map);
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

pub(super) fn collect_tracked_event_cas_refs(
    seq: Seq,
    rel_path: &RelPath,
    before_state: &FileState,
    after_state: &FileState,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    if before_state.exists {
        record_file_state_ref(
            before_state,
            threshold,
            || format!("event:{seq}:before:{rel_path}"),
            ref_map,
        );
    }
    if after_state.exists || after_state.content_hash.is_some() {
        record_file_state_ref(
            after_state,
            threshold,
            || format!("event:{seq}:after:{rel_path}"),
            ref_map,
        );
    }
}

pub(super) fn collect_delta_cas_refs(
    seq: Seq,
    op: OpKind,
    meta: &EventMeta,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    if let Some(deltas) = meta.tree_deltas(op) {
        let label = if op == OpKind::Merge {
            "merge"
        } else {
            "restore"
        };
        for delta in deltas {
            if let Some(ref snap) = delta.before
                && matches!(snap.kind, FileKind::File | FileKind::Symlink)
                && (snap.kind == FileKind::Symlink || snap.size <= threshold)
                && let Some(hash) = snap.content_hash
            {
                ref_map
                    .entry(hash)
                    .or_default()
                    .references
                    .insert(format!("event:{seq}:{label}_before:{}", delta.rel_path));
            }
            if let Some(ref snap) = delta.after
                && matches!(snap.kind, FileKind::File | FileKind::Symlink)
                && (snap.kind == FileKind::Symlink || snap.size <= threshold)
                && let Some(hash) = snap.content_hash
            {
                ref_map
                    .entry(hash)
                    .or_default()
                    .references
                    .insert(format!("event:{seq}:{label}_after:{}", delta.rel_path));
            }
        }
    }
}

fn record_file_state_ref<F: FnOnce() -> String>(
    state: &FileState,
    threshold: u64,
    label_fn: F,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
) {
    if matches!(state.kind, Some(FileKind::File | FileKind::Symlink))
        && (state.kind == Some(FileKind::Symlink) || state.size <= threshold)
        && let Some(hash) = state.content_hash
    {
        ref_map
            .entry(hash)
            .or_default()
            .references
            .insert(label_fn());
    }
}

fn count_cas_objects_on_disk(cas_dir: &Path) -> Result<usize> {
    if !fsutil::is_real_dir(cas_dir)? {
        return Ok(0);
    }
    let mut count = 0usize;
    for shard_entry in fs::read_dir(cas_dir)? {
        let shard_entry = shard_entry?;
        let shard_name = shard_entry.file_name();
        let Some(shard_str) = shard_name.to_str() else {
            continue;
        };
        if shard_str == "tmp"
            || shard_str.len() != 2
            || !shard_str.bytes().all(|b| b.is_ascii_hexdigit())
        {
            continue;
        }
        let shard_path = shard_entry.path();
        if !fsutil::is_real_dir(&shard_path)? {
            continue;
        }
        for obj_entry in fs::read_dir(&shard_path)? {
            let obj_entry = obj_entry?;
            let obj_path = obj_entry.path();
            let meta = fs::symlink_metadata(&obj_path)?;
            if !meta.file_type().is_symlink() && meta.is_file() {
                count += 1;
            }
        }
    }
    Ok(count)
}
