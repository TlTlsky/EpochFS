//! Checkpoint tree reconstruction by unwinding events in a single pass.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::str::FromStr;

use rusqlite::params;

use crate::model::{
    BranchId, BranchRecord, CheckpointRecord, ContentHash, EpochError, EventMeta, FileKind,
    FileState, OpKind, RelPath, Result, Seq, TreeItemSnapshot,
};
use crate::version::TreeEntry;
use crate::wal_meta::sqlite::MetaDb;

use super::cas_refs::{
    CasRefInfo, collect_restore_meta_cas_refs, collect_tracked_event_cas_refs,
    op_has_event_cas_refs,
};
use super::{row_i64, row_opt_str, row_str};

pub(super) struct BranchUnwindState {
    branch_id: BranchId,
    pub(super) tree: BTreeMap<RelPath, TreeEntry>,
    checkpoints: Vec<CheckpointRecord>,
    next_cp: usize,
    pub(super) failed: bool,
}

pub(super) fn parse_file_kind(raw: &str) -> Result<FileKind> {
    match raw {
        "File" => Ok(FileKind::File),
        "Dir" => Ok(FileKind::Dir),
        "Symlink" => Ok(FileKind::Symlink),
        other => Err(EpochError::Storage(format!(
            "invalid FileKind in meta.db: '{other}'"
        ))),
    }
}

pub(super) fn parse_op_kind(raw: &str) -> Result<OpKind> {
    match raw {
        "Create" => Ok(OpKind::Create),
        "Write" => Ok(OpKind::Write),
        "Truncate" => Ok(OpKind::Truncate),
        "Unlink" => Ok(OpKind::Unlink),
        "Rename" => Ok(OpKind::Rename),
        "Mkdir" => Ok(OpKind::Mkdir),
        "Rmdir" => Ok(OpKind::Rmdir),
        "Symlink" => Ok(OpKind::Symlink),
        "Chmod" => Ok(OpKind::Chmod),
        "Read" => Ok(OpKind::Read),
        "Checkpoint" => Ok(OpKind::Checkpoint),
        "Restore" => Ok(OpKind::Restore),
        "Fork" => Ok(OpKind::Fork),
        "GitTransition" => Ok(OpKind::GitTransition),
        "BypassWrite" => Ok(OpKind::BypassWrite),
        "RecoverySync" => Ok(OpKind::RecoverySync),
        "Purge" => Ok(OpKind::Purge),
        other => Err(EpochError::Storage(format!(
            "invalid OpKind in meta.db: '{other}'"
        ))),
    }
}

const fn op_mutates_tree_on_unwind(op: OpKind) -> bool {
    matches!(
        op,
        OpKind::Create
            | OpKind::Write
            | OpKind::Truncate
            | OpKind::Unlink
            | OpKind::Rename
            | OpKind::Mkdir
            | OpKind::Rmdir
            | OpKind::Symlink
            | OpKind::Chmod
            | OpKind::Restore
    )
}

pub(super) fn prepare_checkpoint_unwind_states(
    db: &MetaDb,
    checkpoints: Vec<CheckpointRecord>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<(
    BTreeMap<String, BranchUnwindState>,
    BTreeMap<String, String>,
)> {
    let mut states: BTreeMap<String, BranchUnwindState> = BTreeMap::new();
    let branch_tree_errors: BTreeMap<String, String> = BTreeMap::new();
    if checkpoints.is_empty() {
        return Ok((states, branch_tree_errors));
    }

    let max_seq = db.max_seq()?;
    let mut branch_cache: BTreeMap<String, Option<BranchRecord>> = BTreeMap::new();

    for cp in checkpoints {
        match resolve_checkpoint_unwind_branch(
            db,
            &mut branch_cache,
            &cp.branch_id,
            cp.seq,
            max_seq,
        ) {
            Ok(effective_branch) => {
                let entry = states
                    .entry(effective_branch.as_str().to_string())
                    .or_insert_with(|| BranchUnwindState {
                        branch_id: effective_branch,
                        tree: BTreeMap::new(),
                        checkpoints: Vec::new(),
                        next_cp: 0,
                        failed: false,
                    });
                entry.checkpoints.push(cp);
            }
            Err(err) => {
                damaged_cps.insert(cp.name.clone());
                errors.push(format!(
                    "checkpoint '{}' on branch '{}' failed tree reconstruction: {err}",
                    cp.name, cp.branch_id
                ));
            }
        }
    }

    for st in states.values_mut() {
        st.checkpoints
            .sort_by(|a, b| b.seq.cmp(&a.seq).then_with(|| a.cp_id.cmp(&b.cp_id)));
    }

    Ok((states, branch_tree_errors))
}

fn resolve_checkpoint_unwind_branch(
    db: &MetaDb,
    cache: &mut BTreeMap<String, Option<BranchRecord>>,
    branch_id: &BranchId,
    target_seq: Seq,
    max_seq: Option<Seq>,
) -> Result<BranchId> {
    if target_seq > 0 && max_seq.is_none_or(|m| target_seq > m) {
        return Err(EpochError::NotFound(format!(
            "target sequence {target_seq} is out of range (max_seq={max_seq:?})"
        )));
    }
    let mut cur = branch_id.clone();
    let mut visited = BTreeSet::new();
    while cur.as_str() != "main" {
        if !visited.insert(cur.as_str().to_string()) {
            return Err(EpochError::Storage(format!(
                "cyclic parent_branch metadata involving '{}'",
                cur
            )));
        }
        let rec_opt = if let Some(cached) = cache.get(cur.as_str()) {
            cached.clone()
        } else {
            let fetched = db.get_branch(&cur)?;
            cache.insert(cur.as_str().to_string(), fetched.clone());
            fetched
        };
        let branch_rec =
            rec_opt.ok_or_else(|| EpochError::NotFound(format!("branch '{}' not found", cur)))?;
        if let (Some(parent_branch), Some(parent_seq)) =
            (&branch_rec.parent_branch, branch_rec.parent_seq)
        {
            if target_seq <= parent_seq {
                cur = parent_branch.clone();
                continue;
            }
            if target_seq < branch_rec.fork_event_seq {
                return Err(EpochError::InvalidArgument(format!(
                    "target sequence {target_seq} lies between parent_seq {parent_seq} and fork_event_seq {} on branch '{}'",
                    branch_rec.fork_event_seq, cur
                )));
            }
        }
        break;
    }
    Ok(cur)
}

pub(super) fn load_branch_trees_for_unwind(
    db: &MetaDb,
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    branch_tree_errors: &mut BTreeMap<String, String>,
) -> Result<()> {
    let mut stmt = db.conn().prepare(
        "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1",
    )?;
    for (branch_name, st) in branch_states.iter_mut() {
        if st.failed {
            continue;
        }
        let mut rows = stmt.query(params![branch_name.as_str()])?;
        while let Some(row) = rows.next()? {
            let entry_res = (|| -> Result<TreeEntry> {
                let rel_raw = row_str(row, 1)?;
                let kind = parse_file_kind(row_str(row, 2)?)?;
                let mode_i64 = row_i64(row, 3)?;
                let mode = u32::try_from(mode_i64)
                    .map_err(|_| EpochError::Storage(format!("mode out of range: {mode_i64}")))?;
                let size_i64 = row_i64(row, 4)?;
                let size = u64::try_from(size_i64).map_err(|_| {
                    EpochError::Storage(format!("negative size in tree_entries: {size_i64}"))
                })?;
                let blake3_hex = row_opt_str(row, 5)?;
                let updated_seq_i64 = row_i64(row, 6)?;
                let updated_seq = u64::try_from(updated_seq_i64).map_err(|_| {
                    EpochError::Storage(format!("negative updated_seq: {updated_seq_i64}"))
                })?;
                Ok(TreeEntry {
                    branch_id: st.branch_id.clone(),
                    rel_path: RelPath::parse_or_root(rel_raw)?,
                    kind,
                    mode,
                    size,
                    content_hash: blake3_hex.map(ContentHash::from_str).transpose()?,
                    updated_seq,
                })
            })();
            match entry_res {
                Ok(entry) => {
                    st.tree.insert(entry.rel_path.clone(), entry);
                }
                Err(err) => {
                    st.failed = true;
                    branch_tree_errors.insert(branch_name.clone(), err.to_string());
                    break;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn fail_damaged_branch_states(
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    branch_tree_errors: &BTreeMap<String, String>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) {
    for (branch_name, err_msg) in branch_tree_errors {
        if let Some(st) = branch_states.get_mut(branch_name) {
            st.failed = true;
            for cp in &st.checkpoints[st.next_cp..] {
                damaged_cps.insert(cp.name.clone());
                errors.push(format!(
                    "checkpoint '{}' on branch '{}' failed tree reconstruction: {err_msg}",
                    cp.name, cp.branch_id
                ));
            }
            st.next_cp = st.checkpoints.len();
        }
    }
}

fn emit_ready_checkpoints(
    st: &mut BranchUnwindState,
    ev_seq: Option<Seq>,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) {
    while st.next_cp < st.checkpoints.len() {
        let cp = &st.checkpoints[st.next_cp];
        if let Some(seq) = ev_seq
            && cp.seq < seq
        {
            break;
        }
        let computed_root = compute_tree_root_from_map(&st.tree);
        if computed_root != cp.tree_root {
            damaged_cps.insert(cp.name.clone());
            errors.push(format!(
                "checkpoint '{}' on branch '{}' tree_root mismatch: expected {}, got {}",
                cp.name, cp.branch_id, cp.tree_root, computed_root
            ));
        }
        for entry in st.tree.values() {
            if matches!(entry.kind, FileKind::File | FileKind::Symlink)
                && (entry.kind == FileKind::Symlink || entry.size <= threshold)
            {
                match entry.content_hash {
                    Some(hash) => {
                        let info = ref_map.entry(hash).or_default();
                        info.references.insert(format!(
                            "checkpoint:{}:{}:{}",
                            cp.branch_id, cp.name, entry.rel_path
                        ));
                        info.checkpoints.insert(cp.name.clone());
                    }
                    None => {
                        damaged_cps.insert(cp.name.clone());
                        errors.push(format!(
                            "checkpoint '{}' on branch '{}' entry '{}' missing content_hash",
                            cp.name, cp.branch_id, entry.rel_path
                        ));
                    }
                }
            }
        }
        st.next_cp += 1;
    }
}

#[allow(clippy::too_many_arguments)]
fn process_event_row_for_refs_and_unwind(
    row: &rusqlite::Row<'_>,
    col_rel: usize,
    seq: Seq,
    op: OpKind,
    collect_refs: bool,
    unwind_state: Option<&mut BranchUnwindState>,
    threshold: u64,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<()> {
    let needs_event_refs = collect_refs && op_has_event_cas_refs(op);
    let do_unwind = unwind_state
        .as_ref()
        .is_some_and(|st| !st.failed && st.next_cp < st.checkpoints.len())
        && op_mutates_tree_on_unwind(op);
    if !needs_event_refs && !do_unwind {
        return Ok(());
    }

    let rel_path = RelPath::parse_or_root(row_str(row, col_rel)?)?;
    let dst_path = if do_unwind && op == OpKind::Rename {
        row_opt_str(row, col_rel + 1)?
            .map(RelPath::parse_or_root)
            .transpose()?
    } else {
        None
    };
    let before_state = if op != OpKind::Restore {
        Some(serde_json::from_str::<FileState>(row_str(
            row,
            col_rel + 2,
        )?)?)
    } else {
        None
    };
    let after_state = if (needs_event_refs && op != OpKind::Restore)
        || (do_unwind
            && matches!(
                op,
                OpKind::Create | OpKind::Write | OpKind::Truncate | OpKind::Rename
            )) {
        Some(serde_json::from_str::<FileState>(row_str(
            row,
            col_rel + 3,
        )?)?)
    } else {
        None
    };
    let meta = if op == OpKind::Restore || (do_unwind && op == OpKind::Rename) {
        Some(serde_json::from_str::<EventMeta>(row_str(
            row,
            col_rel + 4,
        )?)?)
    } else {
        None
    };

    if needs_event_refs {
        if op == OpKind::Restore {
            if let Some(ref m) = meta {
                collect_restore_meta_cas_refs(seq, m, threshold, ref_map);
            }
        } else if let (Some(before), Some(after)) = (before_state.as_ref(), after_state.as_ref()) {
            collect_tracked_event_cas_refs(seq, &rel_path, before, after, threshold, ref_map);
        }
    }

    if do_unwind
        && let Some(st) = unwind_state
        && let Err(err) = unwind_tree_event_fields(
            &mut st.tree,
            &st.branch_id,
            seq,
            op,
            &rel_path,
            dst_path.as_ref(),
            before_state.as_ref(),
            after_state.as_ref(),
            meta.as_ref(),
        )
    {
        st.failed = true;
        for cp in &st.checkpoints[st.next_cp..] {
            damaged_cps.insert(cp.name.clone());
            errors.push(format!(
                "checkpoint '{}' on branch '{}' failed tree reconstruction: {err}",
                cp.name, cp.branch_id
            ));
        }
        st.next_cp = st.checkpoints.len();
    }
    Ok(())
}

pub(super) fn scan_events_single_pass_with_checkpoints(
    db: &MetaDb,
    threshold: u64,
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<()> {
    let mut stmt = db.conn().prepare(
        "SELECT seq, op, branch_id, rel_path, dst_path, before_state, after_state, meta FROM events ORDER BY seq DESC",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let seq_i64 = row_i64(row, 0)?;
        let seq = u64::try_from(seq_i64)
            .map_err(|_| EpochError::Storage(format!("negative seq in events: {seq_i64}")))?;
        let op = parse_op_kind(row_str(row, 1)?)?;
        let branch_name = row_str(row, 2)?;

        let st_opt = branch_states.get_mut(branch_name);
        if let Some(st) = st_opt {
            if !st.failed && st.next_cp < st.checkpoints.len() {
                emit_ready_checkpoints(st, Some(seq), threshold, ref_map, damaged_cps, errors);
            }
            process_event_row_for_refs_and_unwind(
                row,
                3,
                seq,
                op,
                true,
                Some(st),
                threshold,
                ref_map,
                damaged_cps,
                errors,
            )?;
        } else {
            process_event_row_for_refs_and_unwind(
                row,
                3,
                seq,
                op,
                true,
                None,
                threshold,
                ref_map,
                damaged_cps,
                errors,
            )?;
        }
    }

    for st in branch_states.values_mut() {
        if !st.failed {
            emit_ready_checkpoints(st, None, threshold, ref_map, damaged_cps, errors);
        }
    }
    Ok(())
}

pub(super) fn unwind_checkpoints_only(
    db: &MetaDb,
    threshold: u64,
    branch_states: &mut BTreeMap<String, BranchUnwindState>,
    ref_map: &mut BTreeMap<ContentHash, CasRefInfo>,
    damaged_cps: &mut BTreeSet<String>,
    errors: &mut Vec<String>,
) -> Result<()> {
    let mut stmt = db.conn().prepare(
        "SELECT seq, op, rel_path, dst_path, before_state, after_state, meta FROM events WHERE branch_id = ?1 AND seq > ?2 ORDER BY seq DESC",
    )?;
    for (branch_name, st) in branch_states.iter_mut() {
        if st.failed || st.next_cp >= st.checkpoints.len() {
            continue;
        }
        let min_cp_seq = st.checkpoints.last().map_or(0, |cp| cp.seq);
        let min_cp_seq_i64 = i64::try_from(min_cp_seq).unwrap_or(i64::MAX);
        let mut rows = stmt.query(params![branch_name.as_str(), min_cp_seq_i64])?;
        while let Some(row) = rows.next()? {
            let seq_i64 = row_i64(row, 0)?;
            let seq = u64::try_from(seq_i64)
                .map_err(|_| EpochError::Storage(format!("negative seq in events: {seq_i64}")))?;
            emit_ready_checkpoints(st, Some(seq), threshold, ref_map, damaged_cps, errors);
            if st.failed || st.next_cp >= st.checkpoints.len() {
                break;
            }
            let op = parse_op_kind(row_str(row, 1)?)?;
            process_event_row_for_refs_and_unwind(
                row,
                2,
                seq,
                op,
                false,
                Some(st),
                threshold,
                ref_map,
                damaged_cps,
                errors,
            )?;
            if st.failed {
                break;
            }
        }
        if !st.failed {
            emit_ready_checkpoints(st, None, threshold, ref_map, damaged_cps, errors);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn unwind_tree_event_fields(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    branch_id: &BranchId,
    seq: Seq,
    op: OpKind,
    rel_path: &RelPath,
    dst_path: Option<&RelPath>,
    before_state: Option<&FileState>,
    after_state: Option<&FileState>,
    meta: Option<&EventMeta>,
) -> Result<()> {
    let prev_seq = seq.saturating_sub(1);
    let make_entry = |rp: &RelPath, default_kind: FileKind, state: &FileState| TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rp.clone(),
        kind: state.kind.unwrap_or(default_kind),
        mode: state.mode,
        size: state.size,
        content_hash: state.content_hash,
        updated_seq: prev_seq,
    };
    let make_snap_entry = |rp: &RelPath, snap: &TreeItemSnapshot| TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rp.clone(),
        kind: snap.kind,
        mode: snap.mode,
        size: snap.size,
        content_hash: snap.content_hash,
        updated_seq: prev_seq,
    };

    match op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if matches!(op, OpKind::Create | OpKind::Write | OpKind::Truncate)
                && !after_state.is_some_and(|s| s.exists)
            {
                return Ok(());
            }
            if !rel_path.is_root() {
                if let Some(before) = before_state.filter(|s| s.exists) {
                    let default_kind = match op {
                        OpKind::Mkdir => FileKind::Dir,
                        OpKind::Symlink => FileKind::Symlink,
                        _ => FileKind::File,
                    };
                    map.insert(rel_path.clone(), make_entry(rel_path, default_kind, before));
                } else {
                    map.remove(rel_path);
                }
            }
        }
        OpKind::Unlink | OpKind::Rmdir => {
            if !rel_path.is_root()
                && let Some(before) = before_state.filter(|s| s.exists)
            {
                let default_kind = if op == OpKind::Rmdir {
                    FileKind::Dir
                } else {
                    FileKind::File
                };
                map.insert(rel_path.clone(), make_entry(rel_path, default_kind, before));
            }
        }
        OpKind::Rename => {
            let dst = dst_path.ok_or_else(|| {
                EpochError::InvalidArgument("Rename event missing dst_path".into())
            })?;
            let is_exchange =
                meta.and_then(|m| m.audit_reason.as_deref()) == Some("rename_exchange");
            if is_exchange {
                if rel_path == dst {
                    if let Some(before) = before_state.filter(|s| s.exists)
                        && !rel_path.is_root()
                    {
                        map.insert(
                            rel_path.clone(),
                            make_entry(rel_path, FileKind::File, before),
                        );
                    }
                    return Ok(());
                }
                let src_desc = extract_descendants_from_map(map, rel_path);
                let dst_desc = extract_descendants_from_map(map, dst);
                let src_entry = map.remove(rel_path);
                let dst_entry = map.remove(dst);
                if let Some(mut e) = dst_entry {
                    e.rel_path = rel_path.clone();
                    map.insert(rel_path.clone(), e);
                }
                if let Some(mut e) = src_entry {
                    e.rel_path = dst.clone();
                    map.insert(dst.clone(), e);
                }
                insert_descendants_into_map(map, rel_path, dst_desc)?;
                insert_descendants_into_map(map, dst, src_desc)?;
            } else if rel_path == dst {
                if let Some(before) = before_state.filter(|s| s.exists)
                    && !rel_path.is_root()
                {
                    map.insert(
                        rel_path.clone(),
                        make_entry(rel_path, FileKind::File, before),
                    );
                }
            } else {
                let moved_desc = extract_descendants_from_map(map, dst);
                map.remove(dst);
                let _ = extract_descendants_from_map(map, rel_path);
                map.remove(rel_path);
                insert_descendants_into_map(map, rel_path, moved_desc)?;

                if let Some(after) = after_state.filter(|s| s.exists)
                    && !rel_path.is_root()
                {
                    map.insert(
                        rel_path.clone(),
                        make_entry(rel_path, FileKind::File, after),
                    );
                }
                if let Some(before) = before_state.filter(|s| s.exists)
                    && !dst.is_root()
                {
                    map.insert(dst.clone(), make_entry(dst, FileKind::File, before));
                }
            }
        }
        OpKind::Restore => {
            if let Some(rm) = meta.and_then(|m| m.restore.as_ref()) {
                for delta in &rm.deltas {
                    if delta.rel_path.is_root() {
                        continue;
                    }
                    if let Some(ref before) = delta.before {
                        map.insert(
                            delta.rel_path.clone(),
                            make_snap_entry(&delta.rel_path, before),
                        );
                    } else {
                        map.remove(&delta.rel_path);
                    }
                }
            }
        }
        OpKind::Read
        | OpKind::BypassWrite
        | OpKind::Checkpoint
        | OpKind::Fork
        | OpKind::GitTransition
        | OpKind::RecoverySync
        | OpKind::Purge => {}
    }
    Ok(())
}

fn extract_descendants_from_map(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    prefix: &RelPath,
) -> Vec<(String, TreeEntry)> {
    let slash = format!("{}/", prefix.as_str());
    let keys: Vec<RelPath> = map
        .keys()
        .filter(|k| k.as_str().starts_with(&slash))
        .cloned()
        .collect();
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some(entry) = map.remove(&key)
            && let Some(suffix) = key.as_str().strip_prefix(&slash)
        {
            out.push((suffix.to_owned(), entry));
        }
    }
    out
}

fn insert_descendants_into_map(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    new_prefix: &RelPath,
    items: Vec<(String, TreeEntry)>,
) -> Result<()> {
    for (suffix, mut entry) in items {
        let new_rel = RelPath::new(&format!("{}/{}", new_prefix.as_str(), suffix))?;
        entry.rel_path = new_rel.clone();
        map.insert(new_rel, entry);
    }
    Ok(())
}

pub(super) fn compute_tree_root_from_map(tree: &BTreeMap<RelPath, TreeEntry>) -> ContentHash {
    if tree.is_empty() {
        return ContentHash::of(b"");
    }
    let mut hasher = blake3::Hasher::new();
    let mut mode_buf = String::with_capacity(16);
    for entry in tree.values() {
        let kind_str = match entry.kind {
            FileKind::File => "File",
            FileKind::Dir => "Dir",
            FileKind::Symlink => "Symlink",
        };
        mode_buf.clear();
        let _ = write!(&mut mode_buf, "{:o}", entry.mode);
        hasher.update(entry.rel_path.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(kind_str.as_bytes());
        hasher.update(b"\0");
        hasher.update(mode_buf.as_bytes());
        hasher.update(b"\0");
        if let Some(ref h) = entry.content_hash {
            hasher.update(h.to_hex().as_bytes());
        }
        hasher.update(b"\n");
    }
    ContentHash::from_bytes(*hasher.finalize().as_bytes())
}
