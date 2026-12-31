//! Reverse application ("unwind") of events to an in-memory logical tree.

use std::collections::BTreeMap;

use crate::model::{
    BranchId, EpochError, EventMeta, FileKind, FileState, OpKind, RelPath, Result, Seq,
    TreeItemSnapshot, WorkspaceEvent,
};
use crate::version::TreeEntry;

/// The parts of an event that unwinding reads.
///
/// The optional fields let a scan skip decoding columns that `op` does not need: `after_state` is
/// read for `Create`, `Write`, `Truncate` and `Rename`, `meta` for `Rename`, `Restore` and `Merge`, and
/// `before_state` for every tree-changing op except `Restore` and `Merge`. A missing state counts as "did not exist".
pub(super) struct UnwindEvent<'a> {
    pub(super) seq: Seq,
    pub(super) op: OpKind,
    pub(super) rel_path: &'a RelPath,
    pub(super) dst_path: Option<&'a RelPath>,
    pub(super) before_state: Option<&'a FileState>,
    pub(super) after_state: Option<&'a FileState>,
    pub(super) meta: Option<&'a EventMeta>,
}

impl<'a> From<&'a WorkspaceEvent> for UnwindEvent<'a> {
    fn from(ev: &'a WorkspaceEvent) -> Self {
        Self {
            seq: ev.seq,
            op: ev.op,
            rel_path: &ev.rel_path,
            dst_path: ev.dst_path.as_ref(),
            before_state: Some(&ev.before_state),
            after_state: Some(&ev.after_state),
            meta: Some(&ev.meta),
        }
    }
}

/// Whether [`unwind_event`] can change the tree for `op`.
pub(super) const fn op_changes_tree(op: OpKind) -> bool {
    match op {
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
        | OpKind::Merge => true,
        OpKind::Read
        | OpKind::BypassWrite
        | OpKind::Checkpoint
        | OpKind::Fork
        | OpKind::GitTransition
        | OpKind::RecoverySync
        | OpKind::Purge => false,
    }
}

/// Turns the tree of `branch_id` as of `event.seq` into the tree just before that event.
///
/// Events must be unwound in descending `seq` order. On error `map` may be partially modified.
pub(super) fn unwind_event(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    branch_id: &BranchId,
    event: &UnwindEvent<'_>,
) -> Result<()> {
    let UnwindEvent {
        seq,
        op,
        rel_path,
        dst_path,
        before_state,
        after_state,
        meta,
    } = *event;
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
                let src_desc = extract_descendants(map, rel_path);
                let dst_desc = extract_descendants(map, dst);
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
                insert_descendants(map, rel_path, dst_desc)?;
                insert_descendants(map, dst, src_desc)?;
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
                let moved_desc = extract_descendants(map, dst);
                map.remove(dst);
                let _ = extract_descendants(map, rel_path);
                map.remove(rel_path);
                insert_descendants(map, rel_path, moved_desc)?;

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
        OpKind::Restore | OpKind::Merge => {
            if let Some(deltas) = meta.and_then(|m| m.tree_deltas(op)) {
                for delta in deltas {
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

fn extract_descendants(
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

fn insert_descendants(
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
