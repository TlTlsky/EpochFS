//! Compare the revision and file states shown to the user with those held for execution.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::json;

use crate::model::{
    BranchId, ConflictRecord, ContentHash, RelPath, Result, Seq, TreeDeltaEntry, TreeItemSnapshot,
};
use crate::wal_meta::MetaDb;

use super::restore::snapshot_of;
use super::{RevisionSpec, RevisionTarget, TreeEntry, matches_path_filter, resolve_db_revision};

/// A rejected execution is an ordinary conflict, leaving the live engine writable.
pub const PREVIEW_STALE: &str = "PREVIEW_STALE";

pub struct ConflictPreview {
    pub current: Option<TreeItemSnapshot>,
    pub token: String,
}

pub fn conflict_preview(db: &MetaDb, rec: &ConflictRecord) -> Result<ConflictPreview> {
    db.read_consistently(|db| {
        let entry = |path: &RelPath| {
            db.get_tree_entry(&rec.branch_id, path)
                .map(|e| e.as_ref().map(snapshot_of))
        };
        let current = entry(&rec.rel_path)?;
        let sidecar = rec.sidecar_path.as_ref().map(entry).transpose()?.flatten();
        let identity = json!(["conflict", rec, current, sidecar]);
        Ok(ConflictPreview {
            current,
            token: ContentHash::of(identity.to_string().as_bytes()).to_hex(),
        })
    })
}

pub struct RestorePreview {
    pub files: Vec<TreeDeltaEntry>,
    pub token: String,
}

/// Compare with disk for offline previews, or with the flushed tree for a mounted branch.
/// This reads metadata only for committed revisions: no patch generation inside the write barrier.
pub fn restore_preview(
    db: &MetaDb,
    branch: &BranchId,
    spec: &RevisionSpec,
    paths: &[RelPath],
    work_dir: Option<&Path>,
) -> Result<RestorePreview> {
    let work = work_dir
        .map(|dir| {
            crate::fsutil::with_readable_dirs(dir, || super::diff::read_work_tree(dir, branch))
        })
        .transpose()?;
    db.read_consistently(|db| {
        let (target, seq, entries) = resolve_db_revision(db, branch, spec)?;
        let current = match work {
            Some(work) => work,
            None => db.list_tree_entries(branch)?,
        };
        restore_from_trees(branch, spec, paths, &current, &target, seq, &entries)
    })
}

pub(super) fn restore_from_trees(
    branch: &BranchId,
    spec: &RevisionSpec,
    paths: &[RelPath],
    current: &[TreeEntry],
    target: &BranchId,
    seq: Seq,
    entries: &[TreeEntry],
) -> Result<RestorePreview> {
    // Bind a checkpoint name to its resolved branch (it can shadow an ancestor's checkpoint).
    let revision = match &spec.target {
        RevisionTarget::Checkpoint(name) => json!(["cp", name, target, seq]),
        RevisionTarget::Head => json!(["head", target, seq]),
        RevisionTarget::Seq(_) => json!(["seq", target, seq]),
        RevisionTarget::Work => unreachable!("a restore requires a committed revision"),
    };
    // A write elsewhere must not invalidate a single-file preview. Include additions and deletions,
    // even when a path had no changes at all at preview time.
    let mut pairs = BTreeMap::<_, (Option<_>, Option<_>)>::new();
    for e in current
        .iter()
        .filter(|e| matches_path_filter(&e.rel_path, paths))
    {
        pairs.entry(&e.rel_path).or_default().0 = Some(e);
    }
    for e in entries
        .iter()
        .filter(|e| matches_path_filter(&e.rel_path, paths))
    {
        pairs.entry(&e.rel_path).or_default().1 = Some(e);
    }
    let files: Vec<TreeDeltaEntry> = pairs
        .into_iter()
        .filter_map(|(path, (before, after))| {
            let before = before.map(snapshot_of);
            let after = after.map(snapshot_of);
            (before != after).then(|| TreeDeltaEntry {
                rel_path: path.clone(),
                before,
                after,
            })
        })
        .collect();
    let chosen: BTreeSet<_> = paths.iter().collect();
    let identity = serde_json::to_vec(&("restore", branch, revision, chosen, &files))?;
    Ok(RestorePreview {
        token: ContentHash::of(&identity).to_hex(),
        files,
    })
}
