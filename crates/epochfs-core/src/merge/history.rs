//! What the recorded events say about versions, trees and moved files.

use std::collections::{BTreeMap, BTreeSet};

use crate::model::{
    BranchId, ContentHash, EpochError, OpKind, RelPath, RestoreEventMeta, Result, Seq,
    TreeItemSnapshot, WorkspaceEvent,
};
use crate::version::{HistoryFilterExt, TreeEntry};
use crate::wal_meta::{MetaDb, tree_root_of_entries};

use super::lineage::{Leg, Lineage, MergeParent, Turn, Version};
use super::renames::{PathStep, track_renames};
use super::tree::{Renames, Tree};

/// The structural events of a workspace.
pub(super) struct History {
    pub(super) lineage: Lineage,
    /// What each restore of single paths put back, by its version.
    partial_restores: BTreeMap<Version, Vec<RelPath>>,
}

impl History {
    pub(super) fn load(db: &MetaDb) -> Result<Self> {
        let mut events = Vec::new();
        for op in [OpKind::Fork, OpKind::Restore, OpKind::Merge] {
            events.extend(db.query_history_ext(&HistoryFilterExt {
                op: Some(op),
                limit: usize::MAX,
                ..HistoryFilterExt::default()
            })?);
        }
        events.sort_by_key(|ev| ev.seq);
        let parents: BTreeMap<BranchId, (Seq, Version)> = events
            .iter()
            .filter_map(|ev| {
                let fork = ev.meta.fork.as_ref()?;
                let parent = version(&fork.parent_branch, fork.parent_seq);
                Some((ev.branch_id.clone(), (ev.seq, parent)))
            })
            .collect();

        let mut lineage = Lineage::default();
        let mut partial_restores = BTreeMap::new();
        for ev in &events {
            let at = version(&ev.branch_id, ev.seq);
            if let Some(restore) = &ev.meta.restore {
                if is_partial(ev, restore) {
                    lineage.add_partial_restore(at.clone());
                    let paths = restore.deltas.iter().map(|d| d.rel_path.clone()).collect();
                    partial_restores.insert(at, paths);
                    continue;
                }
                let branch = restore.target_branch.as_ref().unwrap_or(&ev.branch_id);
                let to = owner(&parents, version(branch, restore.target_seq));
                lineage.add(at, Turn::Restore { to })?;
            } else if let Some(fork) = &ev.meta.fork {
                let parent = owner(&parents, version(&fork.parent_branch, fork.parent_seq));
                lineage.add(at, Turn::Fork { parent })?;
            } else if let Some(merge) = &ev.meta.merge {
                let source = version(&merge.source_branch, merge.source_seq);
                lineage.add(at, Turn::Merge { source })?;
            }
        }
        Ok(Self {
            lineage,
            partial_restores,
        })
    }

    pub(super) fn paths_restored_at(&self, at: &Version) -> &[RelPath] {
        self.partial_restores.get(at).map_or(&[], Vec::as_slice)
    }

    /// Where the entries of `base` went on the way to `end`.
    pub(super) fn renames(
        &self,
        db: &MetaDb,
        base: &Tree,
        from: &Version,
        end: &Tree,
        to: &Version,
    ) -> Result<Renames> {
        let mut steps = Vec::new();
        for leg in self.lineage.route(from, to)? {
            match leg {
                Leg::Events {
                    branch,
                    after,
                    through,
                } => {
                    for ev in events_between(db, &branch, after, through)? {
                        path_steps(&ev, &mut steps);
                    }
                }
                Leg::Merge { at, from } => {
                    let found = events_between(db, &at.branch, at.seq - 1, at.seq)?;
                    let merge = found.first().and_then(|ev| ev.meta.merge.as_ref());
                    let Some(merge) = merge else { continue };
                    let moves = merge.moves.iter().filter_map(|m| {
                        let before = match from {
                            MergeParent::Source => m.source_path.as_ref(),
                            MergeParent::Target => m.target_path.as_ref(),
                        };
                        Some((before?.clone(), m.result_path.clone()))
                    });
                    let moves: Vec<_> = moves.collect();
                    if from == MergeParent::Target {
                        let kept: BTreeSet<&RelPath> = moves.iter().map(|(old, _)| old).collect();
                        steps.extend(
                            merge
                                .deltas
                                .iter()
                                .filter(|d| d.after.is_none() && !kept.contains(&d.rel_path))
                                .map(|d| PathStep::Remove {
                                    path: d.rel_path.clone(),
                                }),
                        );
                    }
                    steps.push(PathStep::Moves(moves));
                }
            }
        }
        Ok(track_renames(base, &steps, end))
    }
}

pub(super) fn version(branch: &BranchId, seq: Seq) -> Version {
    Version {
        branch: branch.clone(),
        seq,
    }
}

/// The latest version of `branch`, or `None` if there is no such branch.
pub(super) fn head(db: &MetaDb, branch: &BranchId) -> Result<Option<Version>> {
    let seq = match (db.max_seq_for_branch(branch)?, db.get_branch(branch)?) {
        (Some(seq), _) => seq,
        (None, Some(record)) => record.fork_event_seq,
        (None, None) => return Ok(None),
    };
    Ok(Some(version(branch, seq)))
}

pub(super) fn tree_at(db: &MetaDb, at: &Version) -> Result<Tree> {
    Ok(as_tree(db.reconstruct_tree_at_seq(&at.branch, at.seq)?))
}

pub(super) fn as_tree(entries: Vec<TreeEntry>) -> Tree {
    entries
        .into_iter()
        .map(|e| {
            let item = TreeItemSnapshot {
                kind: e.kind,
                mode: e.mode,
                size: e.size,
                content_hash: e.content_hash,
            };
            (e.rel_path, item)
        })
        .collect()
}

pub(super) fn as_entries(tree: &Tree, branch: &BranchId) -> Vec<TreeEntry> {
    tree.iter()
        .map(|(path, item)| TreeEntry {
            branch_id: branch.clone(),
            rel_path: path.clone(),
            kind: item.kind,
            mode: item.mode,
            size: item.size,
            content_hash: item.content_hash,
            updated_seq: 0,
        })
        .collect()
}

pub(super) fn root_of(tree: &Tree) -> ContentHash {
    tree_root_of_entries(&as_entries(tree, &BranchId::new("main")))
}

pub(super) fn events_between(
    db: &MetaDb,
    branch: &BranchId,
    after: Seq,
    through: Seq,
) -> Result<Vec<WorkspaceEvent>> {
    if after >= through {
        return Ok(Vec::new());
    }
    let mut events = db.query_history_ext(&HistoryFilterExt {
        branch: Some(branch.as_str().to_owned()),
        since_seq: Some(after + 1),
        until_seq: Some(through),
        limit: usize::MAX,
        ..HistoryFilterExt::default()
    })?;
    events.reverse();
    Ok(events)
}

fn is_partial(ev: &WorkspaceEvent, restore: &RestoreEventMeta) -> bool {
    // Events written before `skipped_paths` existed only mention skipped content in the reason.
    let skipped = |reason: &String| reason.contains("(skipped_tombstoned=");
    !restore.paths.is_empty()
        || !restore.skipped_paths.is_empty()
        || ev.meta.audit_reason.as_ref().is_some_and(skipped)
}

/// `S@seq:n` with `n` before `S` was forked means a version of an ancestor.
fn owner(parents: &BTreeMap<BranchId, (Seq, Version)>, mut at: Version) -> Version {
    while let Some((forked, parent)) = parents.get(&at.branch)
        && at.seq < *forked
    {
        at = version(&parent.branch, at.seq.min(parent.seq));
    }
    at
}

fn path_steps(ev: &WorkspaceEvent, steps: &mut Vec<PathStep>) {
    match (ev.op, &ev.dst_path) {
        (OpKind::Rename, Some(dst)) => {
            let (from, to) = (ev.rel_path.clone(), dst.clone());
            steps.push(
                if ev.meta.audit_reason.as_deref() == Some("rename_exchange") {
                    PathStep::Exchange { a: from, b: to }
                } else {
                    PathStep::Rename { from, to }
                },
            );
        }
        (OpKind::Unlink | OpKind::Rmdir, _) => steps.push(PathStep::Remove {
            path: ev.rel_path.clone(),
        }),
        (OpKind::Restore, _) => {
            let deltas = ev.meta.tree_deltas(ev.op).unwrap_or_default();
            let gone = deltas.iter().filter(|d| d.after.is_none());
            steps.extend(gone.map(|d| PathStep::Remove {
                path: d.rel_path.clone(),
            }));
        }
        _ => {}
    }
}

/// Fails for a branch that does not exist.
pub(super) fn require_head(db: &MetaDb, branch: &BranchId) -> Result<Version> {
    head(db, branch)?.ok_or_else(|| EpochError::NotFound(format!("branch '{branch}' not found")))
}
