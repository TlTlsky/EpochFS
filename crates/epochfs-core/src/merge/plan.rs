//! Working out a merge from the recorded history, without changing anything.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use crate::cas::CasStore;
use crate::coalesce::{PathRoute, PathRouter};
use crate::model::{
    BranchId, ConflictStatusFilter, ContentHash, EpochError, FileKind, MERGE_META_VERSION,
    MergeAlert, MergeEventMeta, ReadsetCoverage, RelPath, Result,
};
use crate::wal_meta::{FormatVersion, MetaDb};

use super::STRATEGY_VERSION;
use super::alerts::{AlertReport, name_alerts};
use super::evidence::{self, StaleRead};
use super::history::{History, as_tree, require_head, root_of, tree_at};
use super::lineage::{BaseError, Version};
use super::tree::{Content, MergeOptions, Notice, Sides, Tree, TreeMerge, deltas, merge_trees};

/// What to merge, and how.
#[derive(Debug, Clone)]
pub struct MergeRequest {
    pub source: BranchId,
    pub target: BranchId,
    pub options: MergeOptions,
    /// Merge even if that brings back changes that the target dropped by a restore.
    pub allow_reintroduce: bool,
}

/// Why a merge is not possible, apart from conflicts between files.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum Refusal {
    NeedsV3,
    SameBranch,
    /// Several merge bases, none of which contains the others.
    CrissCross {
        bases: Vec<Version>,
    },
    Unrelated,
    /// The source still has conflict files that nobody has settled.
    OpenConflictsInSource {
        paths: Vec<RelPath>,
    },
    /// The target dropped these changes by a restore, and the merge would bring them back.
    Reintroduces {
        paths: Vec<RelPath>,
    },
    /// Files of the source are open and have unsaved changes.
    OpenFilesInSource {
        paths: Vec<RelPath>,
    },
    /// Something about the target on disk stands in the way.
    TargetNotReady {
        reason: String,
    },
    TestRequired,
    /// The caller asked for one particular plan, see [`MergePlan::token`], and a branch has moved
    /// on since.
    PlanChanged,
}

/// A merge that has been worked out.
#[derive(Debug, Clone)]
pub struct MergePlan {
    pub source: Version,
    pub target: Version,
    pub base: Version,
    pub base_root: ContentHash,
    pub source_root: ContentHash,
    pub target_root: ContentHash,
    pub result_root: ContentHash,
    pub outcome: TreeMerge,
    pub alerts: AlertReport,
    /// Sessions that wrote on one side after reading a version that the other side has changed.
    pub stale_reads: Vec<StaleRead>,
    pub readset_coverage: ReadsetCoverage,
    /// Paths that the target dropped by a restore and that come back with this merge.
    pub reintroduced: Vec<RelPath>,
    /// Paths that the target put back one by one after an earlier merge of the same source. This
    /// merge does not bring them in again.
    pub not_brought_back: Vec<RelPath>,
    /// Directories that the source deleted but that hold ignored files here.
    pub kept_dirs: Vec<RelPath>,
}

#[derive(Debug)]
pub enum Planned {
    /// The target already has everything.
    UpToDate {
        source: Version,
        target: Version,
    },
    Refused(Refusal),
    Ready(Box<MergePlan>),
}

/// [`Content`] backed by the object store. Every read is checked against its hash.
pub(super) struct Stored<'a> {
    pub(super) cas: &'a CasStore,
    pub(super) db: &'a MetaDb,
}

impl Content for Stored<'_> {
    fn read(&self, hash: &ContentHash) -> std::result::Result<Vec<u8>, String> {
        self.check(hash)?;
        let data = self
            .cas
            .get(hash)
            .map_err(|e| format!("cannot be read: {e}"))?;
        if ContentHash::of(&data) != *hash {
            return Err("the stored content is damaged".into());
        }
        Ok(data)
    }

    fn check(&self, hash: &ContentHash) -> std::result::Result<(), String> {
        if self.cas.contains(hash) {
            Ok(())
        } else if self.db.is_tombstoned(hash).unwrap_or(false) {
            Err("its content was removed by gc or purge".into())
        } else {
            Err(
                "its content is not in the store (files above the size limit are never stored)"
                    .into(),
            )
        }
    }
}

/// Works out the merge of the current heads.
///
/// `db` should be inside a read transaction, so that all queries see the same state. `work_dir` is
/// the directory of the target; it is only looked at to find ignored files in deleted directories.
pub fn plan_merge(
    db: &MetaDb,
    cas: &CasStore,
    work_dir: &Path,
    router: &PathRouter,
    request: &MergeRequest,
) -> Result<Planned> {
    if db.format()? != FormatVersion::V3 {
        return Ok(Planned::Refused(Refusal::NeedsV3));
    }
    if request.source == request.target {
        return Ok(Planned::Refused(Refusal::SameBranch));
    }
    let source = require_head(db, &request.source)?;
    let target = require_head(db, &request.target)?;
    let open = db.list_conflicts(Some(&request.source), ConflictStatusFilter::Open, None)?;
    if !open.is_empty() {
        let paths: BTreeSet<RelPath> = open.into_iter().map(|c| c.rel_path).collect();
        return Ok(Planned::Refused(Refusal::OpenConflictsInSource {
            paths: paths.into_iter().collect(),
        }));
    }

    let history = History::load(db)?;
    let found = match history.lineage.merge_base(&source, &target)? {
        Ok(found) => found,
        Err(BaseError::CrissCross(bases)) => {
            return Ok(Planned::Refused(Refusal::CrissCross { bases }));
        }
        Err(BaseError::Unrelated) => return Ok(Planned::Refused(Refusal::Unrelated)),
    };
    if found.up_to_date {
        return Ok(Planned::UpToDate { source, target });
    }

    let base_tree = tree_at(db, &found.base)?;
    let source_tree = as_tree(db.list_tree_entries(&request.source)?);
    let target_tree = as_tree(db.list_tree_entries(&request.target)?);
    let source_root = root_of(&source_tree);
    let base_root = root_of(&base_tree);
    if source_root == base_root {
        // The source has events, but all in all it changed nothing.
        return Ok(Planned::UpToDate { source, target });
    }
    let source_renames = history.renames(db, &base_tree, &found.base, &source_tree, &source)?;
    let target_renames = history.renames(db, &base_tree, &found.base, &target_tree, &target)?;
    let sides = Sides {
        base: &base_tree,
        source: &source_tree,
        target: &target_tree,
        source_renames: &source_renames,
        target_renames: &target_renames,
    };
    let content = Stored { cas, db };
    let mut outcome = merge_trees(sides, &content, &request.options);
    let kept_dirs = keep_dirs_with_ignored_files(work_dir, router, &target_tree, &mut outcome)?;

    let mut reintroduced = BTreeSet::new();
    for dropped in &found.withdrawn {
        let then = tree_at(db, dropped)?;
        reintroduced.extend(
            outcome
                .deltas
                .iter()
                .map(|d| &d.rel_path)
                .filter(|path| then.get(*path) != base_tree.get(*path))
                .cloned(),
        );
    }
    let reintroduced: Vec<RelPath> = reintroduced.into_iter().collect();
    if !reintroduced.is_empty() && !request.allow_reintroduce {
        return Ok(Planned::Refused(Refusal::Reintroduces {
            paths: reintroduced,
        }));
    }
    let mut not_brought_back = BTreeSet::new();
    for at in history
        .lineage
        .partial_restores_since_merge(&found.base, &target)?
    {
        not_brought_back.extend(
            history
                .paths_restored_at(at)
                .iter()
                .filter(|path| source_tree.get(*path) != outcome.result.get(*path))
                .cloned(),
        );
    }

    let alerts = name_alerts(sides, &content);
    let evidence = evidence::collect(db, &history, &found.base, &source, &target, sides)?;
    Ok(Planned::Ready(Box::new(MergePlan {
        base_root,
        source_root,
        target_root: root_of(&target_tree),
        result_root: root_of(&outcome.result),
        source,
        target,
        base: found.base,
        outcome,
        alerts,
        stale_reads: evidence.stale_reads,
        readset_coverage: evidence.coverage,
        reintroduced,
        not_brought_back: not_brought_back.into_iter().collect(),
        kept_dirs,
    })))
}

/// Puts directories back into the result that cannot be removed, because files that EpochFS does
/// not track are in them.
fn keep_dirs_with_ignored_files(
    work_dir: &Path,
    router: &PathRouter,
    target: &Tree,
    outcome: &mut TreeMerge,
) -> Result<Vec<RelPath>> {
    if !outcome.conflicts.is_empty() {
        return Ok(Vec::new());
    }
    let mut kept = Vec::new();
    // Children first, so that a kept directory also keeps its parents.
    for delta in outcome.deltas.iter().rev() {
        let was_dir = |item: &crate::model::TreeItemSnapshot| item.kind == FileKind::Dir;
        if !delta.before.as_ref().is_some_and(was_dir) || delta.after.is_some() {
            continue;
        }
        let path = &delta.rel_path;
        let prefix = format!("{path}/");
        let holds_kept = kept
            .iter()
            .any(|k: &RelPath| k.as_str().starts_with(&prefix));
        if holds_kept || has_ignored_child(&work_dir.join(path.as_str()), path, router)? {
            if let Some(item) = target.get(path) {
                outcome.result.insert(path.clone(), item.clone());
            }
            kept.push(path.clone());
        }
    }
    if !kept.is_empty() {
        outcome.deltas = deltas(target, &outcome.result);
        kept.reverse();
    }
    Ok(kept)
}

fn has_ignored_child(dir: &Path, rel: &RelPath, router: &PathRouter) -> Result<bool> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        // Whether the directory is as recorded is checked before the merge is applied.
        Err(_) => return Ok(false),
    };
    for entry in entries {
        let name = entry?.file_name();
        let child = name
            .to_str()
            .and_then(|n| RelPath::new(&format!("{rel}/{n}")).ok());
        if child.is_some_and(|c| !matches!(router.route(&c), PathRoute::Tracked)) {
            return Ok(true);
        }
    }
    Ok(false)
}

impl MergePlan {
    /// The record of this merge for the event log.
    pub(super) fn event_meta(&self, merge_id: &str) -> MergeEventMeta {
        MergeEventMeta {
            version: MERGE_META_VERSION,
            merge_id: merge_id.to_owned(),
            source_branch: self.source.branch.clone(),
            source_seq: self.source.seq,
            target_seq: self.target.seq,
            base_branch: self.base.branch.clone(),
            base_seq: self.base.seq,
            base_root: self.base_root,
            source_root: self.source_root,
            target_root: self.target_root,
            result_root: self.result_root,
            strategy_version: STRATEGY_VERSION,
            text_merged: self.outcome.text_merged.clone(),
            resolved: self.outcome.resolved.clone(),
            test: None,
            alerts: self
                .alerts
                .alerts
                .iter()
                .map(|a| MergeAlert {
                    name: a.name.clone(),
                    removed_by_source: a.removed_by_source,
                    removed_in: a.removed_in.clone(),
                    used_in: a.used_in.clone(),
                })
                .collect(),
            readset_coverage: self.readset_coverage,
            moves: self.outcome.moves.clone(),
            deltas: self.outcome.deltas.clone(),
        }
    }

    /// Identifies what this merge would do: the versions it starts from, every change, and the
    /// warnings. A front end that lets the user confirm a plan passes this back as
    /// [`RunOptions::expected_plan`](super::run::RunOptions::expected_plan).
    ///
    /// Read records are left out. They change whenever somebody reads a file, without any effect on
    /// the merge.
    pub fn token(&self) -> Result<String> {
        let record = MergeEventMeta {
            readset_coverage: ReadsetCoverage::Unknown,
            ..self.event_meta("")
        };
        let identity = serde_json::to_vec(&(
            "epochfs-merge-plan",
            record,
            &self.alerts,
            &self.outcome.notices,
            &self.reintroduced,
            &self.not_brought_back,
            &self.kept_dirs,
        ))?;
        Ok(ContentHash::of(&identity).to_hex())
    }

    /// `--resolve` decisions that did not apply to anything. They must not be ignored silently.
    pub fn unapplied_resolutions(&self) -> Vec<&RelPath> {
        self.outcome
            .notices
            .iter()
            .filter_map(|n| match n {
                Notice::StaleResolution { path } | Notice::UnusedResolution { path } => Some(path),
                _ => None,
            })
            .collect()
    }
}

/// Fails if the branch does not exist, with the message the user should see.
pub(super) fn check_branches(db: &MetaDb, request: &MergeRequest) -> Result<()> {
    for branch in [&request.source, &request.target] {
        if db.get_branch(branch)?.is_none() {
            return Err(EpochError::NotFound(format!("branch '{branch}' not found")));
        }
    }
    Ok(())
}
