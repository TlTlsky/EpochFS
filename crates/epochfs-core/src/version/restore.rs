//! Restoring a branch, or selected paths, to an earlier revision.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::{PathRoute, PathRouter};
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, EpochError, EventMeta, EvidenceSource, FileKind, FileState, InodeId, OpKind,
    RelPath, RestoreEventMeta, RestoreReport, Result, SessionId, ToolContext, TreeDeltaEntry,
    TreeItemSnapshot, TrustLevel, WorkspaceEvent,
};
use crate::security_gc::redact::redact_str;
use crate::wal_meta::{Journal, RestoreIntent};

use super::availability::verify_cas_for_entries;
use super::materialize::{ancestor_rel_paths, materialize_tree};
use super::{
    RevisionSpec, RevisionTarget, TreeEntry, default_tool, matches_path_filter, resolve_db_revision,
};

/// Options for restoring or rolling back a branch's working tree to a target revision.
#[derive(Debug, Clone, Default)]
pub struct RestoreOptions {
    pub rev: String,
    pub paths: Vec<RelPath>,
    pub force: bool,
    pub is_rollback: bool,
    pub actor_id: Option<ActorId>,
    pub session_id: Option<SessionId>,
    pub tool: Option<ToolContext>,
    pub trust_level: Option<TrustLevel>,
    pub evidence: Option<EvidenceSource>,
}

/// Restores (or rolls back) `work_dir` on `branch_id` using an already-open [`Journal`].
///
/// Performs pre-flight `.git/index.lock` / `.git/HEAD.lock` checks and full CAS object verification
/// before writing WAL `Prepare` or touching `work_dir`, guaranteeing zero side effects on failure.
pub fn restore_with_journal(
    journal: &mut Journal,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
    opts: &RestoreOptions,
) -> Result<RestoreReport> {
    let spec = RevisionSpec::parse(&opts.rev)?;
    if spec.target == RevisionTarget::Work {
        return Err(EpochError::InvalidArgument(
            "cannot restore working tree to @work".into(),
        ));
    }

    check_git_locks(work_dir)?;

    let (_, target_seq, target_all) = resolve_db_revision(journal.db(), branch_id, &spec)?;
    let current_all = journal.db().list_tree_entries(branch_id)?;

    let mut target_map: BTreeMap<RelPath, TreeEntry> = BTreeMap::new();
    for entry in &target_all {
        if matches_path_filter(&entry.rel_path, &opts.paths) {
            target_map.insert(entry.rel_path.clone(), entry.clone());
        }
    }
    if !opts.paths.is_empty() {
        let all_target_by_path: BTreeMap<RelPath, TreeEntry> = target_all
            .iter()
            .map(|e| (e.rel_path.clone(), e.clone()))
            .collect();
        let all_current_by_path: BTreeMap<RelPath, TreeEntry> = current_all
            .iter()
            .map(|e| (e.rel_path.clone(), e.clone()))
            .collect();
        let missing_parents: Vec<TreeEntry> = target_map
            .keys()
            .flat_map(ancestor_rel_paths)
            .filter_map(|anc| {
                if !target_map.contains_key(&anc)
                    && !all_current_by_path.contains_key(&anc)
                    && let Some(dir_entry) = all_target_by_path.get(&anc)
                    && dir_entry.kind == FileKind::Dir
                {
                    return Some(dir_entry.clone());
                }
                None
            })
            .collect();
        for dir_entry in missing_parents {
            target_map.insert(dir_entry.rel_path.clone(), dir_entry);
        }
    }

    let mut current_map: BTreeMap<RelPath, TreeEntry> = BTreeMap::new();
    for entry in &current_all {
        if target_map.contains_key(&entry.rel_path)
            || matches_path_filter(&entry.rel_path, &opts.paths)
        {
            current_map.insert(entry.rel_path.clone(), entry.clone());
        }
    }

    let tombstones = journal.db().tombstoned_hash_set()?;
    let tombstoned_paths: HashSet<RelPath> = target_map
        .iter()
        .filter_map(|(path, entry)| {
            if matches!(entry.kind, FileKind::File | FileKind::Symlink)
                && entry
                    .content_hash
                    .is_some_and(|h| !cas.contains(&h) && tombstones.contains(&h))
            {
                Some(path.clone())
            } else {
                None
            }
        })
        .collect();
    for path in &tombstoned_paths {
        target_map.remove(path);
    }
    if !tombstoned_paths.is_empty() {
        eprintln!(
            "warning: skipping {} purged/tombstoned path(s) while restoring '{}'",
            tombstoned_paths.len(),
            opts.rev
        );
    }

    let target_list: Vec<TreeEntry> = target_map.values().cloned().collect();
    verify_cas_for_entries(cas, &target_list)?;

    let mut deltas = Vec::new();
    let mut restored_files = 0u64;
    let mut deleted_files = 0u64;
    let mut all_paths: Vec<RelPath> = current_map
        .keys()
        .chain(target_map.keys())
        .cloned()
        .collect();
    all_paths.sort();
    all_paths.dedup();

    for rel_path in all_paths {
        if tombstoned_paths.contains(&rel_path) {
            continue;
        }
        match router.route(&rel_path) {
            PathRoute::GitProtected | PathRoute::Bypassed { .. } => continue,
            PathRoute::Tracked => {}
        }
        let before = current_map.get(&rel_path).map(snapshot_of);
        let after = target_map.get(&rel_path).map(snapshot_of);
        if before != after {
            if after.as_ref().is_some_and(|a| a.kind != FileKind::Dir) {
                restored_files += 1;
            } else if after.is_none() && before.as_ref().is_some_and(|b| b.kind != FileKind::Dir) {
                deleted_files += 1;
            }
            deltas.push(TreeDeltaEntry {
                rel_path,
                before,
                after,
            });
        }
    }

    let intent = RestoreIntent {
        branch_id: branch_id.clone(),
        target_rev: opts.rev.clone(),
        target_seq,
        paths: opts.paths.clone(),
    };

    let mut skipped_git = false;
    let mut skipped_bypass = false;
    let receipt = journal.commit_restore_with_prepare(&intent, |_db, audit_seq| {
        let mat = materialize_tree(
            work_dir,
            cas,
            router,
            &target_list,
            &opts.paths,
            &tombstoned_paths,
        )?;
        skipped_git = mat.skipped_git;
        skipped_bypass = mat.skipped_bypass;

        let verb = if opts.is_rollback {
            "rollback"
        } else {
            "restore"
        };
        let audit_reason = if tombstoned_paths.is_empty() {
            format!("{verb} {}", opts.rev)
        } else {
            format!(
                "{verb} {} (skipped_tombstoned={})",
                opts.rev,
                tombstoned_paths.len()
            )
        };
        Ok(WorkspaceEvent {
            seq: audit_seq,
            tx_id: 0,
            timestamp_ns: fsutil::now_unix_ns(),
            actor_id: opts
                .actor_id
                .clone()
                .unwrap_or_else(|| ActorId::new("system:epochfs")),
            session_id: opts
                .session_id
                .clone()
                .unwrap_or_else(|| SessionId::new("restore")),
            tool: opts.tool.clone().unwrap_or_else(|| default_tool(verb)),
            trust_level: opts.trust_level.unwrap_or(TrustLevel::L3),
            evidence: opts.evidence.unwrap_or(EvidenceSource::MountView),
            op: OpKind::Restore,
            branch_id: branch_id.clone(),
            rel_path: RelPath::root(),
            dst_path: None,
            inode_id: InodeId(0),
            before_state: FileState::default(),
            after_state: FileState::default(),
            meta: EventMeta {
                coalesced_count: 1,
                audit_reason: Some(redact_str(&audit_reason)),
                restore: Some(RestoreEventMeta {
                    target_rev: opts.rev.clone(),
                    target_seq,
                    paths: opts.paths.clone(),
                    restored_files,
                    deleted_files,
                    deltas,
                }),
                ..EventMeta::default()
            },
        })
    })?;

    Ok(RestoreReport {
        branch_id: branch_id.clone(),
        target_rev: opts.rev.clone(),
        target_seq,
        audit_seq: receipt.seqs[0],
        restored_files,
        deleted_files,
        skipped_git,
        skipped_bypass,
        detached_handles: 0,
    })
}

/// Opens the branch journal, CAS, and router, and restores `work_dir` on `branch_id`.
pub fn restore_workspace(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    opts: &RestoreOptions,
) -> Result<RestoreReport> {
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let (mut journal, _) = Journal::open_for_branch(state_dir, branch_id)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    let router = PathRouter::load(work_dir)?;
    restore_with_journal(&mut journal, work_dir, branch_id, &cas, &router, opts)
}

fn check_git_locks(work_dir: &Path) -> Result<()> {
    let Some(dirs) = crate::git_bridge::resolve_git_dirs(work_dir) else {
        return Ok(());
    };
    for name in ["index.lock", "HEAD.lock"] {
        let lock_path = dirs.git_dir.join(name);
        match fs::symlink_metadata(&lock_path) {
            Ok(_) => {
                return Err(EpochError::Conflict(format!(
                    "git lock present at '{}'; aborting restore",
                    lock_path.display()
                )));
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(EpochError::Io(e)),
        }
    }
    Ok(())
}

fn snapshot_of(entry: &TreeEntry) -> TreeItemSnapshot {
    TreeItemSnapshot {
        kind: entry.kind,
        mode: entry.mode,
        size: entry.size,
        content_hash: entry.content_hash,
    }
}
