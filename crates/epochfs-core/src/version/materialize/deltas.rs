//! Applying a merge to a work directory.
//!
//! Unlike a restore, which converges the whole directory, this touches only the paths named in the
//! deltas. Everything else on disk stays as it is, including changes made around the mount that no
//! event records.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::cas::CasStore;
use crate::model::{BranchId, TreeItemSnapshot};
use crate::model::{ContentHash, EpochError, FileKind, RelPath, Result, TreeDeltaEntry};
use crate::staging::{is_internal_promote_name, metadata_mode};
use crate::version::TreeEntry;
use crate::version::availability::verified_content_availability;
use crate::version::mutation::MutationLog;
use crate::{failpoint, fsutil};

use super::{
    ancestor_rel_paths, converge_file_mode, ensure_dir_writable_temporarily, promote,
    promote_symlink, stage_file, symlink_target_hash,
};

/// A path of the work directory that does not hold what the deltas say it does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Mismatch {
    pub(crate) path: RelPath,
    pub(crate) reason: String,
}

/// Work-directory changes that were made and can still be taken back.
pub(crate) struct AppliedDeltas(MutationLog);

impl AppliedDeltas {
    /// Drops the kept originals. To be called once the change is committed.
    pub(crate) fn finish(self) {
        self.0.finish();
    }

    pub(crate) fn rollback(self) -> Result<()> {
        self.0.rollback()
    }
}

/// Why [`apply_deltas`] gave up.
#[derive(Debug)]
pub(crate) enum ApplyError {
    /// The work directory is as it was.
    RolledBack(EpochError),
    /// The work directory is in between and has to be converged by recovery.
    Diverged(EpochError),
}

/// Compares the work directory with the `before` side of `deltas`. Changes nothing.
pub(crate) fn find_mismatches(work_dir: &Path, deltas: &[TreeDeltaEntry]) -> Vec<Mismatch> {
    let changed: BTreeMap<&RelPath, &TreeDeltaEntry> =
        deltas.iter().map(|d| (&d.rel_path, d)).collect();
    let mut found = Vec::new();
    let mut parents_seen = HashSet::new();
    for delta in deltas {
        for parent in ancestor_rel_paths(&delta.rel_path) {
            if changed.contains_key(&parent) || !parents_seen.insert(parent.clone()) {
                continue;
            }
            if !fsutil::is_real_dir(&work_dir.join(parent.as_str())).unwrap_or(false) {
                found.push(Mismatch {
                    path: parent,
                    reason: "is not a directory".into(),
                });
            }
        }
        let abs = work_dir.join(delta.rel_path.as_str());
        if let Err(reason) = holds(&abs, delta.before.as_ref()) {
            found.push(Mismatch {
                path: delta.rel_path.clone(),
                reason,
            });
        } else if loses_dir(delta)
            && let Err((path, reason)) = only_expected_children(&abs, &delta.rel_path, &changed)
        {
            found.push(Mismatch { path, reason });
        }
    }
    found
}

/// Contents needed to undo or redo `deltas` that cannot be read back from CAS, with the reason.
pub(crate) fn unavailable_contents(
    cas: &CasStore,
    tombstones: &HashSet<ContentHash>,
    branch: &BranchId,
    deltas: &[TreeDeltaEntry],
) -> Vec<Mismatch> {
    let mut found = Vec::new();
    for delta in deltas {
        for item in [&delta.before, &delta.after].into_iter().flatten() {
            let entry = TreeEntry {
                branch_id: branch.clone(),
                rel_path: delta.rel_path.clone(),
                kind: item.kind,
                mode: item.mode,
                size: item.size,
                content_hash: item.content_hash,
                updated_seq: 0,
            };
            let state = verified_content_availability(cas, tombstones, &entry);
            if !state.is_retrievable() {
                found.push(Mismatch {
                    path: delta.rel_path.clone(),
                    reason: state.reason().into(),
                });
            }
        }
    }
    found
}

/// Turns the `before` side of `deltas` into the `after` side. The deltas must be ordered by path.
///
/// Every replaced or removed file is kept and compared with `before` once more after it has been
/// taken out of its place, so a write that slipped in after [`find_mismatches`] is put back and
/// reported instead of being lost.
pub(crate) fn apply_deltas(
    work_dir: &Path,
    cas: &CasStore,
    deltas: &[TreeDeltaEntry],
) -> std::result::Result<AppliedDeltas, ApplyError> {
    let mut log = MutationLog::reversible();
    match apply(work_dir, cas, deltas, &mut log) {
        Ok(()) => Ok(AppliedDeltas(log)),
        Err(err) => match log.rollback() {
            Ok(()) => Err(ApplyError::RolledBack(err)),
            Err(undo) => Err(ApplyError::Diverged(EpochError::Storage(format!(
                "{err}; the changes could not be taken back either: {undo}"
            )))),
        },
    }
}

fn apply(
    work_dir: &Path,
    cas: &CasStore,
    deltas: &[TreeDeltaEntry],
    log: &mut MutationLog,
) -> Result<()> {
    let removed_dirs: HashSet<PathBuf> = deltas
        .iter()
        .filter(|d| loses_dir(d))
        .map(|d| work_dir.join(d.rel_path.as_str()))
        .collect();
    let mut dir_modes: BTreeMap<PathBuf, u32> = BTreeMap::new();
    let mut touched: BTreeSet<PathBuf> = BTreeSet::new();

    // Children before parents, and removals first, because a path can change its kind.
    for delta in deltas.iter().rev() {
        let Some(before) = &delta.before else {
            continue;
        };
        if delta.after.as_ref().is_some_and(|a| a.kind == before.kind) {
            continue;
        }
        let abs = work_dir.join(delta.rel_path.as_str());
        let parent = abs.parent().unwrap_or(work_dir);
        ensure_dir_writable_temporarily(parent, &mut dir_modes, log)?;
        if before.kind == FileKind::Dir {
            if !log.remove_empty_dir(&abs)? {
                return Err(changed_meanwhile(&delta.rel_path, "is no longer empty"));
            }
            dir_modes.remove(&abs);
        } else {
            // The original must not be kept in a directory that is about to be removed.
            let keep_in = parent
                .ancestors()
                .find(|dir| !removed_dirs.contains(*dir))
                .unwrap_or(work_dir);
            ensure_dir_writable_temporarily(keep_in, &mut dir_modes, log)?;
            log.remove_file(&abs, keep_in)?;
            check_kept(log, &abs, delta)?;
            touched.insert(keep_in.to_path_buf());
        }
        touched.insert(parent.to_path_buf());
        failpoint::hit(failpoint::MERGE_APPLY_STEP);
    }

    for delta in deltas {
        let Some(after) = &delta.after else { continue };
        let abs = work_dir.join(delta.rel_path.as_str());
        let parent = abs.parent().unwrap_or(work_dir);
        let same_kind = delta.before.as_ref().is_some_and(|b| b.kind == after.kind);
        if after.kind != FileKind::Dir || !same_kind {
            ensure_dir_writable_temporarily(parent, &mut dir_modes, log)?;
        }
        let hash = || {
            after.content_hash.ok_or_else(|| {
                EpochError::Storage(format!("missing content_hash for '{}'", delta.rel_path))
            })
        };
        match after.kind {
            FileKind::Dir => {
                if !same_kind {
                    log.create_dir(&abs)?;
                    log.set_mode(&abs, after.mode | 0o700)?;
                }
                dir_modes.insert(abs.clone(), after.mode & 0o7777);
            }
            FileKind::File => {
                let hash = hash()?;
                let mode_only =
                    same_kind && delta.before.as_ref().and_then(|b| b.content_hash) == Some(hash);
                if mode_only {
                    converge_file_mode(&abs, parent, after.mode, &hash, log)?;
                    // Non-Unix always flushes the private copy through its writable
                    // descriptor in converge_file_mode, before it becomes visible.
                    #[cfg(unix)]
                    if let Ok(file) = fs::File::open(&abs) {
                        file.sync_all()?;
                    }
                } else {
                    let staged = stage_file(cas.open_object(&hash)?, parent, after.mode)?;
                    promote(staged, &abs, parent, log)?;
                }
                check_kept(log, &abs, delta)?;
            }
            FileKind::Symlink => {
                promote_symlink(parent, &abs, &cas.get(&hash()?)?, log)?;
                check_kept(log, &abs, delta)?;
            }
        }
        touched.insert(parent.to_path_buf());
        failpoint::hit(failpoint::MERGE_APPLY_STEP);
    }

    let mut modes: Vec<(PathBuf, u32)> = dir_modes.into_iter().collect();
    modes.sort_by_key(|(dir, _)| std::cmp::Reverse(dir.components().count()));
    for (dir, _) in &modes {
        touched.insert(dir.clone());
    }
    // A directory that ends up unreadable can no longer be synced, so its entries go first.
    for dir in &touched {
        match fsutil::fsync_dir(dir) {
            Err(EpochError::Io(e)) if e.kind() == ErrorKind::NotFound => {}
            other => other?,
        }
    }
    for (dir, mode) in modes {
        log.set_mode(&dir, mode)?;
        if mode & 0o400 != 0 {
            fsutil::fsync_dir(&dir)?;
        }
    }
    Ok(())
}

/// Whether the path was a directory and is none afterwards.
fn loses_dir(delta: &TreeDeltaEntry) -> bool {
    let is_dir =
        |item: &Option<TreeItemSnapshot>| item.as_ref().is_some_and(|i| i.kind == FileKind::Dir);
    is_dir(&delta.before) && !is_dir(&delta.after)
}

/// Checks that the entry at `abs` is exactly `expected`.
fn holds(abs: &Path, expected: Option<&TreeItemSnapshot>) -> std::result::Result<(), String> {
    let meta = match fs::symlink_metadata(abs) {
        Ok(meta) => meta,
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return match expected {
                None => Ok(()),
                Some(_) => Err("is missing".into()),
            };
        }
        Err(e) => return Err(format!("cannot be checked: {e}")),
    };
    let Some(expected) = expected else {
        return Err("exists, but is not in the history of the branch".into());
    };
    let kind = if meta.file_type().is_symlink() {
        FileKind::Symlink
    } else if meta.is_dir() {
        FileKind::Dir
    } else if meta.is_file() {
        FileKind::File
    } else {
        return Err("is a special file".into());
    };
    if kind != expected.kind {
        return Err("is of another type than recorded".into());
    }
    if kind != FileKind::Symlink && metadata_mode(&meta) != expected.mode & 0o7777 {
        return Err("has another mode than recorded".into());
    }
    let same_content = match kind {
        FileKind::Dir => true,
        FileKind::Symlink => symlink_target_hash(abs) == expected.content_hash,
        FileKind::File => {
            let (hash, _) = fsutil::hash_path_blake3(abs)
                .map_err(|e| format!("cannot be read to check it: {e}"))?;
            Some(hash) == expected.content_hash
        }
    };
    if same_content {
        Ok(())
    } else {
        Err("has other content than recorded".into())
    }
}

fn only_expected_children(
    dir: &Path,
    rel: &RelPath,
    changed: &BTreeMap<&RelPath, &TreeDeltaEntry>,
) -> std::result::Result<(), (RelPath, String)> {
    let unreadable = |e: std::io::Error| (rel.clone(), format!("cannot be listed: {e}"));
    for entry in fs::read_dir(dir).map_err(unreadable)? {
        let name = entry.map_err(unreadable)?.file_name();
        let child = name
            .to_str()
            .and_then(|name| RelPath::new(&format!("{rel}/{name}")).ok());
        let expected = child
            .as_ref()
            .and_then(|c| changed.get(c))
            .is_some_and(|d| d.before.is_some() && d.after.is_none());
        if !expected {
            let shown = name.to_string_lossy();
            let left_over = if is_internal_promote_name(&shown) {
                " (left over from an interrupted operation)"
            } else {
                ""
            };
            return Err((
                rel.clone(),
                format!("would be removed, but holds unrecorded '{shown}'{left_over}"),
            ));
        }
    }
    Ok(())
}

/// Compares what was taken out of `abs` with what should have been there.
fn check_kept(log: &MutationLog, abs: &Path, delta: &TreeDeltaEntry) -> Result<()> {
    let kept = log.original_location(abs);
    let was = if kept == abs {
        // Nothing was replaced: either the path was free, or only its mode changed in place.
        return Ok(());
    } else {
        holds(kept, delta.before.as_ref())
    };
    was.map_err(|reason| changed_meanwhile(&delta.rel_path, &reason))
}

fn changed_meanwhile(path: &RelPath, reason: &str) -> EpochError {
    EpochError::Conflict(format!("'{path}' changed during the merge: it {reason}"))
}

#[test]
fn w1_mode_only_merge_preserves_mtime_and_hardlink_across_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let cas = CasStore::open(dir.path().join("state"), Default::default()).unwrap();
    let work = dir.path().join("work");
    fs::create_dir(&work).unwrap();
    let file = work.join("item");
    let alias = dir.path().join("alias");
    let bytes = b"same";
    fs::write(&file, bytes).unwrap();
    fsutil::set_path_mode(&file, 0o644).unwrap();
    fs::hard_link(&file, &alias).unwrap();
    let mtime = fs::metadata(&file).unwrap().modified().unwrap();
    let entry = |mode| {
        Some(TreeItemSnapshot {
            kind: FileKind::File,
            mode,
            size: bytes.len() as u64,
            content_hash: Some(ContentHash::of(bytes)),
        })
    };
    let delta = TreeDeltaEntry {
        rel_path: RelPath::new("item").unwrap(),
        before: entry(0o644),
        after: entry(0o444),
    };
    let applied = apply_deltas(&work, &cas, &[delta]).unwrap();
    assert_eq!(fs::read(&file).unwrap(), bytes);
    assert_eq!(fs::metadata(&file).unwrap().modified().unwrap(), mtime);
    assert!(fs::metadata(&file).unwrap().permissions().readonly());
    assert!(!fs::metadata(&alias).unwrap().permissions().readonly());
    applied.rollback().unwrap();
    assert!(!fs::metadata(&file).unwrap().permissions().readonly());
    assert_eq!(fs::metadata(&file).unwrap().modified().unwrap(), mtime);
    assert_eq!(fs::read_dir(work).unwrap().count(), 1);
}
