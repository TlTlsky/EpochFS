//! Compare the revision and file states shown to the user with those held for execution.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::json;

use crate::model::{
    BranchId, ConflictRecord, ContentHash, EpochError, FileKind, FileState, RelPath, Result, Seq,
    TreeDeltaEntry, TreeItemSnapshot,
};
use crate::wal_meta::MetaDb;

use super::restore::snapshot_of;
use super::{RevisionSpec, RevisionTarget, TreeEntry, matches_path_filter, resolve_db_revision};

/// A rejected execution is an ordinary conflict, leaving the live engine writable.
pub const PREVIEW_STALE: &str = "PREVIEW_STALE";

pub struct ConflictPreview {
    pub current: Option<TreeItemSnapshot>,
    pub sidecar_exists: bool,
    pub token: String,
}

/// A conflict sidecar is deliberately bypassed, even on a --no-bypass mount. Its bytes are
/// not represented by a tree entry. Inspect the leaf itself, including a possible symlink.
fn sidecar_state(work_dir: &Path, rel: &RelPath) -> Result<FileState> {
    let path = Path::new(rel.as_str());
    let name = path
        .file_name()
        .ok_or_else(|| EpochError::InvalidArgument("empty sidecar path".into()))?;
    let parent = path.parent().unwrap_or(Path::new(""));
    let mut dir = work_dir.to_path_buf();
    // Keep a descriptor for each descent on Linux. A concurrent rename cannot turn a checked
    // ancestor into a link to a different directory between validation and the final read.
    #[cfg(target_os = "linux")]
    let mut _pinned;
    for component in std::iter::once(std::ffi::OsStr::new("")).chain(parent.iter()) {
        if !component.is_empty() {
            dir.push(component);
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            use std::os::unix::fs::OpenOptionsExt;
            _pinned = match std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW)
                .open(&dir)
            {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(FileState::default());
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotADirectory => {
                    return Err(EpochError::Conflict(PREVIEW_STALE.into()));
                }
                Err(err) => return Err(err.into()),
            };
            dir = format!("/proc/self/fd/{}", _pinned.as_raw_fd()).into();
        }
        #[cfg(not(target_os = "linux"))]
        if !crate::fsutil::is_real_dir(&dir)? {
            return Err(EpochError::Conflict(PREVIEW_STALE.into()));
        }
    }
    let abs = dir.join(name);
    let mut state = crate::intercept::capture_state_from_path(&abs, None)?;
    if state.kind == Some(FileKind::File) {
        let (hash, size) = crate::fsutil::hash_path_blake3(&abs)?;
        state.content_hash = Some(hash);
        state.size = size;
    }
    Ok(state)
}

pub fn conflict_preview(
    db: &MetaDb,
    work_dir: &Path,
    rec: &ConflictRecord,
) -> Result<ConflictPreview> {
    let current = db
        .get_tree_entry(&rec.branch_id, &rec.rel_path)?
        .as_ref()
        .map(snapshot_of);
    let sidecar = rec
        .sidecar_path
        .as_ref()
        .map(|path| sidecar_state(work_dir, path))
        .transpose()?;
    let identity = json!(["conflict", rec, current, sidecar]);
    Ok(ConflictPreview {
        current,
        sidecar_exists: sidecar.is_some_and(|s| s.exists),
        token: ContentHash::of(identity.to_string().as_bytes()).to_hex(),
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
