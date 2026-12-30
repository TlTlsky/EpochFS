//! Baseline seeding of the logical tree from an existing directory.

use std::fs;
use std::path::Path;

use crate::cas::CasStore;
use crate::coalesce::{PathRoute, PathRouter};
use crate::model::{BranchId, EpochError, FileKind, RelPath, Result};
use crate::staging::{is_internal_promote_name, metadata_mode};

use super::TreeEntry;

/// Recursively scans `lower_dir` without following symlinks, stores tracked regular files in `cas`,
/// and returns [`TreeEntry`] baseline records with `updated_seq = 0`.
pub fn seed_workspace_baseline(
    lower_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    branch_id: &BranchId,
) -> Result<Vec<TreeEntry>> {
    let mut entries = crate::fsutil::with_readable_dirs(lower_dir, || {
        let mut entries = Vec::new();
        walk_baseline_dir(lower_dir, "", cas, router, branch_id, &mut entries)?;
        Ok(entries)
    })?;
    entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    Ok(entries)
}

fn walk_baseline_dir(
    dir: &Path,
    rel_prefix: &str,
    cas: &CasStore,
    router: &PathRouter,
    branch_id: &BranchId,
    out: &mut Vec<TreeEntry>,
) -> Result<()> {
    let mut children = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        children.push((entry.file_name(), entry.path()));
    }
    children.sort_by(|a, b| a.0.cmp(&b.0));

    for (os_name, abs_path) in children {
        let name = os_name.to_str().ok_or_else(|| EpochError::InvalidPath {
            path: os_name.to_string_lossy().into_owned(),
            reason: "non-UTF-8 path component",
        })?;
        if is_internal_promote_name(name) {
            continue;
        }
        let rel_str = if rel_prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{rel_prefix}/{name}")
        };
        let rel_path = RelPath::new(&rel_str)?;
        match router.route(&rel_path) {
            PathRoute::GitProtected | PathRoute::Bypassed { .. } => continue,
            PathRoute::Tracked => {}
        }

        let meta = fs::symlink_metadata(&abs_path)?;
        let mode = metadata_mode(&meta);
        let ft = meta.file_type();
        if ft.is_symlink() {
            let target = fs::read_link(&abs_path)?;
            let target_bytes = target.as_os_str().as_encoded_bytes();
            let outcome = cas.put_bytes(target_bytes)?;
            out.push(TreeEntry {
                branch_id: branch_id.clone(),
                rel_path,
                kind: FileKind::Symlink,
                mode,
                size: outcome.size,
                content_hash: Some(outcome.hash),
                updated_seq: 0,
            });
        } else if ft.is_dir() {
            out.push(TreeEntry {
                branch_id: branch_id.clone(),
                rel_path,
                kind: FileKind::Dir,
                mode,
                size: 0,
                content_hash: None,
                updated_seq: 0,
            });
            walk_baseline_dir(&abs_path, &rel_str, cas, router, branch_id, out)?;
        } else if ft.is_file() {
            let outcome = cas.put_file(&abs_path)?;
            out.push(TreeEntry {
                branch_id: branch_id.clone(),
                rel_path,
                kind: FileKind::File,
                mode,
                size: outcome.size,
                content_hash: Some(outcome.hash),
                updated_seq: 0,
            });
        }
    }
    Ok(())
}
