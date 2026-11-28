//! Day 3 & Day 5 (§7.1): Logical tree snapshots, baseline seeding, history queries, and workspace stats.

use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::cas::CasStore;
use crate::coalesce::{PathRoute, PathRouter};
use crate::model::{
    BranchId, ContentHash, EpochError, EventMeta, FileKind, FileState, OpKind, RelPath, Result, Seq,
};
use crate::wal_meta::MetaDb;

const PROMOTE_TMP_PREFIX: &str = ".epochfs-promote.";

/// Logical workspace tree entry materialized in `meta.db` (`tree_entries`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeEntry {
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub kind: FileKind,
    pub mode: u32,
    pub size: u64,
    pub content_hash: Option<ContentHash>,
    pub updated_seq: Seq,
}

/// Filter parameters for [`MetaDb::query_history`].
#[derive(Debug, Clone, Default)]
pub struct HistoryFilter {
    pub branch: Option<String>,
    pub path: Option<RelPath>,
    pub actor: Option<String>,
    pub session: Option<String>,
    pub limit: usize,
}

/// Aggregated event, logical tree, coalescing, and CAS deduplication metrics for a workspace branch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkspaceStats {
    pub branch_id: String,
    pub total_events: u64,
    pub write_events: u64,
    pub raw_write_ops: u64,
    pub coalescing_ratio: f64,
    pub bypass_events: u64,
    pub bypass_raw_ops: u64,
    pub tree_entries: u64,
    pub tree_logical_bytes: u64,
    pub tree_root: ContentHash,
    pub cas_objects: u64,
    pub cas_logical_bytes: u64,
    /// Total bytes on disk across `cas/` objects; before Day 9 GC, intermediate objects superseded within a coalescing window remain in `cas/`.
    pub cas_physical_bytes: u64,
    pub cas_dedup_ratio: f64,
}

/// Recursively scans `lower_dir` without following symlinks, stores tracked regular files in `cas`,
/// and returns [`TreeEntry`] baseline records with `updated_seq = 0`.
pub fn seed_workspace_baseline(
    lower_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    branch_id: &BranchId,
) -> Result<Vec<TreeEntry>> {
    let mut entries = Vec::new();
    walk_baseline_dir(lower_dir, "", cas, router, branch_id, &mut entries)?;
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
        if name.starts_with(PROMOTE_TMP_PREFIX) {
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
        let mode = file_mode(&meta);
        let ft = meta.file_type();
        if ft.is_symlink() {
            let target = fs::read_link(&abs_path)?;
            let target_bytes = target.as_os_str().as_encoded_bytes();
            out.push(TreeEntry {
                branch_id: branch_id.clone(),
                rel_path,
                kind: FileKind::Symlink,
                mode,
                size: target_bytes.len() as u64,
                content_hash: Some(ContentHash::of(target_bytes)),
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

fn file_mode(meta: &fs::Metadata) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o7777
    }
    #[cfg(not(unix))]
    {
        if meta.file_type().is_dir() {
            0o755
        } else {
            0o644
        }
    }
}

/// Collects live read-only workspace statistics from `<state_dir>/meta.db` and `<state_dir>/cas/`.
pub fn collect_workspace_stats(state_dir: &Path, branch_id: &BranchId) -> Result<WorkspaceStats> {
    let db_path = state_dir.join("meta.db");
    let db = match MetaDb::open_read_only(&db_path) {
        Ok(db) => db,
        Err(EpochError::NotFound(_)) => {
            return Ok(WorkspaceStats {
                branch_id: branch_id.as_str().to_owned(),
                total_events: 0,
                write_events: 0,
                raw_write_ops: 0,
                coalescing_ratio: 1.0,
                bypass_events: 0,
                bypass_raw_ops: 0,
                tree_entries: 0,
                tree_logical_bytes: 0,
                tree_root: ContentHash::of(b""),
                cas_objects: 0,
                cas_logical_bytes: 0,
                cas_physical_bytes: 0,
                cas_dedup_ratio: 0.0,
            });
        }
        Err(e) => return Err(e),
    };

    let mut total_events = 0u64;
    let mut write_events = 0u64;
    let mut raw_write_ops = 0u64;
    let mut bypass_events = 0u64;
    let mut bypass_raw_ops = 0u64;
    let mut cas_logical_bytes = 0u64;

    let mut seen_paths: HashSet<String> = HashSet::new();

    {
        let mut stmt = db
            .conn()
            .prepare(
                "SELECT op, rel_path, dst_path, before_state, after_state, meta FROM events WHERE branch_id = ?1 ORDER BY seq ASC",
            )
            .map_err(|e| EpochError::Storage(e.to_string()))?;
        let mut rows = stmt
            .query([branch_id.as_str()])
            .map_err(|e| EpochError::Storage(e.to_string()))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| EpochError::Storage(e.to_string()))?
        {
            let op_str: String = row.get(0).map_err(|e| EpochError::Storage(e.to_string()))?;
            let rel_path: String = row.get(1).map_err(|e| EpochError::Storage(e.to_string()))?;
            let dst_path: Option<String> =
                row.get(2).map_err(|e| EpochError::Storage(e.to_string()))?;
            let before_raw: String = row.get(3).map_err(|e| EpochError::Storage(e.to_string()))?;
            let after_raw: String = row.get(4).map_err(|e| EpochError::Storage(e.to_string()))?;
            let meta_raw: String = row.get(5).map_err(|e| EpochError::Storage(e.to_string()))?;

            let op: OpKind = serde_json::from_value(serde_json::Value::String(op_str))?;
            let before_state: FileState = serde_json::from_str(&before_raw)?;
            let after_state: FileState = serde_json::from_str(&after_raw)?;
            let meta: EventMeta = serde_json::from_str(&meta_raw)?;
            let count = u64::from(meta.coalesced_count.max(1));

            total_events += 1;
            match op {
                OpKind::Create | OpKind::Write | OpKind::Truncate => {
                    write_events += 1;
                    raw_write_ops += count;
                    if after_state.kind == Some(FileKind::File)
                        && after_state.content_hash.is_some()
                    {
                        cas_logical_bytes = cas_logical_bytes.saturating_add(after_state.size);
                    }
                    if seen_paths.insert(rel_path)
                        && matches!(op, OpKind::Write | OpKind::Truncate)
                        && before_state.kind == Some(FileKind::File)
                        && before_state.content_hash.is_some()
                    {
                        cas_logical_bytes = cas_logical_bytes.saturating_add(before_state.size);
                    }
                }
                OpKind::Unlink | OpKind::Chmod => {
                    if seen_paths.insert(rel_path)
                        && before_state.kind == Some(FileKind::File)
                        && before_state.content_hash.is_some()
                    {
                        cas_logical_bytes = cas_logical_bytes.saturating_add(before_state.size);
                    }
                }
                OpKind::Mkdir | OpKind::Symlink => {
                    seen_paths.insert(rel_path);
                }
                OpKind::Rename => {
                    if let Some(dst) = dst_path
                        && seen_paths.insert(dst)
                        && before_state.kind == Some(FileKind::File)
                        && before_state.content_hash.is_some()
                    {
                        cas_logical_bytes = cas_logical_bytes.saturating_add(before_state.size);
                    }
                    if seen_paths.insert(rel_path)
                        && after_state.kind == Some(FileKind::File)
                        && after_state.content_hash.is_some()
                    {
                        cas_logical_bytes = cas_logical_bytes.saturating_add(after_state.size);
                    }
                }
                OpKind::BypassWrite => {
                    bypass_events += 1;
                    bypass_raw_ops += count;
                }
                _ => {}
            }
        }
    }

    let entries = db.list_tree_entries(branch_id)?;
    let tree_entries = entries.len() as u64;
    let mut tree_logical_bytes = 0u64;
    for entry in &entries {
        if entry.kind == FileKind::File {
            tree_logical_bytes = tree_logical_bytes.saturating_add(entry.size);
            if entry.updated_seq == 0 && entry.content_hash.is_some() {
                cas_logical_bytes = cas_logical_bytes.saturating_add(entry.size);
            }
        }
    }

    let tree_root = db.compute_tree_root(branch_id)?;
    let (cas_objects, cas_physical_bytes) = scan_cas_usage(&state_dir.join("cas"))?;

    let coalescing_ratio = if write_events > 0 {
        raw_write_ops as f64 / write_events as f64
    } else {
        1.0
    };
    let cas_dedup_ratio = if cas_logical_bytes > cas_physical_bytes && cas_logical_bytes > 0 {
        1.0 - (cas_physical_bytes as f64 / cas_logical_bytes as f64)
    } else {
        0.0
    };

    Ok(WorkspaceStats {
        branch_id: branch_id.as_str().to_owned(),
        total_events,
        write_events,
        raw_write_ops,
        coalescing_ratio,
        bypass_events,
        bypass_raw_ops,
        tree_entries,
        tree_logical_bytes,
        tree_root,
        cas_objects,
        cas_logical_bytes,
        cas_physical_bytes,
        cas_dedup_ratio,
    })
}

fn scan_cas_usage(cas_dir: &Path) -> Result<(u64, u64)> {
    match fs::symlink_metadata(cas_dir) {
        Ok(m) if m.file_type().is_symlink() || !m.is_dir() => return Ok((0, 0)),
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok((0, 0)),
        Err(e) => return Err(EpochError::Io(e)),
    }

    let mut objects = 0u64;
    let mut bytes = 0u64;
    for shard in fs::read_dir(cas_dir)? {
        let shard = shard?;
        let shard_name = shard.file_name();
        let Some(shard_str) = shard_name.to_str() else {
            continue;
        };
        if shard_str.len() != 2 || !shard_str.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let shard_path = shard.path();
        let shard_meta = fs::symlink_metadata(&shard_path)?;
        if shard_meta.file_type().is_symlink() || !shard_meta.is_dir() {
            continue;
        }
        for obj in fs::read_dir(&shard_path)? {
            let obj = obj?;
            let obj_name = obj.file_name();
            let Some(obj_str) = obj_name.to_str() else {
                continue;
            };
            if obj_str.len() != 64 || !obj_str.bytes().all(|b| b.is_ascii_hexdigit()) {
                continue;
            }
            let obj_meta = fs::symlink_metadata(obj.path())?;
            if !obj_meta.file_type().is_symlink() && obj_meta.is_file() {
                objects += 1;
                bytes = bytes.saturating_add(obj_meta.len());
            }
        }
    }
    Ok((objects, bytes))
}
