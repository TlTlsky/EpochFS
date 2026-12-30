//! Logical tree snapshots, baseline seeding, history queries, and workspace stats.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::{PathRoute, PathRouter};
use crate::failpoint;
use crate::fsutil;
use crate::model::{
    ActorId, BranchId, CheckpointEventMeta, ContentHash, EpochError, EventMeta, EvidenceSource,
    FileKind, FileState, ForkEventMeta, InFlightHandleInfo, InodeId, OpKind, RelPath,
    RestoreEventMeta, Result, Seq, SessionId, ToolContext, TreeDeltaEntry, TreeItemSnapshot,
    TrustLevel, WorkspaceEvent,
};
pub use crate::model::{BranchRecord, CheckpointRecord, RestoreReport};
use crate::runtime::validate_ws_id;
use crate::security_gc::redact::redact_str;
use crate::staging::{
    PROMOTE_PREFIX, PendingFileTime, apply_file_times, is_internal_promote_name, metadata_mode,
};
use crate::wal_meta::{Journal, MetaDb, RestoreIntent};

const FORK_TMP_PREFIX: &str = ".fork-tmp-";
const MAX_MYERS_D: usize = 2048;
const DIFF_CONTEXT_LINES: usize = 3;
static MATERIALIZE_TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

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

/// Extended filter parameters for [`MetaDb::query_history_ext`].
#[derive(Debug, Clone, Default)]
pub struct HistoryFilterExt {
    pub branch: Option<String>,
    pub path: Option<RelPath>,
    pub actor: Option<String>,
    pub session: Option<String>,
    pub op: Option<OpKind>,
    pub since_seq: Option<Seq>,
    pub until_seq: Option<Seq>,
    pub limit: usize,
}

impl From<HistoryFilter> for HistoryFilterExt {
    fn from(f: HistoryFilter) -> Self {
        Self {
            branch: f.branch,
            path: f.path,
            actor: f.actor,
            session: f.session,
            op: None,
            since_seq: None,
            until_seq: None,
            limit: f.limit,
        }
    }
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
    /// Total bytes on disk across `cas/` objects; before GC, intermediate objects superseded within a coalescing window remain in `cas/`.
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
        let mut stmt = db.conn().prepare(
            "SELECT op, rel_path, dst_path, before_state, after_state, meta FROM events WHERE branch_id = ?1 ORDER BY seq ASC",
        )?;
        let mut rows = stmt.query([branch_id.as_str()])?;
        while let Some(row) = rows.next()? {
            let op_str: String = row.get(0)?;
            let rel_path: String = row.get(1)?;
            let dst_path: Option<String> = row.get(2)?;
            let before_raw: String = row.get(3)?;
            let after_raw: String = row.get(4)?;
            let meta_raw: String = row.get(5)?;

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
    let baseline_seq = if branch_id.as_str() == "main" {
        0
    } else {
        db.get_branch(branch_id)?.map_or(0, |b| b.fork_event_seq)
    };
    for entry in &entries {
        if entry.kind == FileKind::File {
            tree_logical_bytes = tree_logical_bytes.saturating_add(entry.size);
            if entry.updated_seq == baseline_seq && entry.content_hash.is_some() {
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

// ---------------------------------------------------------------------------
// Revision specs & validation
// ---------------------------------------------------------------------------

/// Validates a checkpoint name (`1..=128` ASCII `[A-Za-z0-9._-]`, not `.` or `..`).
pub fn validate_checkpoint_name(name: &str) -> Result<()> {
    if !(1..=128).contains(&name.len())
        || name == "."
        || name == ".."
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(EpochError::InvalidArgument(format!(
            "invalid checkpoint name '{name}': must be 1..=128 ASCII [A-Za-z0-9._-] characters and not '.' or '..'"
        )));
    }
    Ok(())
}

/// Target selector component of a [`RevisionSpec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevisionTarget {
    Seq(Seq),
    Checkpoint(String),
    Work,
    Head,
}

/// Parsed revision specification (`<branch>@...`, `@seq:<n>`, `@cp:<name>`, `@work`, `@head`, or bare checkpoint name).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionSpec {
    pub branch: Option<BranchId>,
    pub target: RevisionTarget,
}

impl RevisionSpec {
    /// Parses a revision string into a branch qualifier and [`RevisionTarget`].
    pub fn parse(raw: &str) -> Result<Self> {
        if raw.is_empty() {
            return Err(EpochError::InvalidArgument(
                "revision spec must not be empty".into(),
            ));
        }
        if let Some((prefix, suffix)) = raw.split_once('@') {
            let branch = if prefix.is_empty() {
                None
            } else {
                validate_ws_id(prefix)?;
                Some(BranchId::new(prefix))
            };
            let target = match suffix {
                "work" => RevisionTarget::Work,
                "head" => RevisionTarget::Head,
                _ if suffix.starts_with("seq:") => {
                    let num_str = &suffix[4..];
                    let seq = num_str.parse::<Seq>().map_err(|_| {
                        EpochError::InvalidArgument(format!(
                            "invalid sequence number in revision '{raw}'"
                        ))
                    })?;
                    RevisionTarget::Seq(seq)
                }
                _ if suffix.starts_with("cp:") => {
                    let cp_name = &suffix[3..];
                    validate_checkpoint_name(cp_name)?;
                    RevisionTarget::Checkpoint(cp_name.to_owned())
                }
                _ => {
                    return Err(EpochError::InvalidArgument(format!(
                        "invalid revision target '@{suffix}' in '{raw}'"
                    )));
                }
            };
            Ok(Self { branch, target })
        } else {
            validate_checkpoint_name(raw)?;
            Ok(Self {
                branch: None,
                target: RevisionTarget::Checkpoint(raw.to_owned()),
            })
        }
    }
}

impl FromStr for RevisionSpec {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

// ---------------------------------------------------------------------------
// Read-only revision resolution & diff
// ---------------------------------------------------------------------------

/// Classification of a tree-level difference between two revisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiffChangeKind {
    Added,
    Deleted,
    Modified,
    ModeChanged,
    TypeChanged,
}

/// Per-path diff result produced by [`diff_revisions`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDiff {
    pub rel_path: RelPath,
    pub change: DiffChangeKind,
    pub old_kind: Option<FileKind>,
    pub new_kind: Option<FileKind>,
    pub old_mode: Option<u32>,
    pub new_mode: Option<u32>,
    pub old_size: Option<u64>,
    pub new_size: Option<u64>,
    pub old_hash: Option<ContentHash>,
    pub new_hash: Option<ContentHash>,
    pub is_binary: bool,
    pub patch: String,
}

/// Aggregated counts across all changed paths in a [`DiffResult`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffSummary {
    pub files_added: usize,
    pub files_deleted: usize,
    pub files_modified: usize,
    pub mode_changes: usize,
}

/// Full diff output returned by [`diff_revisions`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffResult {
    pub from_rev: String,
    pub to_rev: String,
    pub files: Vec<FileDiff>,
    pub summary: DiffSummary,
    pub unified_text: String,
}

enum ByteSource<'a> {
    Cas {
        cas_dir: PathBuf,
        tombstones: &'a HashSet<ContentHash>,
    },
    WorkDir(PathBuf),
}

enum EntryPayload {
    Bytes(Vec<u8>),
    Purged,
}

impl<'a> ByteSource<'a> {
    fn read_entry_payload(&self, entry: &TreeEntry) -> Result<EntryPayload> {
        match self {
            Self::Cas {
                cas_dir,
                tombstones,
            } => {
                let hash = entry.content_hash.ok_or_else(|| {
                    EpochError::Storage(format!("missing content_hash for '{}'", entry.rel_path))
                })?;
                match read_cas_object_ro(cas_dir, &hash) {
                    Ok(bytes) => Ok(EntryPayload::Bytes(bytes)),
                    Err(EpochError::NotFound(_)) if tombstones.contains(&hash) => {
                        Ok(EntryPayload::Purged)
                    }
                    Err(err) => Err(err),
                }
            }
            Self::WorkDir(work_dir) => {
                let abs = work_dir.join(entry.rel_path.as_str());
                let bytes = match entry.kind {
                    FileKind::File => read_regular_file_ro(&abs)?,
                    FileKind::Symlink => {
                        let target = fs::read_link(&abs)?;
                        target.as_os_str().as_encoded_bytes().to_vec()
                    }
                    FileKind::Dir => Vec::new(),
                };
                Ok(EntryPayload::Bytes(bytes))
            }
        }
    }
}

/// Computes a strictly read-only unified diff between `from_rev` and `to_rev` using 3 context lines.
///
/// Scanning `@work` hashes files in memory without mutating `cas/` or `meta.db`.
pub fn diff_revisions(
    state_dir: &Path,
    lower_dir: &Path,
    current_branch: &BranchId,
    from_rev: &str,
    to_rev: &str,
    paths: &[RelPath],
) -> Result<DiffResult> {
    diff_revisions_with_context(
        state_dir,
        lower_dir,
        current_branch,
        from_rev,
        to_rev,
        paths,
        DIFF_CONTEXT_LINES,
    )
}

/// Computes a strictly read-only unified diff between `from_rev` and `to_rev` with configurable `context_lines`.
///
/// Scanning `@work` hashes files in memory without mutating `cas/` or `meta.db`.
pub fn diff_revisions_with_context(
    state_dir: &Path,
    lower_dir: &Path,
    current_branch: &BranchId,
    from_rev: &str,
    to_rev: &str,
    paths: &[RelPath],
    context_lines: usize,
) -> Result<DiffResult> {
    let from_spec = RevisionSpec::parse(from_rev)?;
    let to_spec = RevisionSpec::parse(to_rev)?;
    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
    let tombstones = db.tombstoned_hash_set()?;
    let cas_dir = state_dir.join("cas");

    let (left_entries, left_src) = resolve_diff_side(
        &db,
        state_dir,
        lower_dir,
        &cas_dir,
        &tombstones,
        current_branch,
        &from_spec,
    )?;
    let (right_entries, right_src) = resolve_diff_side(
        &db,
        state_dir,
        lower_dir,
        &cas_dir,
        &tombstones,
        current_branch,
        &to_spec,
    )?;

    let left = filter_sorted_entries(left_entries, paths);
    let right = filter_sorted_entries(right_entries, paths);

    let mut files = Vec::new();
    let mut summary = DiffSummary::default();
    let mut unified_text = String::new();

    let (mut i, mut j) = (0usize, 0usize);
    while i < left.len() || j < right.len() {
        enum Pair<'a> {
            OnlyLeft(&'a TreeEntry),
            OnlyRight(&'a TreeEntry),
            Both(&'a TreeEntry, &'a TreeEntry),
        }
        let pair = match (left.get(i), right.get(j)) {
            (Some(l), Some(r)) => match l.rel_path.cmp(&r.rel_path) {
                std::cmp::Ordering::Less => {
                    i += 1;
                    Pair::OnlyLeft(l)
                }
                std::cmp::Ordering::Greater => {
                    j += 1;
                    Pair::OnlyRight(r)
                }
                std::cmp::Ordering::Equal => {
                    i += 1;
                    j += 1;
                    Pair::Both(l, r)
                }
            },
            (Some(l), None) => {
                i += 1;
                Pair::OnlyLeft(l)
            }
            (None, Some(r)) => {
                j += 1;
                Pair::OnlyRight(r)
            }
            (None, None) => break,
        };

        let maybe_diff = match pair {
            Pair::OnlyLeft(l) => {
                if l.kind == FileKind::Dir {
                    None
                } else {
                    summary.files_deleted += 1;
                    Some(build_deleted_diff(l, &left_src)?)
                }
            }
            Pair::OnlyRight(r) => {
                if r.kind == FileKind::Dir {
                    None
                } else {
                    summary.files_added += 1;
                    Some(build_added_diff(r, &right_src)?)
                }
            }
            Pair::Both(l, r) => {
                build_both_diff(l, r, &left_src, &right_src, context_lines, &mut summary)?
            }
        };

        if let Some(fd) = maybe_diff {
            unified_text.push_str(&fd.patch);
            files.push(fd);
        }
    }

    Ok(DiffResult {
        from_rev: from_rev.to_owned(),
        to_rev: to_rev.to_owned(),
        files,
        summary,
        unified_text,
    })
}

fn resolve_diff_side<'a>(
    db: &MetaDb,
    state_dir: &Path,
    lower_dir: &Path,
    cas_dir: &Path,
    tombstones: &'a HashSet<ContentHash>,
    current_branch: &BranchId,
    spec: &RevisionSpec,
) -> Result<(Vec<TreeEntry>, ByteSource<'a>)> {
    let target_branch = spec.branch.as_ref().unwrap_or(current_branch);
    match &spec.target {
        RevisionTarget::Work => {
            let work_dir = branch_work_dir(state_dir, lower_dir, target_branch);
            let meta = fs::symlink_metadata(&work_dir).map_err(|e| {
                if e.kind() == ErrorKind::NotFound {
                    EpochError::NotFound(format!(
                        "working directory not found for branch '{}': {}",
                        target_branch,
                        work_dir.display()
                    ))
                } else {
                    EpochError::Io(e)
                }
            })?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(EpochError::Storage(format!(
                    "working directory is not a regular directory: {}",
                    work_dir.display()
                )));
            }
            let router = PathRouter::load(&work_dir)?;
            let mut entries = Vec::new();
            walk_work_dir_ro(&work_dir, "", &router, target_branch, &mut entries)?;
            entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
            Ok((entries, ByteSource::WorkDir(work_dir)))
        }
        _ => {
            let (_, _, mut entries) = resolve_db_revision(db, current_branch, spec)?;
            entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
            Ok((
                entries,
                ByteSource::Cas {
                    cas_dir: cas_dir.to_path_buf(),
                    tombstones,
                },
            ))
        }
    }
}

fn resolve_db_revision(
    db: &MetaDb,
    current_branch: &BranchId,
    spec: &RevisionSpec,
) -> Result<(BranchId, Seq, Vec<TreeEntry>)> {
    let target_branch = spec.branch.as_ref().unwrap_or(current_branch);
    match &spec.target {
        RevisionTarget::Work => Err(EpochError::InvalidArgument(
            "@work is not a committed database revision".into(),
        )),
        RevisionTarget::Head => {
            let branch_rec = db.get_branch(target_branch)?.ok_or_else(|| {
                EpochError::NotFound(format!("branch '{}' not found", target_branch))
            })?;
            let seq = db
                .max_seq_for_branch(target_branch)?
                .unwrap_or(branch_rec.fork_event_seq);
            let entries = db.list_tree_entries(target_branch)?;
            Ok((target_branch.clone(), seq, entries))
        }
        RevisionTarget::Seq(seq) => {
            let entries = db.reconstruct_tree_at_seq(target_branch, *seq)?;
            Ok((target_branch.clone(), *seq, entries))
        }
        RevisionTarget::Checkpoint(name) => {
            let cp = db
                .resolve_checkpoint_with_ancestors(target_branch, name)?
                .ok_or_else(|| {
                    EpochError::NotFound(format!(
                        "checkpoint '{name}' not found on branch '{target_branch}' or ancestors"
                    ))
                })?;
            let entries = db.reconstruct_tree_at_seq(&cp.branch_id, cp.seq)?;
            Ok((cp.branch_id, cp.seq, entries))
        }
    }
}

/// Resolves the working directory path for `branch_id` (`main_lower_dir` for `"main"`,
/// `<state_dir>/forks/<branch>` otherwise).
#[must_use]
pub fn branch_work_dir(state_dir: &Path, main_lower_dir: &Path, branch_id: &BranchId) -> PathBuf {
    if branch_id.as_str() == "main" {
        main_lower_dir.to_path_buf()
    } else {
        state_dir.join("forks").join(branch_id.as_str())
    }
}

fn walk_work_dir_ro(
    dir: &Path,
    rel_prefix: &str,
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
            walk_work_dir_ro(&abs_path, &rel_str, router, branch_id, out)?;
        } else if ft.is_file() {
            let (hash, size) = fsutil::hash_path_blake3(&abs_path)?;
            out.push(TreeEntry {
                branch_id: branch_id.clone(),
                rel_path,
                kind: FileKind::File,
                mode,
                size,
                content_hash: Some(hash),
                updated_seq: 0,
            });
        }
    }
    Ok(())
}

fn read_regular_file_ro(path: &Path) -> Result<Vec<u8>> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let mut file = opts.open(path)?;
    let mut out = Vec::new();
    file.read_to_end(&mut out)?;
    Ok(out)
}

fn read_cas_object_ro(cas_dir: &Path, hash: &ContentHash) -> Result<Vec<u8>> {
    let hex = hash.to_hex();
    let obj_path = cas_dir.join(&hex[..2]).join(&hex);
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    match opts.open(&obj_path) {
        Ok(mut file) => {
            if !file.metadata()?.is_file() {
                return Err(EpochError::Storage(format!(
                    "CAS object is not a regular file: {hash}"
                )));
            }
            let mut buf = Vec::new();
            file.read_to_end(&mut buf)?;
            Ok(buf)
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            Err(EpochError::NotFound(format!("CAS object {hash}")))
        }
        Err(e) => Err(EpochError::Io(e)),
    }
}

fn filter_sorted_entries(mut entries: Vec<TreeEntry>, paths: &[RelPath]) -> Vec<TreeEntry> {
    if !paths.is_empty() {
        entries.retain(|e| matches_path_filter(&e.rel_path, paths));
    }
    entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    entries
}

fn matches_path_filter(path: &RelPath, paths: &[RelPath]) -> bool {
    if paths.is_empty() {
        return true;
    }
    paths.iter().any(|p| {
        p.is_root()
            || path == p
            || path
                .as_str()
                .strip_prefix(p.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

fn is_binary_payload(bytes: &[u8]) -> bool {
    bytes.contains(&0) || std::str::from_utf8(bytes).is_err()
}

fn git_file_mode(kind: FileKind, mode: u32) -> u32 {
    match kind {
        FileKind::File => {
            if (mode & 0o100) != 0 {
                0o100755
            } else {
                0o100644
            }
        }
        FileKind::Symlink => 0o120000,
        FileKind::Dir => 0o040000 | (mode & 0o7777),
    }
}

fn needs_git_c_quote(rel_path: &str) -> bool {
    rel_path
        .bytes()
        .any(|b| b <= 0x1f || b == 0x7f || b == b'"' || b == b'\\')
}

fn format_git_diff_path(prefix: &str, rel_path: &str) -> String {
    if !needs_git_c_quote(rel_path) {
        return format!("{prefix}{rel_path}");
    }
    let mut out = String::with_capacity(prefix.len() + rel_path.len() + 8);
    out.push('"');
    out.push_str(prefix);
    for ch in rel_path.chars() {
        match ch {
            '\x07' => out.push_str("\\a"),
            '\x08' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\x0b' => out.push_str("\\v"),
            '\x0c' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) <= 0x1f || (c as u32) == 0x7f => {
                let _ = write!(out, "\\{:03o}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn split_diff_lines(text: &str) -> Vec<&str> {
    text.split_inclusive('\n').collect()
}

fn write_diff_line(out: &mut String, prefix: char, line: &str) {
    if let Some(body) = line.strip_suffix('\n') {
        let _ = writeln!(out, "{prefix}{body}");
    } else {
        let _ = writeln!(out, "{prefix}{line}");
        let _ = writeln!(out, "\\ No newline at end of file");
    }
}

fn build_added_diff(r: &TreeEntry, right_src: &ByteSource<'_>) -> Result<FileDiff> {
    let p = r.rel_path.as_str();
    let a_path = format_git_diff_path("a/", p);
    let b_path = format_git_diff_path("b/", p);
    let mut patch = String::new();
    let _ = writeln!(patch, "diff --git {a_path} {b_path}");
    let _ = writeln!(patch, "new file mode {:06o}", git_file_mode(r.kind, r.mode));

    let is_binary = match right_src.read_entry_payload(r)? {
        EntryPayload::Purged => {
            let _ = writeln!(patch, "--- /dev/null");
            let _ = writeln!(patch, "+++ {b_path}");
            let _ = writeln!(patch, "[purged]");
            false
        }
        EntryPayload::Bytes(new_bytes) => match r.kind {
            FileKind::File | FileKind::Symlink => {
                if is_binary_payload(&new_bytes) {
                    let _ = writeln!(patch, "Binary files /dev/null and {b_path} differ");
                    true
                } else {
                    let text = std::str::from_utf8(&new_bytes).unwrap_or("");
                    let new_lines = split_diff_lines(text);
                    if !new_lines.is_empty() {
                        let _ = writeln!(patch, "--- /dev/null");
                        let _ = writeln!(patch, "+++ {b_path}");
                        let _ = writeln!(patch, "@@ -0,0 +1,{} @@", new_lines.len());
                        for line in new_lines {
                            write_diff_line(&mut patch, '+', line);
                        }
                    }
                    false
                }
            }
            FileKind::Dir => false,
        },
    };

    Ok(FileDiff {
        rel_path: r.rel_path.clone(),
        change: DiffChangeKind::Added,
        old_kind: None,
        new_kind: Some(r.kind),
        old_mode: None,
        new_mode: Some(r.mode),
        old_size: None,
        new_size: Some(r.size),
        old_hash: None,
        new_hash: r.content_hash,
        is_binary,
        patch,
    })
}

fn build_deleted_diff(l: &TreeEntry, left_src: &ByteSource<'_>) -> Result<FileDiff> {
    let p = l.rel_path.as_str();
    let a_path = format_git_diff_path("a/", p);
    let b_path = format_git_diff_path("b/", p);
    let mut patch = String::new();
    let _ = writeln!(patch, "diff --git {a_path} {b_path}");
    let _ = writeln!(
        patch,
        "deleted file mode {:06o}",
        git_file_mode(l.kind, l.mode)
    );

    let is_binary = match left_src.read_entry_payload(l)? {
        EntryPayload::Purged => {
            let _ = writeln!(patch, "--- {a_path}");
            let _ = writeln!(patch, "+++ /dev/null");
            let _ = writeln!(patch, "[purged]");
            false
        }
        EntryPayload::Bytes(old_bytes) => match l.kind {
            FileKind::File | FileKind::Symlink => {
                if is_binary_payload(&old_bytes) {
                    let _ = writeln!(patch, "Binary files {a_path} and /dev/null differ");
                    true
                } else {
                    let text = std::str::from_utf8(&old_bytes).unwrap_or("");
                    let old_lines = split_diff_lines(text);
                    if !old_lines.is_empty() {
                        let _ = writeln!(patch, "--- {a_path}");
                        let _ = writeln!(patch, "+++ /dev/null");
                        let _ = writeln!(patch, "@@ -1,{} +0,0 @@", old_lines.len());
                        for line in old_lines {
                            write_diff_line(&mut patch, '-', line);
                        }
                    }
                    false
                }
            }
            FileKind::Dir => false,
        },
    };

    Ok(FileDiff {
        rel_path: l.rel_path.clone(),
        change: DiffChangeKind::Deleted,
        old_kind: Some(l.kind),
        new_kind: None,
        old_mode: Some(l.mode),
        new_mode: None,
        old_size: Some(l.size),
        new_size: None,
        old_hash: l.content_hash,
        new_hash: None,
        is_binary,
        patch,
    })
}

fn build_both_diff(
    l: &TreeEntry,
    r: &TreeEntry,
    left_src: &ByteSource<'_>,
    right_src: &ByteSource<'_>,
    context_lines: usize,
    summary: &mut DiffSummary,
) -> Result<Option<FileDiff>> {
    let p = l.rel_path.as_str();
    if l.kind != r.kind {
        summary.files_modified += 1;
        if l.mode != r.mode {
            summary.mode_changes += 1;
        }
        let mut patch = String::new();
        let mut is_binary = false;
        if l.kind != FileKind::Dir {
            let del = build_deleted_diff(l, left_src)?;
            is_binary |= del.is_binary;
            patch.push_str(&del.patch);
        }
        if r.kind != FileKind::Dir {
            let add = build_added_diff(r, right_src)?;
            is_binary |= add.is_binary;
            patch.push_str(&add.patch);
        }
        return Ok(Some(FileDiff {
            rel_path: l.rel_path.clone(),
            change: DiffChangeKind::TypeChanged,
            old_kind: Some(l.kind),
            new_kind: Some(r.kind),
            old_mode: Some(l.mode),
            new_mode: Some(r.mode),
            old_size: Some(l.size),
            new_size: Some(r.size),
            old_hash: l.content_hash,
            new_hash: r.content_hash,
            is_binary,
            patch,
        }));
    }

    let a_path = format_git_diff_path("a/", p);
    let b_path = format_git_diff_path("b/", p);

    if l.kind == FileKind::Dir {
        if l.mode == r.mode {
            return Ok(None);
        }
        summary.mode_changes += 1;
        let mut patch = String::new();
        let _ = writeln!(patch, "diff --git {a_path} {b_path}");
        let _ = writeln!(patch, "old mode {:06o}", git_file_mode(l.kind, l.mode));
        let _ = writeln!(patch, "new mode {:06o}", git_file_mode(r.kind, r.mode));
        return Ok(Some(FileDiff {
            rel_path: l.rel_path.clone(),
            change: DiffChangeKind::ModeChanged,
            old_kind: Some(l.kind),
            new_kind: Some(r.kind),
            old_mode: Some(l.mode),
            new_mode: Some(r.mode),
            old_size: Some(l.size),
            new_size: Some(r.size),
            old_hash: None,
            new_hash: None,
            is_binary: false,
            patch,
        }));
    }

    let content_changed = l.content_hash != r.content_hash || l.size != r.size;
    let mode_changed = l.mode != r.mode;
    if !content_changed && !mode_changed {
        return Ok(None);
    }

    let old_git_mode = git_file_mode(l.kind, l.mode);
    let new_git_mode = git_file_mode(r.kind, r.mode);
    let git_mode_changed = old_git_mode != new_git_mode;

    if !content_changed && mode_changed {
        summary.mode_changes += 1;
        let mut patch = String::new();
        if git_mode_changed {
            let _ = writeln!(patch, "diff --git {a_path} {b_path}");
            let _ = writeln!(patch, "old mode {:06o}", old_git_mode);
            let _ = writeln!(patch, "new mode {:06o}", new_git_mode);
        }
        return Ok(Some(FileDiff {
            rel_path: l.rel_path.clone(),
            change: DiffChangeKind::ModeChanged,
            old_kind: Some(l.kind),
            new_kind: Some(r.kind),
            old_mode: Some(l.mode),
            new_mode: Some(r.mode),
            old_size: Some(l.size),
            new_size: Some(r.size),
            old_hash: l.content_hash,
            new_hash: r.content_hash,
            is_binary: false,
            patch,
        }));
    }

    summary.files_modified += 1;
    if mode_changed {
        summary.mode_changes += 1;
    }

    let old_payload = left_src.read_entry_payload(l)?;
    let new_payload = right_src.read_entry_payload(r)?;
    let mut patch = String::new();
    let _ = writeln!(patch, "diff --git {a_path} {b_path}");
    if git_mode_changed {
        let _ = writeln!(patch, "old mode {:06o}", old_git_mode);
        let _ = writeln!(patch, "new mode {:06o}", new_git_mode);
    }

    let is_binary = match (old_payload, new_payload) {
        (EntryPayload::Purged, _) | (_, EntryPayload::Purged) => {
            let _ = writeln!(patch, "--- {a_path}");
            let _ = writeln!(patch, "+++ {b_path}");
            let _ = writeln!(patch, "[purged]");
            false
        }
        (EntryPayload::Bytes(old_bytes), EntryPayload::Bytes(new_bytes)) => match l.kind {
            FileKind::File | FileKind::Symlink => {
                if is_binary_payload(&old_bytes) || is_binary_payload(&new_bytes) {
                    let _ = writeln!(patch, "Binary files {a_path} and {b_path} differ");
                    true
                } else {
                    let old_text = std::str::from_utf8(&old_bytes).unwrap_or("");
                    let new_text = std::str::from_utf8(&new_bytes).unwrap_or("");
                    let old_lines = split_diff_lines(old_text);
                    let new_lines = split_diff_lines(new_text);
                    let _ = writeln!(patch, "--- {a_path}");
                    let _ = writeln!(patch, "+++ {b_path}");
                    let ops = myers_diff_lines(&old_lines, &new_lines);
                    format_unified_hunks(&ops, context_lines, &mut patch);
                    false
                }
            }
            FileKind::Dir => false,
        },
    };

    Ok(Some(FileDiff {
        rel_path: l.rel_path.clone(),
        change: DiffChangeKind::Modified,
        old_kind: Some(l.kind),
        new_kind: Some(r.kind),
        old_mode: Some(l.mode),
        new_mode: Some(r.mode),
        old_size: Some(l.size),
        new_size: Some(r.size),
        old_hash: l.content_hash,
        new_hash: r.content_hash,
        is_binary,
        patch,
    }))
}

#[derive(Debug, Clone, Copy)]
enum LineEdit<'a> {
    Equal(&'a str),
    Delete(&'a str),
    Insert(&'a str),
}

fn myers_diff_lines<'a>(old: &[&'a str], new: &[&'a str]) -> Vec<LineEdit<'a>> {
    let mut prefix = 0usize;
    while prefix < old.len() && prefix < new.len() && old[prefix] == new[prefix] {
        prefix += 1;
    }
    let mut suffix = 0usize;
    while prefix + suffix < old.len()
        && prefix + suffix < new.len()
        && old[old.len() - 1 - suffix] == new[new.len() - 1 - suffix]
    {
        suffix += 1;
    }

    let mid_old = &old[prefix..old.len() - suffix];
    let mid_new = &new[prefix..new.len() - suffix];

    let mut out = Vec::with_capacity(old.len() + new.len());
    for &line in &old[..prefix] {
        out.push(LineEdit::Equal(line));
    }

    if !mid_old.is_empty() || !mid_new.is_empty() {
        if let Some(mid_ops) = myers_ses(mid_old, mid_new, MAX_MYERS_D) {
            out.extend(mid_ops);
        } else {
            for &line in mid_old {
                out.push(LineEdit::Delete(line));
            }
            for &line in mid_new {
                out.push(LineEdit::Insert(line));
            }
        }
    }

    for &line in &old[old.len() - suffix..] {
        out.push(LineEdit::Equal(line));
    }
    out
}

fn myers_ses<'a>(a: &[&'a str], b: &[&'a str], max_d: usize) -> Option<Vec<LineEdit<'a>>> {
    let n = a.len();
    let m = b.len();
    let limit = max_d.min(n + m);
    let offset = limit as isize;
    let width = 2 * limit + 1;
    let mut v = vec![0isize; width];
    let mut trace: Vec<Vec<isize>> = Vec::new();

    for d in 0..=limit {
        let d_isize = d as isize;
        for k in (-d_isize..=d_isize).step_by(2) {
            let idx = (k + offset) as usize;
            let mut x = if k == -d_isize
                || (k != d_isize && v[(k - 1 + offset) as usize] < v[(k + 1 + offset) as usize])
            {
                v[(k + 1 + offset) as usize]
            } else {
                v[(k - 1 + offset) as usize] + 1
            };
            let mut y = x - k;
            while (x as usize) < n && (y as usize) < m && a[x as usize] == b[y as usize] {
                x += 1;
                y += 1;
            }
            v[idx] = x;
            if x as usize >= n && y as usize >= m {
                trace.push(v[(offset - d_isize) as usize..=(offset + d_isize) as usize].to_vec());
                return Some(backtrack_myers(a, b, &trace));
            }
        }
        trace.push(v[(offset - d_isize) as usize..=(offset + d_isize) as usize].to_vec());
    }
    None
}

fn backtrack_myers<'a>(a: &[&'a str], b: &[&'a str], trace: &[Vec<isize>]) -> Vec<LineEdit<'a>> {
    let mut x = a.len() as isize;
    let mut y = b.len() as isize;
    let mut rev_ops = Vec::new();

    for d in (1..trace.len()).rev() {
        let prev_v = &trace[d - 1];
        let prev_offset = (d - 1) as isize;
        let k = x - y;
        let d_isize = d as isize;
        let prev_k = if k == -d_isize
            || (k != d_isize
                && prev_v[(k - 1 + prev_offset) as usize] < prev_v[(k + 1 + prev_offset) as usize])
        {
            k + 1
        } else {
            k - 1
        };
        let prev_x = prev_v[(prev_k + prev_offset) as usize];
        let prev_y = prev_x - prev_k;

        while x > prev_x && y > prev_y {
            x -= 1;
            y -= 1;
            rev_ops.push(LineEdit::Equal(a[x as usize]));
        }
        if x == prev_x {
            y -= 1;
            rev_ops.push(LineEdit::Insert(b[y as usize]));
        } else {
            x -= 1;
            rev_ops.push(LineEdit::Delete(a[x as usize]));
        }
    }

    while x > 0 && y > 0 {
        x -= 1;
        y -= 1;
        rev_ops.push(LineEdit::Equal(a[x as usize]));
    }
    rev_ops.reverse();
    rev_ops
}

fn format_unified_hunks(ops: &[LineEdit<'_>], context_lines: usize, out: &mut String) {
    let mut change_indices = Vec::new();
    for (idx, op) in ops.iter().enumerate() {
        if !matches!(op, LineEdit::Equal(_)) {
            change_indices.push(idx);
        }
    }
    if change_indices.is_empty() {
        return;
    }

    let mut old_pos = vec![1usize; ops.len() + 1];
    let mut new_pos = vec![1usize; ops.len() + 1];
    for (idx, op) in ops.iter().enumerate() {
        old_pos[idx + 1] =
            old_pos[idx] + usize::from(matches!(op, LineEdit::Equal(_) | LineEdit::Delete(_)));
        new_pos[idx + 1] =
            new_pos[idx] + usize::from(matches!(op, LineEdit::Equal(_) | LineEdit::Insert(_)));
    }

    let mut groups: Vec<(usize, usize)> = Vec::new();
    for idx in change_indices {
        let start = idx.saturating_sub(context_lines);
        let end = (idx + context_lines + 1).min(ops.len());
        if let Some(last) = groups.last_mut()
            && start <= last.1
        {
            last.1 = last.1.max(end);
        } else {
            groups.push((start, end));
        }
    }

    for (start, end) in groups {
        let old_count = old_pos[end] - old_pos[start];
        let new_count = new_pos[end] - new_pos[start];
        let old_start = if old_count == 0 {
            old_pos[start] - 1
        } else {
            old_pos[start]
        };
        let new_start = if new_count == 0 {
            new_pos[start] - 1
        } else {
            new_pos[start]
        };
        let _ = writeln!(
            out,
            "@@ -{old_start},{old_count} +{new_start},{new_count} @@"
        );
        for op in &ops[start..end] {
            match op {
                LineEdit::Equal(l) => write_diff_line(out, ' ', l),
                LineEdit::Delete(l) => write_diff_line(out, '-', l),
                LineEdit::Insert(l) => write_diff_line(out, '+', l),
            }
        }
    }
}

/// Maximum byte size (`2 MiB`) per side before [`compute_side_by_side_diff`] truncates input text.
pub const MAX_SIDE_BY_SIDE_DIFF_BYTES: usize = 2 * 1024 * 1024;

/// Maximum aligned row count (`4,000`) emitted by [`compute_side_by_side_diff`] before truncation.
pub const MAX_SIDE_BY_SIDE_DIFF_ROWS: usize = 4_000;

/// Line-level change kind for a single aligned row in [`SideBySideDiff`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SideBySideChangeKind {
    Equal,
    Modify,
    Add,
    Delete,
}

/// Single aligned row in a side-by-side comparison table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SideBySideRow {
    pub left_lineno: Option<usize>,
    pub left_text: Option<String>,
    pub right_lineno: Option<usize>,
    pub right_text: Option<String>,
    pub change_kind: SideBySideChangeKind,
}

/// Structured dual-column line diff returned by [`compute_side_by_side_diff`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SideBySideDiff {
    pub is_binary: bool,
    pub truncated: bool,
    pub left_total_lines: usize,
    pub right_total_lines: usize,
    pub added_lines: usize,
    pub deleted_lines: usize,
    pub modified_lines: usize,
    pub rows: Vec<SideBySideRow>,
}

fn floor_utf8_boundary(s: &str, max_bytes: usize) -> (&str, bool) {
    if s.len() <= max_bytes {
        return (s, false);
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    (&s[..end], true)
}

fn split_clean_lines(text: &str) -> Vec<&str> {
    if text.is_empty() {
        Vec::new()
    } else {
        text.lines().collect()
    }
}

/// Computes an aligned left/right side-by-side line diff between `old_bytes` and `new_bytes`.
///
/// - Accurately detects binary payloads (NUL bytes or invalid UTF-8) without breaking multi-byte UTF-8 Chinese text.
/// - Pairs consecutive deletion + insertion runs into [`SideBySideChangeKind::Modify`] rows while keeping
///   unpaired lines as [`SideBySideChangeKind::Delete`] or [`SideBySideChangeKind::Add`] with exact 1-based line numbers.
/// - Protects memory and UI rendering latency on huge files via UTF-8-safe byte and row truncation caps.
#[must_use]
pub fn compute_side_by_side_diff(old_bytes: &[u8], new_bytes: &[u8]) -> SideBySideDiff {
    if is_binary_payload(old_bytes) || is_binary_payload(new_bytes) {
        return SideBySideDiff {
            is_binary: true,
            ..SideBySideDiff::default()
        };
    }

    let old_full = std::str::from_utf8(old_bytes).unwrap_or("");
    let new_full = std::str::from_utf8(new_bytes).unwrap_or("");
    let (old_text, old_trunc) = floor_utf8_boundary(old_full, MAX_SIDE_BY_SIDE_DIFF_BYTES);
    let (new_text, new_trunc) = floor_utf8_boundary(new_full, MAX_SIDE_BY_SIDE_DIFF_BYTES);
    let mut truncated = old_trunc || new_trunc;

    let old_lines = split_clean_lines(old_text);
    let new_lines = split_clean_lines(new_text);
    let left_total_lines = old_lines.len();
    let right_total_lines = new_lines.len();

    let ops = myers_diff_lines(&old_lines, &new_lines);
    let mut rows = Vec::with_capacity(ops.len().min(MAX_SIDE_BY_SIDE_DIFF_ROWS));
    let mut l_no = 1usize;
    let mut r_no = 1usize;
    let mut added_lines = 0usize;
    let mut deleted_lines = 0usize;
    let mut modified_lines = 0usize;

    let mut idx = 0usize;
    while idx < ops.len() {
        match ops[idx] {
            LineEdit::Equal(line) => {
                if rows.len() < MAX_SIDE_BY_SIDE_DIFF_ROWS {
                    rows.push(SideBySideRow {
                        left_lineno: Some(l_no),
                        left_text: Some(line.to_owned()),
                        right_lineno: Some(r_no),
                        right_text: Some(line.to_owned()),
                        change_kind: SideBySideChangeKind::Equal,
                    });
                } else {
                    truncated = true;
                }
                l_no += 1;
                r_no += 1;
                idx += 1;
            }
            LineEdit::Delete(_) | LineEdit::Insert(_) => {
                let mut dels = Vec::new();
                let mut adds = Vec::new();
                while idx < ops.len() {
                    match ops[idx] {
                        LineEdit::Delete(d) => {
                            dels.push(d);
                            idx += 1;
                        }
                        LineEdit::Insert(a) => {
                            adds.push(a);
                            idx += 1;
                        }
                        LineEdit::Equal(_) => break,
                    }
                }
                let span = dels.len().max(adds.len());
                for k in 0..span {
                    match (dels.get(k).copied(), adds.get(k).copied()) {
                        (Some(d), Some(a)) => {
                            modified_lines += 1;
                            if rows.len() < MAX_SIDE_BY_SIDE_DIFF_ROWS {
                                rows.push(SideBySideRow {
                                    left_lineno: Some(l_no),
                                    left_text: Some(d.to_owned()),
                                    right_lineno: Some(r_no),
                                    right_text: Some(a.to_owned()),
                                    change_kind: SideBySideChangeKind::Modify,
                                });
                            } else {
                                truncated = true;
                            }
                            l_no += 1;
                            r_no += 1;
                        }
                        (Some(d), None) => {
                            deleted_lines += 1;
                            if rows.len() < MAX_SIDE_BY_SIDE_DIFF_ROWS {
                                rows.push(SideBySideRow {
                                    left_lineno: Some(l_no),
                                    left_text: Some(d.to_owned()),
                                    right_lineno: None,
                                    right_text: None,
                                    change_kind: SideBySideChangeKind::Delete,
                                });
                            } else {
                                truncated = true;
                            }
                            l_no += 1;
                        }
                        (None, Some(a)) => {
                            added_lines += 1;
                            if rows.len() < MAX_SIDE_BY_SIDE_DIFF_ROWS {
                                rows.push(SideBySideRow {
                                    left_lineno: None,
                                    left_text: None,
                                    right_lineno: Some(r_no),
                                    right_text: Some(a.to_owned()),
                                    change_kind: SideBySideChangeKind::Add,
                                });
                            } else {
                                truncated = true;
                            }
                            r_no += 1;
                        }
                        (None, None) => {}
                    }
                }
            }
        }
    }

    SideBySideDiff {
        is_binary: false,
        truncated,
        left_total_lines,
        right_total_lines,
        added_lines,
        deleted_lines,
        modified_lines,
        rows,
    }
}

/// Reads an optional CAS object read-only, substituting `b"[PURGED]\n"` when `hash` is tombstoned.
pub fn read_cas_or_tombstone_ro(
    state_dir: &Path,
    db: &MetaDb,
    hash: Option<&ContentHash>,
) -> Result<Vec<u8>> {
    let Some(h) = hash else {
        return Ok(Vec::new());
    };
    let cas_dir = state_dir.join("cas");
    match read_cas_object_ro(&cas_dir, h) {
        Ok(bytes) => Ok(bytes),
        Err(EpochError::NotFound(_)) if db.is_tombstoned(h)? => Ok(b"[PURGED]\n".to_vec()),
        Err(err) => Err(err),
    }
}

/// Result of comparing two revisions side-by-side for a selected file path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevisionSideBySideDiff {
    pub from_rev: String,
    pub to_rev: String,
    pub selected_path: Option<RelPath>,
    pub changed_files: Vec<FileDiff>,
    pub before_state: FileState,
    pub after_state: FileState,
    pub diff: SideBySideDiff,
}

/// Computes a strictly read-only side-by-side diff between `from_rev` and `to_rev` for
/// `selected_path` (defaulting to the first changed file when `selected_path` is `None`).
pub fn diff_revisions_side_by_side(
    state_dir: &Path,
    lower_dir: &Path,
    current_branch: &BranchId,
    from_rev: &str,
    to_rev: &str,
    selected_path: Option<&RelPath>,
) -> Result<RevisionSideBySideDiff> {
    let full = diff_revisions(state_dir, lower_dir, current_branch, from_rev, to_rev, &[])?;
    let target_rel = match selected_path.filter(|p| !p.is_root()) {
        Some(p) => Some(p.clone()),
        None => full.files.first().map(|f| f.rel_path.clone()),
    };

    let Some(rel) = target_rel else {
        return Ok(RevisionSideBySideDiff {
            from_rev: from_rev.to_owned(),
            to_rev: to_rev.to_owned(),
            selected_path: None,
            changed_files: full.files,
            before_state: FileState::default(),
            after_state: FileState::default(),
            diff: SideBySideDiff::default(),
        });
    };

    let from_spec = RevisionSpec::parse(from_rev)?;
    let to_spec = RevisionSpec::parse(to_rev)?;
    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
    let tombstones = db.tombstoned_hash_set()?;
    let cas_dir = state_dir.join("cas");

    let (left_entries, left_src) = resolve_diff_side(
        &db,
        state_dir,
        lower_dir,
        &cas_dir,
        &tombstones,
        current_branch,
        &from_spec,
    )?;
    let (right_entries, right_src) = resolve_diff_side(
        &db,
        state_dir,
        lower_dir,
        &cas_dir,
        &tombstones,
        current_branch,
        &to_spec,
    )?;

    let extract_side =
        |entries: &[TreeEntry], src: &ByteSource<'_>| -> Result<(FileState, Vec<u8>)> {
            let Some(te) = entries.iter().find(|e| e.rel_path == rel) else {
                return Ok((FileState::default(), Vec::new()));
            };
            let state = FileState {
                exists: true,
                kind: Some(te.kind),
                size: te.size,
                mode: te.mode,
                content_hash: te.content_hash,
            };
            if te.kind == FileKind::Dir {
                return Ok((state, Vec::new()));
            }
            let bytes = match src.read_entry_payload(te)? {
                EntryPayload::Bytes(b) => b,
                EntryPayload::Purged => b"[PURGED]\n".to_vec(),
            };
            Ok((state, bytes))
        };

    let (before_state, old_bytes) = extract_side(&left_entries, &left_src)?;
    let (after_state, new_bytes) = extract_side(&right_entries, &right_src)?;
    let diff = compute_side_by_side_diff(&old_bytes, &new_bytes);

    Ok(RevisionSideBySideDiff {
        from_rev: from_rev.to_owned(),
        to_rev: to_rev.to_owned(),
        selected_path: Some(rel),
        changed_files: full.files,
        before_state,
        after_state,
        diff,
    })
}

// ---------------------------------------------------------------------------
// Checkpoint, Restore / Rollback, Fork, and Atomic Materializer
// ---------------------------------------------------------------------------

/// Options for creating a named checkpoint on a branch.
#[derive(Debug, Clone, Default)]
pub struct CheckpointOptions {
    pub name: String,
    pub note: Option<String>,
    pub in_flight_handles: Vec<InFlightHandleInfo>,
    pub actor_id: Option<ActorId>,
    pub session_id: Option<SessionId>,
    pub tool: Option<ToolContext>,
    pub trust_level: Option<TrustLevel>,
    pub evidence: Option<EvidenceSource>,
}

/// Creates a named checkpoint using an already-open [`Journal`] (e.g. daemon online path).
pub fn create_checkpoint_with_journal(
    journal: &mut Journal,
    branch_id: &BranchId,
    opts: &CheckpointOptions,
) -> Result<CheckpointRecord> {
    validate_checkpoint_name(&opts.name)?;
    if journal
        .db()
        .get_checkpoint(branch_id, &opts.name)?
        .is_some()
    {
        return Err(EpochError::Conflict(format!(
            "checkpoint '{}' already exists on branch '{}'",
            opts.name, branch_id
        )));
    }

    let ev = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: fsutil::now_unix_ns(),
        actor_id: opts
            .actor_id
            .clone()
            .unwrap_or_else(|| ActorId::new("system:epochfs")),
        session_id: opts
            .session_id
            .clone()
            .unwrap_or_else(|| SessionId::new("checkpoint")),
        tool: opts
            .tool
            .clone()
            .unwrap_or_else(|| default_tool("checkpoint")),
        trust_level: opts.trust_level.unwrap_or(TrustLevel::L3),
        evidence: opts.evidence.unwrap_or(EvidenceSource::MountView),
        op: OpKind::Checkpoint,
        branch_id: branch_id.clone(),
        rel_path: RelPath::root(),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some(redact_str(&format!("checkpoint {}", opts.name))),
            checkpoint: Some(CheckpointEventMeta {
                name: opts.name.clone(),
                note: opts.note.as_deref().map(redact_str),
                in_flight_handles: opts.in_flight_handles.clone(),
            }),
            ..EventMeta::default()
        },
    };

    journal.commit(vec![ev])?;
    journal
        .db()
        .get_checkpoint(branch_id, &opts.name)?
        .ok_or_else(|| EpochError::Storage("checkpoint missing after commit".into()))
}

/// Opens the branch journal, creates a named checkpoint, and returns its [`CheckpointRecord`].
pub fn create_checkpoint(
    state_dir: &Path,
    branch_id: &BranchId,
    opts: &CheckpointOptions,
) -> Result<CheckpointRecord> {
    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let (mut journal, _) = Journal::open_for_branch(state_dir, branch_id)?;
    create_checkpoint_with_journal(&mut journal, branch_id, opts)
}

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

type RestoreMidOpHook<'a> = &'a mut dyn FnMut(&RelPath) -> Result<()>;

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
    restore_with_journal_inner(journal, work_dir, branch_id, cas, router, opts, None)
}

fn restore_with_journal_inner(
    journal: &mut Journal,
    work_dir: &Path,
    branch_id: &BranchId,
    cas: &CasStore,
    router: &PathRouter,
    opts: &RestoreOptions,
    mid_op_hook: Option<RestoreMidOpHook<'_>>,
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
    let all_current_by_path: BTreeMap<RelPath, TreeEntry> = current_all
        .iter()
        .map(|e| (e.rel_path.clone(), e.clone()))
        .collect();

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
    preflight_restore_targets(
        work_dir,
        router,
        &target_map,
        &all_current_by_path,
        &opts.paths,
    )?;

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

    let mut rollback_guard = RestoreRollbackGuard::new(work_dir, cas, &all_current_by_path)?;
    let mut skipped_git = false;
    let mut skipped_bypass = false;
    let receipt_res = journal.commit_restore_with_prepare(&intent, |_db, audit_seq| {
        let mat = materialize_tree_inner::<fn(&Path, &Path) -> io::Result<()>>(
            work_dir,
            cas,
            router,
            &target_list,
            &opts.paths,
            &tombstoned_paths,
            true,
            None,
            Some(&mut rollback_guard),
            mid_op_hook,
        );
        let mat = match mat {
            Ok(m) => m,
            Err(err) => {
                rollback_guard.rollback();
                return Err(err);
            }
        };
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
    });
    let receipt = match receipt_res {
        Ok(r) => {
            rollback_guard.disarm();
            r
        }
        Err(err) => {
            rollback_guard.rollback();
            return Err(err);
        }
    };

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

/// Options for creating a new workspace branch from a historical revision.
#[derive(Debug, Clone)]
pub struct ForkOptions {
    pub new_branch: String,
    pub source_rev: String,
    pub actor_id: Option<ActorId>,
    pub session_id: Option<SessionId>,
    pub tool: Option<ToolContext>,
    pub trust_level: Option<TrustLevel>,
    pub evidence: Option<EvidenceSource>,
}

struct ForkTempDirGuard {
    path: Option<PathBuf>,
}

impl ForkTempDirGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for ForkTempDirGuard {
    fn drop(&mut self) {
        if let Some(dir) = self.path.take() {
            let _ = fsutil::make_dir_writable_recursive(&dir);
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

/// Forks a new branch `opts.new_branch` from `opts.source_rev`, materializing its tree into
/// `<state_dir>/forks/<new_branch>` via atomic staging and committing `OpKind::Fork`.
pub fn fork_branch(
    state_dir: &Path,
    lower_dir: &Path,
    current_branch: &BranchId,
    opts: &ForkOptions,
) -> Result<BranchRecord> {
    validate_ws_id(&opts.new_branch)?;
    if opts.new_branch == "main" {
        return Err(EpochError::InvalidArgument(
            "cannot fork a branch named 'main'".into(),
        ));
    }
    let spec = RevisionSpec::parse(&opts.source_rev)?;
    if spec.target == RevisionTarget::Work {
        return Err(EpochError::InvalidArgument(
            "cannot fork from @work; commit or checkpoint first".into(),
        ));
    }

    crate::runtime::flush_live_engines_for_state_dir(state_dir)?;
    let (mut journal, _) = Journal::open_shared_writer(state_dir)?;
    let new_branch_id = BranchId::new(&opts.new_branch);
    if journal.db().get_branch(&new_branch_id)?.is_some() {
        return Err(EpochError::Conflict(format!(
            "branch '{}' already exists",
            opts.new_branch
        )));
    }

    let forks_dir = state_dir.join("forks");
    let final_fork_dir = forks_dir.join(&opts.new_branch);
    if fs::symlink_metadata(&final_fork_dir).is_ok() {
        return Err(EpochError::Conflict(format!(
            "fork directory already exists: {}",
            final_fork_dir.display()
        )));
    }

    let (parent_branch, parent_seq, entries) =
        resolve_db_revision(journal.db(), current_branch, &spec)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    let tombstones = journal.db().tombstoned_hash_set()?;
    verify_cas_for_entries_inner(&cas, &entries, Some((&tombstones, &opts.source_rev)))?;

    let (cow_source_branch, cow_source_dir) = if parent_branch.as_str() == "main"
        && current_branch.as_str() != "main"
        && lower_dir == state_dir.join("forks").join(current_branch.as_str())
    {
        (current_branch.clone(), lower_dir.to_path_buf())
    } else {
        (
            parent_branch.clone(),
            branch_work_dir(state_dir, lower_dir, &parent_branch),
        )
    };
    let source_head_entries = journal.db().list_tree_entries(&cow_source_branch)?;

    let snapshot_ignore_bytes = entries
        .iter()
        .find(|e| e.rel_path.as_str() == ".epochfsignore" && e.kind == FileKind::File)
        .and_then(|e| e.content_hash.as_ref())
        .map(|h| cas.get(h))
        .transpose()?;
    let snapshot_ignore_text = snapshot_ignore_bytes
        .as_deref()
        .map(|b| {
            std::str::from_utf8(b).map_err(|e| {
                EpochError::Storage(format!("invalid UTF-8 in snapshot .epochfsignore: {e}"))
            })
        })
        .transpose()?;
    let router = PathRouter::load_from_ignore_text(snapshot_ignore_text, true);
    fsutil::ensure_private_dir(&forks_dir, 0o700)?;
    let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_fork_dir = forks_dir.join(format!("{FORK_TMP_PREFIX}{}-{seq_id}", std::process::id()));
    fsutil::ensure_private_dir(&tmp_fork_dir, 0o755)?;
    let mut guard = ForkTempDirGuard::new(tmp_fork_dir.clone());

    materialize_tree_cow_hardlink(
        &tmp_fork_dir,
        &cas,
        &router,
        &entries,
        &cow_source_dir,
        &source_head_entries,
    )?;

    let fork_ev = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: fsutil::now_unix_ns(),
        actor_id: opts
            .actor_id
            .clone()
            .unwrap_or_else(|| ActorId::new("system:epochfs")),
        session_id: opts
            .session_id
            .clone()
            .unwrap_or_else(|| SessionId::new("fork")),
        tool: opts.tool.clone().unwrap_or_else(|| default_tool("fork")),
        trust_level: opts.trust_level.unwrap_or(TrustLevel::L3),
        evidence: opts.evidence.unwrap_or(EvidenceSource::MountView),
        op: OpKind::Fork,
        branch_id: new_branch_id.clone(),
        rel_path: RelPath::root(),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some(redact_str(&format!("fork {}", opts.source_rev))),
            fork: Some(ForkEventMeta {
                parent_branch,
                parent_seq,
                source_rev: opts.source_rev.clone(),
            }),
            ..EventMeta::default()
        },
    };

    journal.commit_fork_with_dir(&tmp_fork_dir, &final_fork_dir, fork_ev)?;
    guard.disarm();

    journal
        .db()
        .get_branch(&new_branch_id)?
        .ok_or_else(|| EpochError::Storage("branch missing after fork commit".into()))
}

pub(crate) struct MaterializeOutcome {
    pub skipped_git: bool,
    pub skipped_bypass: bool,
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

fn verify_cas_for_entries(cas: &CasStore, entries: &[TreeEntry]) -> Result<()> {
    verify_cas_for_entries_inner(cas, entries, None)
}

fn verify_cas_for_entries_inner(
    cas: &CasStore,
    entries: &[TreeEntry],
    fork_ctx: Option<(&HashSet<ContentHash>, &str)>,
) -> Result<()> {
    for entry in entries {
        if matches!(entry.kind, FileKind::File | FileKind::Symlink) {
            let hash = entry.content_hash.ok_or_else(|| {
                EpochError::Storage(format!(
                    "missing content_hash for {} '{}'",
                    match entry.kind {
                        FileKind::File => "file",
                        FileKind::Symlink => "symlink",
                        FileKind::Dir => "dir",
                    },
                    entry.rel_path
                ))
            })?;
            if let Some((tombstones, source_rev)) = fork_ctx
                && !cas.contains(&hash)
            {
                if tombstones.contains(&hash) {
                    return Err(EpochError::NotFound(format!(
                        "cannot fork from '{source_rev}': CAS blob for '{}' ({hash}) was reclaimed by GC/purge (refusing incomplete branch)",
                        entry.rel_path
                    )));
                }
                return Err(EpochError::NotFound(format!(
                    "cannot fork from '{source_rev}': missing CAS blob for '{}' ({hash})",
                    entry.rel_path
                )));
            }
            if !cas.verify(&hash)? {
                return Err(EpochError::Storage(format!(
                    "CAS object integrity verification failed for '{}' ({hash})",
                    entry.rel_path
                )));
            }
        }
    }
    Ok(())
}

fn preflight_restore_targets(
    work_dir: &Path,
    router: &PathRouter,
    target_map: &BTreeMap<RelPath, TreeEntry>,
    current_by_path: &BTreeMap<RelPath, TreeEntry>,
    paths_filter: &[RelPath],
) -> Result<()> {
    for (rel_path, entry) in target_map {
        match router.route(rel_path) {
            PathRoute::GitProtected | PathRoute::Bypassed { .. } => continue,
            PathRoute::Tracked => {}
        }

        let mut all_ancestors_exist_as_dirs = true;
        for anc in ancestor_rel_paths(rel_path) {
            let abs_anc = work_dir.join(anc.as_str());
            let anc_selected = paths_filter.is_empty() || matches_path_filter(&anc, paths_filter);
            if let Some(anc_target) = target_map.get(&anc)
                && anc_target.kind != FileKind::Dir
            {
                return Err(EpochError::Conflict(format!(
                    "expected directory at '{}': target ancestor '{}' is {:?}",
                    abs_anc.display(),
                    anc,
                    anc_target.kind
                )));
            }
            let can_replace_anc = target_map.contains_key(&anc) && anc_selected;
            if !can_replace_anc
                && let Some(cur_anc) = current_by_path.get(&anc)
                && cur_anc.kind != FileKind::Dir
            {
                return Err(EpochError::Conflict(format!(
                    "expected directory at '{}': ancestor '{}' is currently {:?} (include '{}' in --paths or restore the full tree)",
                    abs_anc.display(),
                    anc,
                    cur_anc.kind,
                    anc
                )));
            }
            if all_ancestors_exist_as_dirs {
                match fs::symlink_metadata(&abs_anc) {
                    Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => {}
                    Ok(_) => {
                        if !can_replace_anc {
                            return Err(EpochError::Conflict(format!(
                                "expected directory at '{}': ancestor '{}' exists on disk as a non-directory (include '{}' in --paths or restore the full tree)",
                                abs_anc.display(),
                                anc,
                                anc
                            )));
                        }
                        all_ancestors_exist_as_dirs = false;
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        all_ancestors_exist_as_dirs = false;
                    }
                    Err(e) => return Err(EpochError::Io(e)),
                }
            }
        }

        if entry.kind != FileKind::Dir && all_ancestors_exist_as_dirs {
            let abs = work_dir.join(rel_path.as_str());
            match fs::symlink_metadata(&abs) {
                Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => {
                    if dir_contains_protected_entry(&abs, rel_path.as_str(), router)? {
                        return Err(EpochError::Conflict(format!(
                            "cannot replace directory '{}' with {:?}: contains protected or ignored entries",
                            rel_path, entry.kind
                        )));
                    }
                }
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(EpochError::Io(e)),
            }
        }
    }
    Ok(())
}

fn dir_contains_protected_entry(dir: &Path, rel_prefix: &str, router: &PathRouter) -> Result<bool> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let os_name = entry.file_name();
        let Some(name) = os_name.to_str() else {
            return Ok(true);
        };
        if is_internal_promote_name(name) {
            continue;
        }
        let rel_str = format!("{rel_prefix}/{name}");
        let rel_path = RelPath::new(&rel_str)?;
        match router.route(&rel_path) {
            PathRoute::GitProtected | PathRoute::Bypassed { .. } => return Ok(true),
            PathRoute::Tracked => {}
        }
        let meta = fs::symlink_metadata(entry.path())?;
        if !meta.file_type().is_symlink()
            && meta.is_dir()
            && dir_contains_protected_entry(&entry.path(), &rel_str, router)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn materialize_tree_for_recovery(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    skip_paths: &HashSet<RelPath>,
) -> Result<MaterializeOutcome> {
    materialize_tree_inner::<fn(&Path, &Path) -> io::Result<()>>(
        work_dir,
        cas,
        router,
        target_entries,
        &[],
        skip_paths,
        false,
        None,
        None,
        None,
    )
}

#[cfg_attr(not(unix), allow(dead_code))]
struct CowHardlinkSource<'a, F> {
    source_dir: &'a Path,
    head_entries: BTreeMap<RelPath, &'a TreeEntry>,
    hard_link_fn: F,
}

/// Materializes `target_entries` into `work_dir`, hardlinking unchanged regular files from
/// `source_lower_dir` when `source_head_entries` and on-disk metadata match, and transparently
/// falling back to physical CAS byte copies on divergence or `hard_link` failure (`EXDEV`,
/// `EMLINK`, etc.). Never hardlinks files inside `cas/`.
pub fn materialize_tree_cow_hardlink(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    source_lower_dir: &Path,
    source_head_entries: &[TreeEntry],
) -> Result<()> {
    materialize_tree_cow_hardlink_with(
        work_dir,
        cas,
        router,
        target_entries,
        source_lower_dir,
        source_head_entries,
        |src, dst| fs::hard_link(src, dst),
    )
}

fn materialize_tree_cow_hardlink_with<F>(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    source_lower_dir: &Path,
    source_head_entries: &[TreeEntry],
    hard_link_fn: F,
) -> Result<()>
where
    F: Fn(&Path, &Path) -> io::Result<()>,
{
    let mut head_map = BTreeMap::new();
    for entry in source_head_entries {
        head_map.insert(entry.rel_path.clone(), entry);
    }
    let cow = CowHardlinkSource {
        source_dir: source_lower_dir,
        head_entries: head_map,
        hard_link_fn,
    };
    materialize_tree_inner(
        work_dir,
        cas,
        router,
        target_entries,
        &[],
        &HashSet::new(),
        false,
        Some(&cow),
        None,
        None,
    )?;
    Ok(())
}

enum RestoreUndoOp {
    RemoveCreatedFileOrSymlink(PathBuf),
    RemoveCreatedDir(PathBuf),
    RestoreFile {
        path: PathBuf,
        backup: Option<PathBuf>,
        mode: u32,
        atime: PendingFileTime,
        mtime: PendingFileTime,
    },
    RestoreSymlink {
        path: PathBuf,
        target: Vec<u8>,
    },
    RestoreDir {
        path: PathBuf,
        mode: u32,
        atime: PendingFileTime,
        mtime: PendingFileTime,
    },
    RestoreModeAndTimes {
        path: PathBuf,
        is_dir: bool,
        mode: u32,
        atime: PendingFileTime,
        mtime: PendingFileTime,
    },
}

struct BackupTempDir {
    path: PathBuf,
}

impl BackupTempDir {
    fn new() -> Result<Self> {
        let base = std::env::temp_dir();
        for _ in 0..64 {
            let seq = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let candidate = base.join(format!("epochfs-restore-rb.{}.{seq}", std::process::id()));
            #[cfg_attr(not(unix), allow(unused_mut))]
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&candidate) {
                Ok(()) => return Ok(Self { path: candidate }),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(EpochError::Io(e)),
            }
        }
        Err(EpochError::Storage(
            "failed to allocate unique restore rollback backup directory".into(),
        ))
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for BackupTempDir {
    fn drop(&mut self) {
        let _ = fsutil::make_dir_writable_recursive(&self.path);
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct RestoreRollbackGuard<'a> {
    work_dir: &'a Path,
    cas: &'a CasStore,
    current_by_path: &'a BTreeMap<RelPath, TreeEntry>,
    backup_dir: Option<BackupTempDir>,
    next_id: u64,
    undo_ops: Vec<RestoreUndoOp>,
    armed: bool,
}

impl<'a> RestoreRollbackGuard<'a> {
    fn new(
        work_dir: &'a Path,
        cas: &'a CasStore,
        current_by_path: &'a BTreeMap<RelPath, TreeEntry>,
    ) -> Result<Self> {
        Ok(Self {
            work_dir,
            cas,
            current_by_path,
            backup_dir: None,
            next_id: 1,
            undo_ops: Vec::new(),
            armed: true,
        })
    }

    fn ensure_backup_dir(&mut self) -> Result<&Path> {
        if self.backup_dir.is_none() {
            self.backup_dir = Some(BackupTempDir::new()?);
        }
        Ok(self.backup_dir.as_ref().expect("initialized").path())
    }

    fn extract_times(meta: &fs::Metadata) -> (PendingFileTime, PendingFileTime) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            (
                PendingFileTime::Exact {
                    secs: meta.atime(),
                    nsecs: meta.atime_nsec(),
                },
                PendingFileTime::Exact {
                    secs: meta.mtime(),
                    nsecs: meta.mtime_nsec(),
                },
            )
        }
        #[cfg(not(unix))]
        {
            (
                meta.accessed()
                    .map(PendingFileTime::from_system_time)
                    .unwrap_or(PendingFileTime::Omit),
                meta.modified()
                    .map(PendingFileTime::from_system_time)
                    .unwrap_or(PendingFileTime::Omit),
            )
        }
    }

    fn backup_before_replace(&mut self, path: &Path) -> Result<()> {
        match fs::symlink_metadata(path) {
            Err(e) if e.kind() == ErrorKind::NotFound => {
                self.undo_ops
                    .push(RestoreUndoOp::RemoveCreatedFileOrSymlink(
                        path.to_path_buf(),
                    ));
                Ok(())
            }
            Err(e) => Err(EpochError::Io(e)),
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    let target = fs::read_link(path)?.into_os_string().into_encoded_bytes();
                    self.undo_ops.push(RestoreUndoOp::RestoreSymlink {
                        path: path.to_path_buf(),
                        target,
                    });
                    return Ok(());
                }
                if !meta.is_file() {
                    return Err(EpochError::Storage(format!(
                        "unexpected non-regular entry at '{}'",
                        path.display()
                    )));
                }
                let mode = metadata_mode(&meta) & 0o7777;
                let (atime, mtime) = Self::extract_times(&meta);
                let backup = if meta.len() > 0 {
                    let id = self.next_id;
                    self.next_id += 1;
                    let bdir = self.ensure_backup_dir()?;
                    let bpath = bdir.join(format!("b.{id}"));
                    let mut opts = OpenOptions::new();
                    opts.read(true);
                    fsutil::open_nofollow(&mut opts);
                    let mut src = match opts.open(path) {
                        Ok(f) => f,
                        Err(e) if e.kind() == ErrorKind::PermissionDenied => {
                            let cas_backup = path
                                .strip_prefix(self.work_dir)
                                .ok()
                                .and_then(|rel| rel.to_str())
                                .and_then(|s| RelPath::new(s).ok())
                                .and_then(|rel| self.current_by_path.get(&rel))
                                .filter(|cur| cur.kind == FileKind::File && cur.size == meta.len())
                                .and_then(|cur| cur.content_hash)
                                .and_then(|h| self.cas.open_object(&h).ok());
                            if let Some(cas_file) = cas_backup {
                                cas_file
                            } else if fsutil::metadata_nlink(&meta) > 1 {
                                // Never chmod a shared hardlink inode on permission error.
                                return Err(EpochError::Io(e));
                            } else {
                                fsutil::set_path_mode(path, mode | 0o400)?;
                                let opened = opts.open(path);
                                let _ = fsutil::set_path_mode(path, mode);
                                opened?
                            }
                        }
                        Err(e) => return Err(EpochError::Io(e)),
                    };
                    let mut dst = OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&bpath)?;
                    if let Err(err) = io::copy(&mut src, &mut dst) {
                        drop(dst);
                        let _ = fsutil::remove_if_exists(&bpath);
                        return Err(EpochError::Io(err));
                    }
                    Some(bpath)
                } else {
                    None
                };
                self.undo_ops.push(RestoreUndoOp::RestoreFile {
                    path: path.to_path_buf(),
                    backup,
                    mode,
                    atime,
                    mtime,
                });
                Ok(())
            }
        }
    }

    fn record_created_dir(&mut self, path: &Path) {
        self.undo_ops
            .push(RestoreUndoOp::RemoveCreatedDir(path.to_path_buf()));
    }

    fn snapshot_dir_for_remove(path: &Path) -> Result<RestoreUndoOp> {
        let meta = fs::symlink_metadata(path)?;
        let mode = metadata_mode(&meta) & 0o7777;
        let (atime, mtime) = Self::extract_times(&meta);
        Ok(RestoreUndoOp::RestoreDir {
            path: path.to_path_buf(),
            mode,
            atime,
            mtime,
        })
    }

    fn record_removed_dir_op(&mut self, op: RestoreUndoOp) {
        self.undo_ops.push(op);
    }

    fn record_mode_change(&mut self, path: &Path, meta: &fs::Metadata) {
        let mode = metadata_mode(meta) & 0o7777;
        let (atime, mtime) = Self::extract_times(meta);
        self.undo_ops.push(RestoreUndoOp::RestoreModeAndTimes {
            path: path.to_path_buf(),
            is_dir: meta.is_dir(),
            mode,
            atime,
            mtime,
        });
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.undo_ops.clear();
        self.backup_dir.take();
    }

    fn rollback(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let ops = std::mem::take(&mut self.undo_ops);
        for op in ops.into_iter().rev() {
            Self::apply_undo_op(op);
        }
        self.backup_dir.take();
    }

    fn apply_undo_op(op: RestoreUndoOp) {
        match op {
            RestoreUndoOp::RemoveCreatedFileOrSymlink(path) => {
                let parent = path.parent().unwrap_or_else(|| Path::new("."));
                let _dir_guard = fsutil::TempWritableDirGuard::acquire(parent).ok();
                clear_non_unix_readonly(&path);
                let _ = fs::remove_file(&path);
            }
            RestoreUndoOp::RemoveCreatedDir(path) => {
                let parent = path.parent().unwrap_or_else(|| Path::new("."));
                let _dir_guard = fsutil::TempWritableDirGuard::acquire(parent).ok();
                let _ = fs::remove_dir(&path);
            }
            RestoreUndoOp::RestoreDir {
                path,
                mode,
                atime,
                mtime,
            } => {
                let parent = path.parent().unwrap_or_else(|| Path::new("."));
                let _dir_guard = fsutil::TempWritableDirGuard::acquire(parent).ok();
                if fs::create_dir(&path).is_ok() {
                    let _ = apply_dir_mode_and_times(&path, mode, atime, mtime);
                }
            }
            RestoreUndoOp::RestoreFile {
                path,
                backup,
                mode,
                atime,
                mtime,
            } => {
                let parent = path.parent().unwrap_or_else(|| Path::new("."));
                let _dir_guard = fsutil::TempWritableDirGuard::acquire(parent).ok();
                let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
                let tmp_path = parent.join(format!(
                    "{PROMOTE_PREFIX}rb.{}.{seq_id}",
                    std::process::id()
                ));
                let mut opts = OpenOptions::new();
                opts.read(true).write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    opts.mode(0o600);
                }
                fsutil::open_nofollow(&mut opts);
                if let Ok(mut tmp_file) = opts.open(&tmp_path) {
                    let copy_ok = match backup {
                        Some(ref bpath) => match fs::File::open(bpath) {
                            Ok(mut src) => io::copy(&mut src, &mut tmp_file).is_ok(),
                            Err(_) => false,
                        },
                        None => true,
                    };
                    if copy_ok {
                        let _ = tmp_file.sync_all();
                        let _ = apply_file_times(&tmp_file, atime, mtime);
                        let _ = fsutil::set_file_mode(&tmp_file, mode);
                        drop(tmp_file);
                        clear_non_unix_readonly(&path);
                        if fs::rename(&tmp_path, &path).is_ok() {
                            let _ = fsutil::fsync_dir(parent);
                            return;
                        }
                    } else {
                        drop(tmp_file);
                    }
                    let _ = fsutil::remove_if_exists(&tmp_path);
                }
            }
            RestoreUndoOp::RestoreSymlink { path, target } => {
                let parent = path.parent().unwrap_or_else(|| Path::new("."));
                let _dir_guard = fsutil::TempWritableDirGuard::acquire(parent).ok();
                clear_non_unix_readonly(&path);
                let _ = fs::remove_file(&path);
                let _ = promote_symlink(parent, &path, &target);
            }
            RestoreUndoOp::RestoreModeAndTimes {
                path,
                is_dir,
                mode,
                atime,
                mtime,
            } => {
                if is_dir {
                    let _ = apply_dir_mode_and_times(&path, mode, atime, mtime);
                } else {
                    let mut opts = OpenOptions::new();
                    opts.read(true);
                    fsutil::open_nofollow(&mut opts);
                    if let Ok(f) = opts.open(&path) {
                        let _ = apply_file_times(&f, atime, mtime);
                    }
                    let _ = fsutil::set_path_mode(&path, mode);
                }
            }
        }
    }
}

impl Drop for RestoreRollbackGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.rollback();
        }
    }
}

fn clear_non_unix_readonly(path: &Path) {
    #[cfg(not(unix))]
    let _ = fsutil::clear_non_unix_readonly_path(path);
    #[cfg(unix)]
    let _ = path;
}

fn apply_dir_mode_and_times(
    dir: &Path,
    mode: u32,
    atime: PendingFileTime,
    mtime: PendingFileTime,
) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        if let Ok(dir_fd) = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(dir)
        {
            let _ = apply_file_times(&dir_fd, atime, mtime);
        }
    }
    #[cfg(not(unix))]
    let _ = (atime, mtime);
    fsutil::set_path_mode(dir, mode).map_err(crate::staging::epoch_error_to_io)
}

#[allow(clippy::too_many_arguments)]
fn materialize_tree_inner<F>(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    paths_filter: &[RelPath],
    skip_paths: &HashSet<RelPath>,
    allow_failpoint: bool,
    cow_source: Option<&CowHardlinkSource<'_, F>>,
    mut rollback: Option<&mut RestoreRollbackGuard<'_>>,
    mut mid_op_hook: Option<RestoreMidOpHook<'_>>,
) -> Result<MaterializeOutcome>
where
    F: Fn(&Path, &Path) -> io::Result<()>,
{
    let mut target_map: BTreeMap<RelPath, &TreeEntry> = BTreeMap::new();
    for entry in target_entries {
        if skip_paths.contains(&entry.rel_path) {
            continue;
        }
        match router.route(&entry.rel_path) {
            PathRoute::GitProtected | PathRoute::Bypassed { .. } => continue,
            PathRoute::Tracked => {}
        }
        target_map.insert(entry.rel_path.clone(), entry);
    }

    let mut dirs_to_restore: BTreeMap<PathBuf, u32> = BTreeMap::new();
    let mut outcome = MaterializeOutcome {
        skipped_git: false,
        skipped_bypass: false,
    };
    let mut removed_count = 0usize;

    // 1. Prune tracked entries on disk that are absent from `target_map` or have a different FileKind.
    clean_work_dir_recursive(
        work_dir,
        work_dir,
        "",
        router,
        &target_map,
        paths_filter,
        skip_paths,
        &mut dirs_to_restore,
        &mut outcome,
        &mut removed_count,
        rollback.as_deref_mut(),
    )?;

    // 2. Ensure parent directories and target directories exist top-down.
    let mut target_dirs: Vec<&TreeEntry> = target_map
        .values()
        .copied()
        .filter(|e| e.kind == FileKind::Dir)
        .collect();
    target_dirs.sort_by_key(|e| (path_depth(&e.rel_path), e.rel_path.clone()));

    for dir_entry in &target_dirs {
        let abs = work_dir.join(dir_entry.rel_path.as_str());
        ensure_target_dir(
            &abs,
            dir_entry.mode,
            &mut dirs_to_restore,
            rollback.as_deref_mut(),
        )?;
    }

    // Also ensure ancestor directories for all target Files/Symlinks (e.g. subset restore).
    for entry in target_map.values() {
        if entry.kind != FileKind::Dir {
            for anc in ancestor_rel_paths(&entry.rel_path) {
                let abs_anc = work_dir.join(anc.as_str());
                if let Some(dir_entry) = target_map.get(&anc) {
                    ensure_target_dir(
                        &abs_anc,
                        dir_entry.mode,
                        &mut dirs_to_restore,
                        rollback.as_deref_mut(),
                    )?;
                } else {
                    ensure_writable_ancestor_dir(
                        &abs_anc,
                        &mut dirs_to_restore,
                        rollback.as_deref_mut(),
                    )?;
                }
            }
        }
    }

    let armed_restore_fp = allow_failpoint && failpoint::armed(failpoint::RESTORE_MID_APPLY);
    let planned_file_ops = if armed_restore_fp {
        let mut count = 0usize;
        for entry in target_map.values() {
            match entry.kind {
                FileKind::Dir => {}
                FileKind::File => {
                    let abs = work_dir.join(entry.rel_path.as_str());
                    if let Some(hash) = entry.content_hash {
                        let matches = file_matches_target(&abs, entry, &hash).unwrap_or(false)
                            && fs::symlink_metadata(&abs)
                                .map(|m| metadata_mode(&m) == (entry.mode & 0o7777))
                                .unwrap_or(false);
                        if !matches {
                            count += 1;
                        }
                    }
                }
                FileKind::Symlink => {
                    let abs = work_dir.join(entry.rel_path.as_str());
                    if let Some(hash) = entry.content_hash
                        && let Ok(bytes) = cas.get(&hash)
                        && !symlink_matches_target(&abs, &bytes).unwrap_or(false)
                    {
                        count += 1;
                    }
                }
            }
        }
        count
    } else {
        0
    };
    if armed_restore_fp && planned_file_ops == 0 && removed_count > 0 {
        failpoint::hit(failpoint::RESTORE_MID_APPLY);
    }
    let trigger_after = (planned_file_ops / 2).max(1);
    let mut applied_file_ops = 0usize;

    let cow_root_valid = cow_source.is_some_and(|cow| {
        cow.source_dir != work_dir
            && !cow.source_dir.starts_with(cas.cas_dir())
            && fsutil::is_real_dir(cow.source_dir).unwrap_or(false)
    });
    let mut verified_cow_dirs: HashMap<PathBuf, bool> = HashMap::new();
    let mut hardlinked_parent_dirs: BTreeSet<PathBuf> = BTreeSet::new();

    // 3. Materialize Files and Symlinks atomically via hardlink CoW or temp file/symlink + fsync + rename.
    for entry in target_map.values() {
        if let Some(hook) = mid_op_hook.as_deref_mut() {
            hook(&entry.rel_path)?;
        }
        let mut mutated = false;
        match entry.kind {
            FileKind::Dir => {}
            FileKind::File => {
                let abs = work_dir.join(entry.rel_path.as_str());
                let parent = abs.parent().unwrap_or(work_dir);
                ensure_dir_writable_temporarily(
                    parent,
                    &mut dirs_to_restore,
                    rollback.as_deref_mut(),
                )?;
                let hash = entry.content_hash.ok_or_else(|| {
                    EpochError::Storage(format!("missing content_hash for '{}'", entry.rel_path))
                })?;

                let hardlinked = if let Some(cow) = cow_source
                    && cow_root_valid
                {
                    try_cow_hardlink_entry(
                        cow,
                        cas,
                        entry,
                        &hash,
                        parent,
                        &abs,
                        &mut verified_cow_dirs,
                    )
                } else {
                    false
                };

                if hardlinked {
                    hardlinked_parent_dirs.insert(parent.to_path_buf());
                    mutated = true;
                } else if file_matches_target(&abs, entry, &hash)? {
                    if let Ok(meta) = fs::symlink_metadata(&abs)
                        && metadata_mode(&meta) != (entry.mode & 0o7777)
                    {
                        if let Some(rb) = rollback.as_deref_mut() {
                            rb.record_mode_change(&abs, &meta);
                        }
                        let detached = if fsutil::metadata_nlink(&meta) > 1 {
                            fsutil::break_hardlink_if_shared_with_fallback(
                                &abs,
                                Some(&|| {
                                    cas.open_object(&hash)
                                        .map_err(crate::staging::epoch_error_to_io)
                                }),
                            )?
                        } else {
                            false
                        };
                        if detached {
                            let mut ro_opts = OpenOptions::new();
                            ro_opts.read(true);
                            fsutil::open_nofollow(&mut ro_opts);
                            match ro_opts.open(&abs) {
                                Ok(f) => f.sync_all()?,
                                Err(e) if e.kind() == ErrorKind::PermissionDenied => {}
                                Err(e) => return Err(EpochError::Io(e)),
                            }
                            hardlinked_parent_dirs.insert(parent.to_path_buf());
                        }
                        fsutil::set_path_mode(&abs, entry.mode)?;
                        mutated = true;
                    }
                } else {
                    if let Some(rb) = rollback.as_deref_mut() {
                        rb.backup_before_replace(&abs)?;
                    }
                    promote_cas_file_copy(cas, &hash, parent, &abs, entry.mode)?;
                    mutated = true;
                }
            }
            FileKind::Symlink => {
                let abs = work_dir.join(entry.rel_path.as_str());
                let parent = abs.parent().unwrap_or(work_dir);
                ensure_dir_writable_temporarily(
                    parent,
                    &mut dirs_to_restore,
                    rollback.as_deref_mut(),
                )?;
                let hash = entry.content_hash.ok_or_else(|| {
                    EpochError::Storage(format!("missing content_hash for '{}'", entry.rel_path))
                })?;
                let target_bytes = cas.get(&hash)?;
                if !symlink_matches_target(&abs, &target_bytes)? {
                    if let Some(rb) = rollback.as_deref_mut() {
                        rb.backup_before_replace(&abs)?;
                    }
                    promote_symlink(parent, &abs, &target_bytes)?;
                    mutated = true;
                }
            }
        }
        if armed_restore_fp && mutated {
            applied_file_ops += 1;
            if applied_file_ops >= trigger_after {
                failpoint::hit(failpoint::RESTORE_MID_APPLY);
            }
        }
    }

    for dir_path in &hardlinked_parent_dirs {
        fsutil::fsync_dir(dir_path)?;
    }

    // 4. Restore directory permissions bottom-up (deepest paths first).
    let mut restore_list: Vec<(PathBuf, u32)> = dirs_to_restore.into_iter().collect();
    restore_list.sort_by(|a, b| {
        b.0.components()
            .count()
            .cmp(&a.0.components().count())
            .then_with(|| b.0.cmp(&a.0))
    });
    for (dir_path, mode) in restore_list {
        if let Ok(meta) = fs::symlink_metadata(&dir_path)
            && !meta.file_type().is_symlink()
            && meta.is_dir()
            && (metadata_mode(&meta) & 0o7777) != (mode & 0o7777)
        {
            if let Some(rb) = rollback.as_deref_mut() {
                rb.record_mode_change(&dir_path, &meta);
            }
            fsutil::set_path_mode(&dir_path, mode)?;
        }
    }

    Ok(outcome)
}

#[allow(clippy::too_many_arguments)]
fn clean_work_dir_recursive(
    work_dir: &Path,
    dir: &Path,
    rel_prefix: &str,
    router: &PathRouter,
    target_map: &BTreeMap<RelPath, &TreeEntry>,
    paths_filter: &[RelPath],
    skip_paths: &HashSet<RelPath>,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
    outcome: &mut MaterializeOutcome,
    removed_count: &mut usize,
    mut rollback: Option<&mut RestoreRollbackGuard<'_>>,
) -> Result<bool> {
    let mut kept_any_child = false;
    let mut entries = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        entries.push((entry.file_name(), entry.path()));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    for (os_name, abs_path) in entries {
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
        if skip_paths.contains(&rel_path) {
            kept_any_child = true;
            continue;
        }
        match router.route(&rel_path) {
            PathRoute::GitProtected => {
                outcome.skipped_git = true;
                kept_any_child = true;
                continue;
            }
            PathRoute::Bypassed { .. } => {
                outcome.skipped_bypass = true;
                kept_any_child = true;
                continue;
            }
            PathRoute::Tracked => {}
        }

        let in_filter = matches_path_filter(&rel_path, paths_filter);
        let could_contain_filter = in_filter || path_is_ancestor_of_any(&rel_path, paths_filter);

        let meta = fs::symlink_metadata(&abs_path)?;
        let ft = meta.file_type();
        if ft.is_dir() {
            if !could_contain_filter {
                kept_any_child = true;
                continue;
            }
            let child_kept = clean_work_dir_recursive(
                work_dir,
                &abs_path,
                &rel_str,
                router,
                target_map,
                paths_filter,
                skip_paths,
                dirs_to_restore,
                outcome,
                removed_count,
                rollback.as_deref_mut(),
            )?;
            let expected_dir = target_map
                .get(&rel_path)
                .is_some_and(|e| e.kind == FileKind::Dir);
            if in_filter && !expected_dir && !child_kept {
                ensure_dir_writable_temporarily(dir, dirs_to_restore, rollback.as_deref_mut())?;
                let dir_undo = if rollback.is_some() {
                    Some(RestoreRollbackGuard::snapshot_dir_for_remove(&abs_path)?)
                } else {
                    None
                };
                ensure_dir_writable_temporarily(
                    &abs_path,
                    dirs_to_restore,
                    rollback.as_deref_mut(),
                )?;
                match fs::remove_dir(&abs_path) {
                    Ok(()) => {
                        dirs_to_restore.remove(&abs_path);
                        if let (Some(rb), Some(op)) = (rollback.as_deref_mut(), dir_undo) {
                            rb.record_removed_dir_op(op);
                        }
                    }
                    Err(e) if e.kind() == ErrorKind::DirectoryNotEmpty => {
                        kept_any_child = true;
                    }
                    Err(e) => return Err(EpochError::Io(e)),
                }
            } else {
                kept_any_child = true;
            }
        } else {
            if !in_filter {
                kept_any_child = true;
                continue;
            }
            let disk_kind = if ft.is_symlink() {
                FileKind::Symlink
            } else {
                FileKind::File
            };
            let matches_kind = target_map
                .get(&rel_path)
                .is_some_and(|e| e.kind == disk_kind);
            if !matches_kind {
                ensure_dir_writable_temporarily(dir, dirs_to_restore, rollback.as_deref_mut())?;
                if let Some(rb) = rollback.as_deref_mut() {
                    rb.backup_before_replace(&abs_path)?;
                }
                clear_non_unix_readonly(&abs_path);
                fs::remove_file(&abs_path)?;
                *removed_count += 1;
            } else {
                kept_any_child = true;
            }
        }
    }
    let _ = work_dir;
    Ok(kept_any_child)
}

fn path_is_ancestor_of_any(candidate: &RelPath, paths: &[RelPath]) -> bool {
    if paths.is_empty() {
        return true;
    }
    let prefix = format!("{}/", candidate.as_str());
    paths.iter().any(|p| p.as_str().starts_with(&prefix))
}

fn path_depth(path: &RelPath) -> usize {
    if path.is_root() {
        0
    } else {
        path.as_str().split('/').count()
    }
}

fn ancestor_rel_paths(path: &RelPath) -> Vec<RelPath> {
    let mut out = Vec::new();
    let s = path.as_str();
    for (idx, ch) in s.char_indices() {
        if ch == '/'
            && let Ok(rel) = RelPath::new(&s[..idx])
        {
            out.push(rel);
        }
    }
    out
}

fn ensure_target_dir(
    abs: &Path,
    target_mode: u32,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
    mut rollback: Option<&mut RestoreRollbackGuard<'_>>,
) -> Result<()> {
    if let Some(parent) = abs.parent() {
        ensure_dir_writable_temporarily(parent, dirs_to_restore, rollback.as_deref_mut())?;
    }
    match fs::symlink_metadata(abs) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                if let Some(rb) = rollback.as_deref_mut() {
                    rb.backup_before_replace(abs)?;
                }
                clear_non_unix_readonly(abs);
                fs::remove_file(abs)?;
                fs::create_dir(abs)?;
                if let Some(rb) = rollback.as_deref_mut() {
                    rb.record_created_dir(abs);
                }
                fsutil::set_path_mode(abs, target_mode | 0o700)?;
            } else {
                let cur = metadata_mode(&meta);
                if (cur & 0o700) != 0o700 {
                    if let Some(rb) = rollback.as_deref_mut() {
                        rb.record_mode_change(abs, &meta);
                    }
                    fsutil::set_path_mode(abs, cur | 0o700)?;
                }
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            fs::create_dir(abs)?;
            if let Some(rb) = rollback {
                rb.record_created_dir(abs);
            }
            fsutil::set_path_mode(abs, target_mode | 0o700)?;
        }
        Err(e) => return Err(EpochError::Io(e)),
    }
    dirs_to_restore.insert(abs.to_path_buf(), target_mode & 0o7777);
    Ok(())
}

fn ensure_writable_ancestor_dir(
    abs: &Path,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
    mut rollback: Option<&mut RestoreRollbackGuard<'_>>,
) -> Result<()> {
    match fs::symlink_metadata(abs) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(EpochError::Storage(format!(
                    "expected directory at '{}'",
                    abs.display()
                )));
            }
            ensure_dir_writable_temporarily(abs, dirs_to_restore, rollback)?;
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            if let Some(parent) = abs.parent() {
                ensure_dir_writable_temporarily(parent, dirs_to_restore, rollback.as_deref_mut())?;
            }
            fs::create_dir(abs)?;
            if let Some(rb) = rollback {
                rb.record_created_dir(abs);
            }
            fsutil::set_path_mode(abs, 0o755)?;
        }
        Err(e) => return Err(EpochError::Io(e)),
    }
    Ok(())
}

fn ensure_dir_writable_temporarily(
    dir: &Path,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
    rollback: Option<&mut RestoreRollbackGuard<'_>>,
) -> Result<()> {
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(EpochError::Storage(format!(
            "expected non-symlink directory at '{}'",
            dir.display()
        )));
    }
    let cur = metadata_mode(&meta);
    if (cur & 0o700) != 0o700 {
        if let Some(rb) = rollback {
            rb.record_mode_change(dir, &meta);
        }
        dirs_to_restore.entry(dir.to_path_buf()).or_insert(cur);
        fsutil::set_path_mode(dir, cur | 0o700)?;
    }
    Ok(())
}

fn file_matches_target(abs: &Path, entry: &TreeEntry, expected_hash: &ContentHash) -> Result<bool> {
    let meta = match fs::symlink_metadata(abs) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(EpochError::Io(e)),
    };
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() != entry.size {
        return Ok(false);
    }
    match fsutil::hash_path_blake3(abs) {
        Ok((actual_hash, _)) => Ok(actual_hash == *expected_hash),
        Err(EpochError::Io(ref e)) if e.kind() == ErrorKind::PermissionDenied => Ok(false),
        Err(e) => Err(e),
    }
}

fn symlink_matches_target(abs: &Path, expected_bytes: &[u8]) -> Result<bool> {
    let meta = match fs::symlink_metadata(abs) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(EpochError::Io(e)),
    };
    if !meta.file_type().is_symlink() {
        return Ok(false);
    }
    let current = fs::read_link(abs)?;
    Ok(current.as_os_str().as_encoded_bytes() == expected_bytes)
}

fn try_cow_hardlink_entry<F>(
    cow: &CowHardlinkSource<'_, F>,
    cas: &CasStore,
    entry: &TreeEntry,
    expected_hash: &ContentHash,
    dst_parent: &Path,
    dst_abs: &Path,
    verified_cow_dirs: &mut HashMap<PathBuf, bool>,
) -> bool
where
    F: Fn(&Path, &Path) -> io::Result<()>,
{
    // On non-Unix platforms (including Windows NTFS), `metadata_nlink` cannot inspect true link
    // counts without platform FFI and unmounted direct edits would mutate hardlinked parents;
    // fall back to physical CAS byte copies so forked branches are strictly isolated.
    #[cfg(not(unix))]
    {
        let _ = (
            cow,
            cas,
            entry,
            expected_hash,
            dst_parent,
            dst_abs,
            verified_cow_dirs,
        );
        false
    }
    #[cfg(unix)]
    {
        let Some(head_entry) = cow.head_entries.get(&entry.rel_path) else {
            return false;
        };
        let target_mode = entry.mode & 0o7777;
        if head_entry.kind != FileKind::File
            || head_entry.content_hash.as_ref() != Some(expected_hash)
            || (head_entry.mode & 0o7777) != target_mode
            || head_entry.size != entry.size
        {
            return false;
        }

        for anc in ancestor_rel_paths(&entry.rel_path) {
            let anc_abs = cow.source_dir.join(anc.as_str());
            let is_real = *verified_cow_dirs
                .entry(anc_abs.clone())
                .or_insert_with(|| fsutil::is_real_dir(&anc_abs).unwrap_or(false));
            if !is_real {
                return false;
            }
        }

        let src_file = cow.source_dir.join(entry.rel_path.as_str());
        if src_file.starts_with(cas.cas_dir()) {
            return false;
        }
        let Ok(src_meta) = fs::symlink_metadata(&src_file) else {
            return false;
        };
        if src_meta.file_type().is_symlink()
            || !src_meta.is_file()
            || src_meta.len() != entry.size
            || metadata_mode(&src_meta) != target_mode
        {
            return false;
        }

        {
            use std::os::unix::fs::MetadataExt;
            if let Ok(cas_meta) = fs::symlink_metadata(cas.object_path(expected_hash))
                && (src_meta.dev(), src_meta.ino()) == (cas_meta.dev(), cas_meta.ino())
            {
                return false;
            }
        }

        let linked = match (cow.hard_link_fn)(&src_file, dst_abs) {
            Ok(()) => true,
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
                let tmp_path =
                    dst_parent.join(format!("{PROMOTE_PREFIX}{}.{seq_id}", std::process::id()));
                if (cow.hard_link_fn)(&src_file, &tmp_path).is_err() {
                    let _ = fsutil::remove_if_exists(&tmp_path);
                    return false;
                }
                match fs::rename(&tmp_path, dst_abs) {
                    Ok(()) => true,
                    Err(_) => {
                        let _ = fsutil::remove_if_exists(&tmp_path);
                        false
                    }
                }
            }
            Err(_) => false,
        };
        if !linked {
            return false;
        }
        let verified = if entry.size == 0 {
            fs::symlink_metadata(dst_abs).is_ok_and(|m| m.is_file() && m.len() == 0)
        } else {
            match hash_cow_hardlink_noatime(dst_abs) {
                Ok(actual) => actual == *expected_hash,
                Err(err)
                    if err.kind() == ErrorKind::PermissionDenied && (target_mode & 0o400) == 0 =>
                {
                    !has_any_deferred_snapshots(cas.cas_dir().parent())
                }
                Err(_) => false,
            }
        };
        if verified {
            true
        } else {
            let _ = fsutil::remove_if_exists(dst_abs);
            false
        }
    }
}

#[cfg(unix)]
fn hash_cow_hardlink_noatime(path: &Path) -> io::Result<ContentHash> {
    let open_src = |noatime: bool| -> io::Result<fs::File> {
        let mut opts = OpenOptions::new();
        opts.read(true);
        fsutil::open_nofollow(&mut opts);
        #[cfg(target_os = "linux")]
        if noatime {
            use std::os::unix::fs::OpenOptionsExt;
            opts.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NOATIME);
        }
        #[cfg(not(target_os = "linux"))]
        let _ = noatime;
        opts.open(path)
    };
    let file = match open_src(true) {
        #[cfg(target_os = "linux")]
        Err(err) if err.raw_os_error() == Some(libc::EPERM) => open_src(false),
        other => other,
    }?;
    let (hash, _) = fsutil::hash_file_blake3(&file)?;
    Ok(hash)
}

#[cfg(unix)]
fn has_any_deferred_snapshots(state_dir: Option<&Path>) -> bool {
    let Some(sd) = state_dir else {
        return false;
    };
    let Ok(branches) = fs::read_dir(sd.join("staging/deferred")) else {
        return false;
    };
    for branch_entry in branches.flatten() {
        if let Ok(files) = fs::read_dir(branch_entry.path())
            && files.flatten().next().is_some()
        {
            return true;
        }
    }
    false
}

fn promote_cas_file_copy(
    cas: &CasStore,
    hash: &ContentHash,
    parent: &Path,
    dst: &Path,
    mode: u32,
) -> Result<()> {
    let mut src = cas.open_object(hash)?;
    let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!("{PROMOTE_PREFIX}{}.{seq_id}", std::process::id()));

    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    fsutil::open_nofollow(&mut opts);
    let mut tmp_file = opts.open(&tmp_path)?;
    let res = (|| -> Result<()> {
        io::copy(&mut src, &mut tmp_file)?;
        tmp_file.sync_all()?;
        fsutil::set_file_mode(&tmp_file, mode & 0o7777)?;
        drop(tmp_file);
        clear_non_unix_readonly(dst);
        fs::rename(&tmp_path, dst)?;
        fsutil::fsync_dir(parent)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fsutil::remove_if_exists(&tmp_path);
    }
    res
}

fn promote_symlink(parent: &Path, dst: &Path, target_bytes: &[u8]) -> Result<()> {
    let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!("{PROMOTE_PREFIX}{}.{seq_id}", std::process::id()));

    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let target_os = std::ffi::OsStr::from_bytes(target_bytes);
        std::os::unix::fs::symlink(target_os, &tmp_path)?;
        if let Err(err) = fs::rename(&tmp_path, dst) {
            let _ = fs::remove_file(&tmp_path);
            return Err(EpochError::Io(err));
        }
        fsutil::fsync_dir(parent)?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (parent, dst, target_bytes, &tmp_path);
        Err(EpochError::Platform(
            "symlink materialization requires Unix".into(),
        ))
    }
}

fn snapshot_of(entry: &TreeEntry) -> TreeItemSnapshot {
    TreeItemSnapshot {
        kind: entry.kind,
        mode: entry.mode,
        size: entry.size,
        content_hash: entry.content_hash,
    }
}

fn default_tool(name: &str) -> ToolContext {
    ToolContext {
        tool_name: format!("epochfs-{name}"),
        pid: std::process::id(),
        ppid: 0,
        exe_basename: "epochfs".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::format_git_diff_path;

    #[test]
    fn format_git_diff_path_quotes_control_chars_quotes_and_backslashes() {
        // Unquoted paths (plain ASCII, spaces, leading/trailing spaces, commas, leading '-', UTF-8)
        for plain in [
            "src/lib.rs",
            "space file.txt",
            "  lead_space.txt",
            "trail_space.txt  ",
            "  ",
            "dir,1/file,2.rs",
            "-leading.txt",
            "中文目录/测试文件.txt",
        ] {
            assert_eq!(format_git_diff_path("a/", plain), format!("a/{plain}"));
            assert_eq!(format_git_diff_path("b/", plain), format!("b/{plain}"));
        }

        // Quoted paths (quote wraps the entire `a/...` / `b/...` prefix, core.quotepath=false style)
        assert_eq!(
            format_git_diff_path("a/", "notes\tv2.txt"),
            "\"a/notes\\tv2.txt\""
        );
        assert_eq!(
            format_git_diff_path("b/", "中文\t测试.txt"),
            "\"b/中文\\t测试.txt\""
        );
        assert_eq!(
            format_git_diff_path("a/", "trail.txt\t"),
            "\"a/trail.txt\\t\""
        );
        assert_eq!(
            format_git_diff_path("b/", "quote\"file.txt"),
            "\"b/quote\\\"file.txt\""
        );
        assert_eq!(
            format_git_diff_path("a/", r"back\slash.txt"),
            r#""a/back\\slash.txt""#
        );
        assert_eq!(
            format_git_diff_path(
                "a/",
                "ctrl_\x00_\x01_\x07_\x08_\t_\n_\x0b_\x0c_\r_\x1f_\x7f.txt"
            ),
            "\"a/ctrl_\\000_\\001_\\a_\\b_\\t_\\n_\\v_\\f_\\r_\\037_\\177.txt\""
        );
    }

    #[cfg(unix)]
    #[test]
    fn materialize_tree_cow_hardlink_falls_back_on_exdev_emlink_and_refuses_cas_inodes() {
        use super::*;
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        use std::sync::atomic::AtomicUsize;

        let dir = tempfile::TempDir::new().unwrap();
        let state = dir.path().join("state");
        let lower = dir.path().join("lower");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("first.txt"), b"first-bytes\n").unwrap();
        fs::set_permissions(lower.join("first.txt"), fs::Permissions::from_mode(0o644)).unwrap();
        fs::write(lower.join("second.txt"), b"second-bytes\n").unwrap();
        fs::set_permissions(lower.join("second.txt"), fs::Permissions::from_mode(0o755)).unwrap();

        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let main = BranchId::new("main");
        let entries = super::seed_workspace_baseline(&lower, &cas, &router, &main).unwrap();

        // 1. Injected EXDEV on all hard_link calls -> transparent fallback to physical CAS copy.
        let dst_exdev = dir.path().join("fork_exdev");
        fs::create_dir_all(&dst_exdev).unwrap();
        super::materialize_tree_cow_hardlink_with(
            &dst_exdev,
            &cas,
            &router,
            &entries,
            &lower,
            &entries,
            |_src, _dst| Err(io::Error::from_raw_os_error(libc::EXDEV)),
        )
        .unwrap();

        for (name, expected_bytes, expected_mode) in [
            ("first.txt", &b"first-bytes\n"[..], 0o644u32),
            ("second.txt", &b"second-bytes\n"[..], 0o755u32),
        ] {
            let src_meta = fs::symlink_metadata(lower.join(name)).unwrap();
            let dst_meta = fs::symlink_metadata(dst_exdev.join(name)).unwrap();
            let cas_meta =
                fs::symlink_metadata(cas.object_path(&ContentHash::of(expected_bytes))).unwrap();
            assert_ne!(src_meta.ino(), dst_meta.ino());
            assert_ne!(cas_meta.ino(), dst_meta.ino());
            assert_eq!(src_meta.nlink(), 1);
            assert_eq!(dst_meta.nlink(), 1);
            assert_eq!(cas_meta.nlink(), 1);
            assert_eq!(dst_meta.permissions().mode() & 0o7777, expected_mode);
            assert_eq!(fs::read(dst_exdev.join(name)).unwrap(), expected_bytes);
        }

        // 2. Partial failure: first hard_link succeeds, second fails with EMLINK -> mixed CoW + copy.
        let dst_emlink = dir.path().join("fork_emlink");
        fs::create_dir_all(&dst_emlink).unwrap();
        let calls = AtomicUsize::new(0);
        super::materialize_tree_cow_hardlink_with(
            &dst_emlink,
            &cas,
            &router,
            &entries,
            &lower,
            &entries,
            |src, dst| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    fs::hard_link(src, dst)
                } else {
                    Err(io::Error::from_raw_os_error(libc::EMLINK))
                }
            },
        )
        .unwrap();

        assert_eq!(
            fs::symlink_metadata(lower.join("first.txt")).unwrap().ino(),
            fs::symlink_metadata(dst_emlink.join("first.txt"))
                .unwrap()
                .ino()
        );
        assert_ne!(
            fs::symlink_metadata(lower.join("second.txt"))
                .unwrap()
                .ino(),
            fs::symlink_metadata(dst_emlink.join("second.txt"))
                .unwrap()
                .ino()
        );
        assert_eq!(
            fs::read(dst_emlink.join("second.txt")).unwrap(),
            b"second-bytes\n"
        );

        // 3. Defense-in-depth invariant: even if a source file somehow shared an inode with `cas/`,
        // `materialize_tree_cow_hardlink` refuses to hardlink it and copies from CAS instead.
        let rogue_lower = dir.path().join("rogue_lower");
        fs::create_dir_all(&rogue_lower).unwrap();
        let h_rogue = cas.put_bytes(b"cas-protected").unwrap().hash;
        let cas_obj = cas.object_path(&h_rogue);
        fs::hard_link(&cas_obj, rogue_lower.join("rogue.txt")).unwrap();
        assert_eq!(fs::symlink_metadata(&cas_obj).unwrap().nlink(), 2);

        let rogue_entries = vec![super::TreeEntry {
            branch_id: main,
            rel_path: RelPath::new("rogue.txt").unwrap(),
            kind: FileKind::File,
            mode: 0o400,
            size: 13,
            content_hash: Some(h_rogue),
            updated_seq: 0,
        }];
        let dst_safe = dir.path().join("fork_safe");
        fs::create_dir_all(&dst_safe).unwrap();
        super::materialize_tree_cow_hardlink(
            &dst_safe,
            &cas,
            &router,
            &rogue_entries,
            &rogue_lower,
            &rogue_entries,
        )
        .unwrap();

        let cas_meta = fs::symlink_metadata(&cas_obj).unwrap();
        let safe_meta = fs::symlink_metadata(dst_safe.join("rogue.txt")).unwrap();
        assert_ne!(cas_meta.ino(), safe_meta.ino());
        assert_eq!(cas_meta.nlink(), 2); // did NOT increment to 3
        assert_eq!(safe_meta.nlink(), 1);
    }

    #[test]
    fn compute_side_by_side_diff_handles_chinese_utf8_alignment_binary_and_truncation() {
        use super::{MAX_SIDE_BY_SIDE_DIFF_ROWS, SideBySideChangeKind, compute_side_by_side_diff};

        let before = "# 日志读取配置\nbatch_limit = 100\n旧注释行\ntimeout_sec = 5\n";
        let after = "# 日志读取配置\nbatch_limit = 200\ntimeout_sec = 5\n新增中文说明 = true\n";
        let diff = compute_side_by_side_diff(before.as_bytes(), after.as_bytes());
        assert!(!diff.is_binary);
        assert!(!diff.truncated);
        assert_eq!(diff.left_total_lines, 4);
        assert_eq!(diff.right_total_lines, 4);
        assert_eq!(diff.modified_lines, 1);
        assert_eq!(diff.deleted_lines, 1);
        assert_eq!(diff.added_lines, 1);

        assert_eq!(diff.rows[0].change_kind, SideBySideChangeKind::Equal);
        assert_eq!(diff.rows[0].left_lineno, Some(1));
        assert_eq!(diff.rows[0].right_lineno, Some(1));

        assert_eq!(diff.rows[1].change_kind, SideBySideChangeKind::Modify);
        assert_eq!(diff.rows[1].left_lineno, Some(2));
        assert_eq!(diff.rows[1].left_text.as_deref(), Some("batch_limit = 100"));
        assert_eq!(diff.rows[1].right_lineno, Some(2));
        assert_eq!(
            diff.rows[1].right_text.as_deref(),
            Some("batch_limit = 200")
        );

        assert_eq!(diff.rows[2].change_kind, SideBySideChangeKind::Delete);
        assert_eq!(diff.rows[2].left_lineno, Some(3));
        assert_eq!(diff.rows[2].left_text.as_deref(), Some("旧注释行"));
        assert_eq!(diff.rows[2].right_lineno, None);

        assert_eq!(diff.rows[3].change_kind, SideBySideChangeKind::Equal);
        assert_eq!(diff.rows[3].left_lineno, Some(4));
        assert_eq!(diff.rows[3].right_lineno, Some(3));

        assert_eq!(diff.rows[4].change_kind, SideBySideChangeKind::Add);
        assert_eq!(diff.rows[4].left_lineno, None);
        assert_eq!(diff.rows[4].right_lineno, Some(4));
        assert_eq!(
            diff.rows[4].right_text.as_deref(),
            Some("新增中文说明 = true")
        );

        // Binary payload with NUL byte -> `is_binary = true` and empty rows.
        let bin = compute_side_by_side_diff(b"\x7fELF\x00binary", b"plain");
        assert!(bin.is_binary);
        assert!(bin.rows.is_empty());

        // Huge line count triggers row cap truncation safely.
        let huge: String = (0..(MAX_SIDE_BY_SIDE_DIFF_ROWS + 50))
            .map(|i| format!("第 {i} 行中文日志记录\n"))
            .collect();
        let huge_diff = compute_side_by_side_diff(b"", huge.as_bytes());
        assert!(!huge_diff.is_binary);
        assert!(huge_diff.truncated);
        assert_eq!(huge_diff.rows.len(), MAX_SIDE_BY_SIDE_DIFF_ROWS);
    }

    #[test]
    fn nul_byte_after_8kib_detected_as_binary_and_compact_myers_backtracks_accurately() {
        use super::{
            ByteSource, DiffSummary, LineEdit, SideBySideChangeKind, TreeEntry, build_added_diff,
            build_both_diff, build_deleted_diff, compute_side_by_side_diff, is_binary_payload,
            myers_ses,
        };
        use crate::model::{BranchId, ContentHash, FileKind, RelPath};

        // 1. Valid UTF-8 prefix > 8 KiB followed by a NUL byte at ~10 KiB must be treated as binary.
        let mut late_nul = "0123456789abcdef\n".repeat(600).into_bytes(); // 10,200 bytes (> 8192)
        assert!(!is_binary_payload(&late_nul));
        let clean_prefix = late_nul.clone();
        late_nul.push(0);
        late_nul.extend_from_slice(b"trailing-valid-utf8\n");
        assert!(std::str::from_utf8(&late_nul).is_ok());
        assert!(is_binary_payload(&late_nul));

        let sbs = compute_side_by_side_diff(&clean_prefix, &late_nul);
        assert!(sbs.is_binary);
        assert!(sbs.rows.is_empty());

        let tmp = tempfile::TempDir::new().unwrap();
        let dir_old = tmp.path().join("old");
        let dir_new = tmp.path().join("new");
        std::fs::create_dir_all(&dir_old).unwrap();
        std::fs::create_dir_all(&dir_new).unwrap();
        std::fs::write(dir_old.join("blob.dat"), &clean_prefix).unwrap();
        std::fs::write(dir_new.join("blob.dat"), &late_nul).unwrap();

        let entry_old = TreeEntry {
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("blob.dat").unwrap(),
            kind: FileKind::File,
            mode: 0o644,
            size: clean_prefix.len() as u64,
            content_hash: Some(ContentHash::of(&clean_prefix)),
            updated_seq: 1,
        };
        let entry_new = TreeEntry {
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("blob.dat").unwrap(),
            kind: FileKind::File,
            mode: 0o644,
            size: late_nul.len() as u64,
            content_hash: Some(ContentHash::of(&late_nul)),
            updated_seq: 2,
        };
        let src_old = ByteSource::WorkDir(dir_old);
        let src_new = ByteSource::WorkDir(dir_new);

        let added = build_added_diff(&entry_new, &src_new).unwrap();
        assert!(added.is_binary);
        assert!(
            added
                .patch
                .contains("Binary files /dev/null and b/blob.dat differ")
        );

        let deleted = build_deleted_diff(&entry_old, &src_old).unwrap();
        assert!(!deleted.is_binary);
        let deleted_bin = build_deleted_diff(&entry_new, &src_new).unwrap();
        assert!(deleted_bin.is_binary);

        let mut summary = DiffSummary::default();
        let modified = build_both_diff(&entry_old, &entry_new, &src_old, &src_new, 3, &mut summary)
            .unwrap()
            .unwrap();
        assert!(modified.is_binary);
        assert!(
            modified
                .patch
                .contains("Binary files a/blob.dat and b/blob.dat differ")
        );

        // 2. Compact Myers SES trace reconstructs exact edit script across boundary diagonals.
        let old_lines: Vec<String> = (0..120).map(|i| format!("line-{i}")).collect();
        let mut new_lines = old_lines.clone();
        new_lines.remove(10); // delete at 10 (-d boundary early)
        new_lines.insert(40, "inserted-A".to_string());
        new_lines.insert(41, "inserted-B".to_string());
        new_lines[85] = "replaced-85".to_string();
        new_lines.push("tail-insert".to_string()); // +d boundary

        let old_refs: Vec<&str> = old_lines.iter().map(String::as_str).collect();
        let new_refs: Vec<&str> = new_lines.iter().map(String::as_str).collect();
        let ops = myers_ses(&old_refs, &new_refs, 64).expect("within max_d");

        let mut reconstructed_old = Vec::new();
        let mut reconstructed_new = Vec::new();
        for op in ops {
            match op {
                LineEdit::Equal(s) => {
                    reconstructed_old.push(s);
                    reconstructed_new.push(s);
                }
                LineEdit::Delete(s) => reconstructed_old.push(s),
                LineEdit::Insert(s) => reconstructed_new.push(s),
            }
        }
        assert_eq!(reconstructed_old, old_refs);
        assert_eq!(reconstructed_new, new_refs);

        let old_blob = old_lines.join("\n");
        let new_blob = new_lines.join("\n");
        let aligned = compute_side_by_side_diff(old_blob.as_bytes(), new_blob.as_bytes());
        assert!(!aligned.is_binary);
        assert_eq!(aligned.deleted_lines, 1);
        assert_eq!(aligned.modified_lines, 1);
        assert_eq!(aligned.added_lines, 3);
        assert!(
            aligned
                .rows
                .iter()
                .any(|r| r.change_kind == SideBySideChangeKind::Modify
                    && r.left_text.as_deref() == Some("line-84")
                    && r.right_text.as_deref() == Some("replaced-85"))
        );
    }

    #[test]
    fn fork_branch_isolates_writes_between_parent_and_child() {
        use super::*;
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        let parent_file = lower_dir.join("shared.txt");
        fs::write(&parent_file, b"parent-original\n").unwrap();

        let main = BranchId::new("main");
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        {
            let (mut journal, _) = Journal::open(&state_dir).unwrap();
            journal
                .ensure_baseline_seeded(&lower_dir, &cas, &router, &main)
                .unwrap();
        }

        fork_branch(
            &state_dir,
            &lower_dir,
            &main,
            &ForkOptions {
                new_branch: "child".to_string(),
                source_rev: "@head".to_string(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();

        let child_file = state_dir.join("forks").join("child").join("shared.txt");
        assert_eq!(fs::read(&child_file).unwrap(), b"parent-original\n");

        // On Unix, CoW hardlinks are broken by `break_hardlink_if_shared` before mutating.
        // On Windows/non-Unix, fork materializes a private copy so even direct in-place writes
        // or metadata changes on the child branch can never pollute the parent branch.
        #[cfg(unix)]
        {
            assert!(fsutil::break_hardlink_if_shared(&child_file).unwrap());
        }
        fs::write(&child_file, b"child-mutated\n").unwrap();

        assert_eq!(
            fs::read(&parent_file).unwrap(),
            b"parent-original\n",
            "modifying forked child branch file must not pollute parent branch"
        );
        assert_eq!(fs::read(&child_file).unwrap(), b"child-mutated\n");
    }

    #[test]
    fn e01_mid_restore_failure_rolls_back_disk_and_aborts_cleanly() {
        use super::*;
        use crate::wal_meta::{FsckMode, RecoveryOptions, recover_branch, scan};

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let lower_dir = dir.path().join("lower");
        fs::create_dir_all(lower_dir.join("ro_dir")).unwrap();
        fs::write(lower_dir.join("a.txt"), b"v1-a\n").unwrap();
        fs::write(lower_dir.join("ro_dir/keep.txt"), b"keep-v1\n").unwrap();
        fsutil::set_path_mode(&lower_dir.join("a.txt"), 0o644).unwrap();
        fsutil::set_path_mode(&lower_dir.join("ro_dir"), 0o555).unwrap();

        let main = BranchId::new("main");
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        {
            let (mut journal, _) = Journal::open(&state_dir).unwrap();
            journal
                .ensure_baseline_seeded(&lower_dir, &cas, &router, &main)
                .unwrap();
            create_checkpoint_with_journal(
                &mut journal,
                &main,
                &CheckpointOptions {
                    name: "clean".into(),
                    ..Default::default()
                },
            )
            .unwrap();

            // Mutate a.txt (mode + content), mutate ro_dir/keep.txt, and create extra x.txt.
            let out_a2 = cas.put_bytes(b"v2-a\n").unwrap();
            let out_k2 = cas.put_bytes(b"keep-v2\n").unwrap();
            let out_x = cas.put_bytes(b"x-extra\n").unwrap();
            fs::write(lower_dir.join("a.txt"), b"v2-a\n").unwrap();
            fsutil::set_path_mode(&lower_dir.join("a.txt"), 0o755).unwrap();
            fsutil::set_path_mode(&lower_dir.join("ro_dir"), 0o755).unwrap();
            fs::write(lower_dir.join("ro_dir/keep.txt"), b"keep-v2\n").unwrap();
            fsutil::set_path_mode(&lower_dir.join("ro_dir"), 0o555).unwrap();
            fs::write(lower_dir.join("x.txt"), b"x-extra\n").unwrap();

            let mk = |op: OpKind, rel: &str, before: FileState, after: FileState| WorkspaceEvent {
                seq: 0,
                tx_id: 0,
                timestamp_ns: 1_700_000_000_000_000_000,
                actor_id: ActorId::new("user:test"),
                session_id: SessionId::new("sess-1"),
                tool: default_tool("test"),
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
                op,
                branch_id: main.clone(),
                rel_path: RelPath::new(rel).unwrap(),
                dst_path: None,
                inode_id: InodeId(10),
                before_state: before,
                after_state: after,
                meta: EventMeta {
                    coalesced_count: 1,
                    ..EventMeta::default()
                },
            };

            journal
                .commit(vec![
                    mk(
                        OpKind::Write,
                        "a.txt",
                        FileState {
                            exists: true,
                            kind: Some(FileKind::File),
                            size: 5,
                            mode: 0o644,
                            content_hash: Some(ContentHash::of(b"v1-a\n")),
                        },
                        FileState {
                            exists: true,
                            kind: Some(FileKind::File),
                            size: out_a2.size,
                            mode: 0o755,
                            content_hash: Some(out_a2.hash),
                        },
                    ),
                    mk(
                        OpKind::Write,
                        "ro_dir/keep.txt",
                        FileState {
                            exists: true,
                            kind: Some(FileKind::File),
                            size: 8,
                            mode: 0o644,
                            content_hash: Some(ContentHash::of(b"keep-v1\n")),
                        },
                        FileState {
                            exists: true,
                            kind: Some(FileKind::File),
                            size: out_k2.size,
                            mode: 0o644,
                            content_hash: Some(out_k2.hash),
                        },
                    ),
                    mk(
                        OpKind::Create,
                        "x.txt",
                        FileState::default(),
                        FileState {
                            exists: true,
                            kind: Some(FileKind::File),
                            size: out_x.size,
                            mode: 0o644,
                            content_hash: Some(out_x.hash),
                        },
                    ),
                ])
                .unwrap();
        }

        // Simulate mid-restore failure AFTER x.txt is pruned and a.txt is overwritten,
        // right when reaching ro_dir/keep.txt.
        let mut hook = |rel: &RelPath| -> Result<()> {
            if rel.as_str() == "ro_dir/keep.txt" {
                return Err(EpochError::Io(io::Error::other(
                    "simulated mid-restore disk failure",
                )));
            }
            Ok(())
        };

        let err = {
            let (mut journal, _) = Journal::open(&state_dir).unwrap();
            restore_with_journal_inner(
                &mut journal,
                &lower_dir,
                &main,
                &cas,
                &router,
                &RestoreOptions {
                    rev: "clean".into(),
                    ..Default::default()
                },
                Some(&mut hook),
            )
            .unwrap_err()
        };
        assert!(matches!(err, EpochError::Io(_)), "unexpected err: {err:?}");

        // Disk MUST be rolled back 100% to pre-restore state (`x.txt` restored, `a.txt` v2 0o755, `ro_dir` 0o555).
        assert_eq!(fs::read(lower_dir.join("x.txt")).unwrap(), b"x-extra\n");
        assert_eq!(fs::read(lower_dir.join("a.txt")).unwrap(), b"v2-a\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::symlink_metadata(lower_dir.join("a.txt"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o755
            );
            assert_eq!(
                fs::symlink_metadata(lower_dir.join("ro_dir"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o555
            );
        }
        assert_eq!(
            fs::read(lower_dir.join("ro_dir/keep.txt")).unwrap(),
            b"keep-v2\n"
        );

        let wal_scan = scan(state_dir.join("wal/wal.log")).unwrap();
        assert!(wal_scan.incomplete_txs.is_empty());
        assert_eq!(
            wal_scan
                .frames
                .iter()
                .filter(|f| f.kind == crate::wal_meta::FrameKind::Abort)
                .count(),
            1
        );

        let (mut journal, open_rep) = Journal::open(&state_dir).unwrap();
        let fsck = recover_branch(
            &mut journal,
            &open_rep,
            &state_dir,
            &lower_dir,
            &main,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineCheck,
                verify_content: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(fsck.ok, "errors: {:?}", fsck.errors);
        assert!(fsck.warnings.is_empty(), "warnings: {:?}", fsck.warnings);
        assert_eq!(fsck.lower_sync.drifted_paths, 0);

        fsutil::set_path_mode(&lower_dir.join("ro_dir"), 0o755).unwrap();
    }
}
