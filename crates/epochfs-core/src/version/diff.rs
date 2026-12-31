//! Read-only revision diffs: unified, side-by-side, and work-dir comparison.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::coalesce::{PathRoute, PathRouter};
use crate::fsutil;
use crate::merge::line_diff::{Interner, diff as line_diff};
use crate::model::{BranchId, ContentHash, EpochError, FileKind, FileState, RelPath, Result};
use crate::staging::{is_internal_promote_name, metadata_mode};
use crate::wal_meta::MetaDb;

use super::availability::{StoredText, read_cas_object_ro, read_large_prefix_ro};
use super::{
    RevisionSpec, RevisionTarget, TreeEntry, branch_work_dir, matches_path_filter,
    resolve_db_revision,
};
use crate::chunk::has_manifest_in;

const MAX_MYERS_D: usize = 2048;
const DIFF_CONTEXT_LINES: usize = 3;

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

pub(super) enum ByteSource<'a> {
    Cas {
        cas_dir: PathBuf,
        tombstones: &'a HashSet<ContentHash>,
    },
    WorkDir(PathBuf),
}

enum EntryPayload {
    Bytes(Vec<u8>),
    Purged,
    /// Stored in chunks. Reported like a binary file instead of being loaded and compared.
    Large,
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
                    Err(EpochError::NotFound(_)) if has_manifest_in(cas_dir, &hash) => {
                        Ok(EntryPayload::Large)
                    }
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
    crate::fsutil::with_readable_dirs(lower_dir, || {
        diff_revisions_once(
            state_dir,
            lower_dir,
            current_branch,
            from_rev,
            to_rev,
            paths,
            context_lines,
        )
    })
}

fn diff_revisions_once(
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
            let entries = read_work_tree(&work_dir, target_branch)?;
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

pub(super) fn read_work_tree(work_dir: &Path, target_branch: &BranchId) -> Result<Vec<TreeEntry>> {
    let meta = fs::symlink_metadata(work_dir).map_err(|e| {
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
    let router = PathRouter::load(work_dir)?;
    read_routed_work_tree(work_dir, target_branch, &router)
}

pub(super) fn read_routed_work_tree(
    work_dir: &Path,
    target_branch: &BranchId,
    router: &PathRouter,
) -> Result<Vec<TreeEntry>> {
    let mut entries = Vec::new();
    walk_work_dir_ro(work_dir, "", router, target_branch, &mut entries)?;
    entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    Ok(entries)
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

fn filter_sorted_entries(mut entries: Vec<TreeEntry>, paths: &[RelPath]) -> Vec<TreeEntry> {
    if !paths.is_empty() {
        entries.retain(|e| matches_path_filter(&e.rel_path, paths));
    }
    entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    entries
}

pub(super) fn is_binary_payload(bytes: &[u8]) -> bool {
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

pub(super) fn format_git_diff_path(prefix: &str, rel_path: &str) -> String {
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

pub(super) fn build_added_diff(r: &TreeEntry, right_src: &ByteSource<'_>) -> Result<FileDiff> {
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
        EntryPayload::Large => {
            let _ = writeln!(patch, "Binary files /dev/null and {b_path} differ");
            true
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

pub(super) fn build_deleted_diff(l: &TreeEntry, left_src: &ByteSource<'_>) -> Result<FileDiff> {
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
        EntryPayload::Large => {
            let _ = writeln!(patch, "Binary files {a_path} and /dev/null differ");
            true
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

pub(super) fn build_both_diff(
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
        (EntryPayload::Large, _) | (_, EntryPayload::Large) => {
            let _ = writeln!(patch, "Binary files {a_path} and {b_path} differ");
            true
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
pub(super) enum LineEdit<'a> {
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

pub(super) fn myers_ses<'a>(
    a: &[&'a str],
    b: &[&'a str],
    max_d: usize,
) -> Option<Vec<LineEdit<'a>>> {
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

/// Longest text (`2 MiB`) that the web page is sent as a whole.
pub const MAX_SIDE_BY_SIDE_DIFF_BYTES: usize = 2 * 1024 * 1024;

/// Most changed rows returned by [`compute_side_by_side_diff`].
pub const MAX_SIDE_BY_SIDE_DIFF_ROWS: usize = 4_000;

/// Most unchanged rows returned by [`compute_side_by_side_diff`].
pub const MAX_SIDE_BY_SIDE_EQUAL_ROWS: usize = 12_000;

/// Between the first and the last difference, this much of each side is compared.
pub(super) const MAX_COMPARED_BYTES: usize = 8 * 1024 * 1024;
const MAX_COMPARED_LINES: usize = 200_000;

/// Text of the changed and of the unchanged rows, counting both sides.
const MAX_ROW_BYTES: usize = 4 * 1024 * 1024;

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

/// Lines that belong before `rows[row]` (or after the last row) but were left out. There is at most
/// one entry for each `row`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OmittedLines {
    pub row: usize,
    /// `false`: the lines are the same on both sides. `true`: there are changes among them.
    pub changed: bool,
    pub left_start: usize,
    pub left_lines: usize,
    pub right_start: usize,
    pub right_lines: usize,
}

/// Structured dual-column line diff returned by [`compute_side_by_side_diff`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SideBySideDiff {
    pub is_binary: bool,
    /// Changes may be missing from `rows`. Left out unchanged lines alone do not count.
    pub truncated: bool,
    pub left_total_lines: usize,
    pub right_total_lines: usize,
    pub added_lines: usize,
    pub deleted_lines: usize,
    pub modified_lines: usize,
    pub rows: Vec<SideBySideRow>,
    pub omitted: Vec<OmittedLines>,
    /// Changed rows that were found and counted but are not in `rows`.
    pub omitted_changed_rows: usize,
    /// Bytes that were not compared, so that nothing is known about changes in them.
    pub left_unread_bytes: u64,
    pub right_unread_bytes: u64,
}

impl SideBySideDiff {
    /// Adds what the caller could not load of either side.
    #[must_use]
    pub fn with_unread(mut self, left: u64, right: u64) -> Self {
        self.left_unread_bytes += left;
        self.right_unread_bytes += right;
        self.truncated |= !self.is_binary && left + right > 0;
        self
    }
}

fn floor_utf8_boundary(s: &str, max_bytes: usize) -> &str {
    let mut end = max_bytes.min(s.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Start of the line after the first `n` lines, or the end of the text.
fn after_lines(text: &str, n: usize) -> usize {
    let mut ends = text.bytes().enumerate().filter(|(_, b)| *b == b'\n');
    match n {
        0 => 0,
        _ => ends.nth(n - 1).map_or(text.len(), |(at, _)| at + 1),
    }
}

/// Start of the last `n` lines of a text that is empty or ends with a newline.
fn before_last_lines(text: &str, n: usize) -> usize {
    let mut ends = text.bytes().enumerate().rev().filter(|(_, b)| *b == b'\n');
    ends.nth(n).map_or(0, |(at, _)| at + 1)
}

/// Lengths of the common start and the common end, both made of whole lines.
fn common_ends(old: &str, new: &str) -> (usize, usize) {
    if old == new {
        return (0, old.len());
    }
    let (a, b) = (old.as_bytes(), new.as_bytes());
    let same = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    let start = a[..same]
        .iter()
        .rposition(|c| *c == b'\n')
        .map_or(0, |at| at + 1);
    let (a, b) = (&a[start..], &b[start..]);
    let same = a
        .iter()
        .rev()
        .zip(b.iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let tail = &a[a.len() - same..];
    let end = tail
        .iter()
        .position(|c| *c == b'\n')
        .map_or(0, |at| tail.len() - at - 1);
    (start, end)
}

/// The largest length to which all `lens` can be cut so that at most `max` remain in total.
fn fair_cap(lens: impl Iterator<Item = usize>, max: usize) -> usize {
    let mut lens: Vec<usize> = lens.collect();
    lens.sort_unstable();
    let mut left = max;
    for (i, &len) in lens.iter().enumerate() {
        let share = left / (lens.len() - i);
        if len > share {
            return share;
        }
        left -= len;
    }
    usize::MAX
}

/// Consecutive lines that are all equal or all changed.
struct Block<'a> {
    equal: bool,
    left_start: usize,
    right_start: usize,
    left: &'a [&'a str],
    right: &'a [&'a str],
}

impl Block<'_> {
    fn rows(&self) -> usize {
        self.left.len().max(self.right.len())
    }

    fn bytes(&self, rows: Range<usize>) -> usize {
        let side = |lines: &[&str]| -> usize {
            let rows = rows.start.min(lines.len())..rows.end.min(lines.len());
            lines[rows].iter().map(|line| line.len()).sum()
        };
        side(self.left) + side(self.right)
    }
}

fn push_blocks<'a>(
    blocks: &mut Vec<Block<'a>>,
    old: &'a [&'a str],
    new: &'a [&'a str],
    (left_start, right_start): (usize, usize),
) {
    let mut lines = Interner::default();
    let a = lines.intern(&old.iter().map(|l| l.as_bytes()).collect::<Vec<_>>());
    let b = lines.intern(&new.iter().map(|l| l.as_bytes()).collect::<Vec<_>>());
    let mut push = |equal, left: Range<usize>, right: Range<usize>| {
        if !left.is_empty() || !right.is_empty() {
            blocks.push(Block {
                equal,
                left_start: left_start + left.start,
                right_start: right_start + right.start,
                left: &old[left],
                right: &new[right],
            });
        }
    };
    let (mut i, mut j) = (0, 0);
    for hunk in line_diff(&a, &b) {
        push(true, i..hunk.old.start, j..hunk.new.start);
        (i, j) = (hunk.old.end, hunk.new.end);
        push(false, hunk.old, hunk.new);
    }
    push(true, i..old.len(), j..new.len());
}

impl SideBySideDiff {
    fn omit(&mut self, changed: bool, left: Range<usize>, right: Range<usize>) {
        if left.is_empty() && right.is_empty() {
            return;
        }
        if let Some(last) = self.omitted.last_mut()
            && last.row == self.rows.len()
        {
            last.changed |= changed;
            last.left_lines += left.len();
            last.right_lines += right.len();
            return;
        }
        self.omitted.push(OmittedLines {
            row: self.rows.len(),
            changed,
            left_start: left.start,
            left_lines: left.len(),
            right_start: right.start,
            right_lines: right.len(),
        });
    }

    fn push_block(&mut self, block: &Block<'_>, shown: &[Range<usize>]) {
        let clip = |line: &str, unread: &mut u64| {
            let text = floor_utf8_boundary(line, MAX_SIDE_BY_SIDE_DIFF_BYTES);
            *unread += (line.len() - text.len()) as u64;
            text.to_owned()
        };
        let part = |lines: &[&str], start: usize, rows: Range<usize>| {
            start + rows.start.min(lines.len())..start + rows.end.min(lines.len())
        };
        let mut at = 0;
        let end = block.rows()..block.rows();
        for range in shown.iter().chain([&end]) {
            let gap = at..range.start;
            self.omit(
                !block.equal,
                part(block.left, block.left_start, gap.clone()),
                part(block.right, block.right_start, gap),
            );
            for i in range.clone() {
                let (left, right) = (block.left.get(i), block.right.get(i));
                self.rows.push(SideBySideRow {
                    left_lineno: left.map(|_| block.left_start + i),
                    left_text: left.map(|l| clip(l, &mut self.left_unread_bytes)),
                    right_lineno: right.map(|_| block.right_start + i),
                    right_text: right.map(|r| clip(r, &mut self.right_unread_bytes)),
                    change_kind: match (left, right) {
                        _ if block.equal => SideBySideChangeKind::Equal,
                        (Some(_), Some(_)) => SideBySideChangeKind::Modify,
                        (Some(_), None) => SideBySideChangeKind::Delete,
                        _ => SideBySideChangeKind::Add,
                    },
                });
            }
            at = range.end;
        }
    }
}

/// Computes an aligned left/right side-by-side line diff between `old_bytes` and `new_bytes`.
///
/// - Payloads with NUL bytes or invalid UTF-8 are binary and have no rows.
/// - Lines removed and added at the same place are paired into [`SideBySideChangeKind::Modify`]
///   rows, the rest are [`SideBySideChangeKind::Delete`] or [`SideBySideChangeKind::Add`].
/// - The number of rows is bounded, but wherever a change is in the file, its first rows are
///   returned: long changes are shortened first, and unchanged lines are left out far from changes.
///   Only with more than [`MAX_SIDE_BY_SIDE_DIFF_ROWS`] separate changes are the last ones missing.
/// - What is missing is listed in [`SideBySideDiff::omitted`].
#[must_use]
pub fn compute_side_by_side_diff(old_bytes: &[u8], new_bytes: &[u8]) -> SideBySideDiff {
    if is_binary_payload(old_bytes) || is_binary_payload(new_bytes) {
        return SideBySideDiff {
            is_binary: true,
            ..SideBySideDiff::default()
        };
    }
    let old = std::str::from_utf8(old_bytes).unwrap_or("");
    let new = std::str::from_utf8(new_bytes).unwrap_or("");

    // Only what lies between the first and the last difference has to be compared.
    let (start, end) = common_ends(old, new);
    let from = before_last_lines(&old[..start], MAX_SIDE_BY_SIDE_EQUAL_ROWS);
    let head_lines = old[..from].lines().count();
    let tail = &old[old.len() - end..];
    let (tail, rest) = tail.split_at(after_lines(tail, MAX_SIDE_BY_SIDE_EQUAL_ROWS));
    let cut = |text: &str| {
        let middle = &text[start..text.len() - end];
        let mut len = middle.len();
        if len > MAX_COMPARED_BYTES {
            len = floor_utf8_boundary(middle, MAX_COMPARED_BYTES).len();
            if let Some(line_end) = middle[..len].rfind('\n') {
                len = line_end + 1;
            }
        }
        len = after_lines(&middle[..len], MAX_COMPARED_LINES);
        (start + len, text.len() - end - start - len)
    };
    let ((old_to, old_unread), (new_to, new_unread)) = (cut(old), cut(new));
    let old_lines: Vec<&str> = old[from..old_to].lines().collect();
    let new_lines: Vec<&str> = new[from..new_to].lines().collect();
    let tail_lines: Vec<&str> = tail.lines().collect();
    let rest_lines = rest.lines().count();
    let unread_lines = |text: &str, to: usize| {
        let unread = &text[to..text.len() - end];
        // The end of a line that was cut in two is not another line.
        let cut_line = to > 0 && !unread.is_empty() && !text[..to].ends_with('\n');
        unread.lines().count() - usize::from(cut_line)
    };
    let left_unread = unread_lines(old, old_to);
    let right_unread = unread_lines(new, new_to);

    let first = head_lines + 1;
    let left_gap = first + old_lines.len();
    let right_gap = first + new_lines.len();
    let mut blocks = Vec::new();
    push_blocks(&mut blocks, &old_lines, &new_lines, (first, first));
    let compared = blocks.len();
    if !tail_lines.is_empty() {
        blocks.push(Block {
            equal: true,
            left_start: left_gap + left_unread,
            right_start: right_gap + right_unread,
            left: &tail_lines,
            right: &tail_lines,
        });
    }

    let count = blocks.len();
    let shown = |i: usize, cap: usize| -> [Range<usize>; 2] {
        let rows = blocks[i].rows();
        if rows <= cap {
            [0..rows, rows..rows]
        } else if !blocks[i].equal || i + 1 == count {
            [0..cap, rows..rows]
        } else if i == 0 {
            [rows - cap..rows, rows..rows]
        } else {
            [0..cap / 2, rows - (cap - cap / 2)..rows]
        }
    };
    let cap_for = |equal: bool, max_rows: usize, min: usize| {
        let of_kind = || (0..count).filter(|i| blocks[*i].equal == equal);
        let longest = of_kind().map(|i| blocks[i].rows()).max().unwrap_or(0);
        let mut cap = fair_cap(of_kind().map(|i| blocks[i].rows()), max_rows).min(longest);
        cap = cap.max(min);
        let bytes = |cap: usize| -> usize {
            of_kind()
                .flat_map(|i| shown(i, cap).into_iter().map(move |rows| (i, rows)))
                .map(|(i, rows)| blocks[i].bytes(rows))
                .sum()
        };
        while cap > min && bytes(cap) > MAX_ROW_BYTES {
            cap /= 2;
        }
        cap
    };
    let changed_cap = cap_for(false, MAX_SIDE_BY_SIDE_DIFF_ROWS, 1);
    let equal_cap = cap_for(true, MAX_SIDE_BY_SIDE_EQUAL_ROWS, 0);

    let mut diff = SideBySideDiff {
        left_total_lines: left_gap - 1 + left_unread + tail_lines.len() + rest_lines,
        right_total_lines: right_gap - 1 + right_unread + tail_lines.len() + rest_lines,
        left_unread_bytes: old_unread as u64,
        right_unread_bytes: new_unread as u64,
        ..SideBySideDiff::default()
    };
    diff.omit(false, 1..first, 1..first);
    let mut changed_left = MAX_SIDE_BY_SIDE_DIFF_ROWS;
    for (i, block) in blocks.iter().enumerate() {
        if i == compared {
            diff.omit(
                true,
                left_gap..left_gap + left_unread,
                right_gap..right_gap + right_unread,
            );
        }
        if block.equal {
            diff.push_block(block, &shown(i, equal_cap));
            continue;
        }
        let paired = block.left.len().min(block.right.len());
        diff.modified_lines += paired;
        diff.deleted_lines += block.left.len() - paired;
        diff.added_lines += block.right.len() - paired;
        let rows = block.rows().min(changed_cap).min(changed_left);
        changed_left -= rows;
        diff.omitted_changed_rows += block.rows() - rows;
        diff.push_block(block, std::slice::from_ref(&(0..rows)));
    }
    if compared == count {
        diff.omit(
            true,
            left_gap..left_gap + left_unread,
            right_gap..right_gap + right_unread,
        );
    }
    let left = diff.left_total_lines + 1;
    let right = diff.right_total_lines + 1;
    diff.omit(false, left - rest_lines..left, right - rest_lines..right);
    diff.truncated =
        diff.omitted_changed_rows > 0 || diff.left_unread_bytes > 0 || diff.right_unread_bytes > 0;
    diff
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
        |entries: &[TreeEntry], src: &ByteSource<'_>| -> Result<(FileState, StoredText)> {
            let Some(te) = entries.iter().find(|e| e.rel_path == rel) else {
                return Ok((FileState::default(), StoredText::default()));
            };
            let state = FileState {
                exists: true,
                kind: Some(te.kind),
                size: te.size,
                mode: te.mode,
                content_hash: te.content_hash,
            };
            if te.kind == FileKind::Dir {
                return Ok((state, StoredText::default()));
            }
            let whole = |bytes| StoredText { bytes, unread: 0 };
            let text = match src.read_entry_payload(te)? {
                EntryPayload::Bytes(b) => whole(b),
                EntryPayload::Purged => whole(b"[PURGED]\n".to_vec()),
                EntryPayload::Large => match te.content_hash {
                    Some(hash) => read_large_prefix_ro(&cas_dir, &hash)?,
                    None => StoredText::default(),
                },
            };
            Ok((state, text))
        };

    let (before_state, old) = extract_side(&left_entries, &left_src)?;
    let (after_state, new) = extract_side(&right_entries, &right_src)?;
    let diff =
        compute_side_by_side_diff(&old.bytes, &new.bytes).with_unread(old.unread, new.unread);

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
