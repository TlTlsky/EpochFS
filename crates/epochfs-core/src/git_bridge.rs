//! Protected `.git` passthrough domain recognition and `GitTransition`
//! milestone anchoring.
//!
//! Reads Git repository `HEAD`, loose refs, `packed-refs`, and `logs/HEAD` reflog directly from
//! `lower_dir/.git` (or the resolved `git_dir` / `common_dir` when `lower_dir/.git` is a
//! `git worktree` / submodule `gitdir:` pointer file, never through the FUSE mount) so milestone
//! transitions can be emitted without re-entering intercepted VFS paths.

#[cfg(any(not(unix), test))]
use std::borrow::Cow;
use std::fs;
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use crate::model::{BranchId, EventMeta, FileState, InodeId, OpKind, RelPath, WorkspaceEvent};
use crate::platform::AttributedIdentity;

const REBASE_MERGE_NAME: &str = "rebase-merge";
const REBASE_APPLY_NAME: &str = "rebase-apply";
const REBASE_MERGE_DIR: &str = ".git/rebase-merge";
const REBASE_APPLY_DIR: &str = ".git/rebase-apply";
const MAX_GIT_POINTER_FILE_BYTES: u64 = 64 * 1024;

/// Resolved per-worktree private `git_dir` and shared repository `common_dir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedGitDirs {
    /// Worktree-specific Git metadata directory (`HEAD`, `ORIG_HEAD`, `logs/HEAD`, `rebase-*`, `index`).
    pub git_dir: PathBuf,
    /// Shared Git repository directory (`refs/heads/*`, `refs/tags/*`, `packed-refs`, `objects/`).
    pub common_dir: PathBuf,
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                let can_pop = matches!(out.components().next_back(), Some(Component::Normal(_)));
                if can_pop {
                    out.pop();
                } else if !out.is_absolute() {
                    out.push(comp.as_os_str());
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Returns `true` when `work_dir/.git` is a regular file (as created by `git worktree add` or
/// `git submodule`), rather than a directory, symlink, or missing entry.
#[must_use]
pub fn is_linked_worktree_dot_git(work_dir: &Path) -> bool {
    fs::symlink_metadata(work_dir.join(".git"))
        .map(|m| !m.file_type().is_symlink() && m.is_file())
        .unwrap_or(false)
}

/// Strips Windows extended-length verbatim path prefixes (`\\?\C:\...` -> `C:\...`,
/// `\\?\UNC\server\share\...` -> `\\server\share\...`) returned by `fs::canonicalize`,
/// leaving device-namespace paths (`\\?\Volume{...}\`) and Unix paths untouched.
#[cfg(any(not(unix), test))]
fn strip_windows_verbatim_prefix(path: &str) -> Cow<'_, str> {
    let Some(rest) = path.strip_prefix(r"\\?\") else {
        return Cow::Borrowed(path);
    };
    if let Some(unc) = rest
        .strip_prefix(r"UNC\")
        .or_else(|| rest.strip_prefix(r"unc\"))
        && !unc.is_empty()
    {
        return Cow::Owned(format!(r"\\{unc}"));
    }
    let bytes = rest.as_bytes();
    if bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/')
    {
        return Cow::Borrowed(rest);
    }
    Cow::Borrowed(path)
}

/// When `work_dir/.git` is a linked-worktree pointer file containing a **relative**
/// `gitdir: <rel_path>` target that resolves to a valid Git directory, returns synthetic
/// normalized file bytes `gitdir: <canonical_abs_git_dir>\n` suitable for transparent read-only
/// VFS presentation on out-of-place FUSE mounts without mutating `work_dir/.git` on disk.
///
/// Returns `None` when `.git` is a directory, missing, malformed, broken, or already contains an
/// absolute `gitdir:` path.
#[must_use]
pub fn virtualized_worktree_dot_git_bytes(work_dir: &Path) -> Option<Vec<u8>> {
    let dot_git = work_dir.join(".git");
    let meta = fs::symlink_metadata(&dot_git).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_GIT_POINTER_FILE_BYTES {
        return None;
    }

    let raw = fs::read_to_string(&dot_git).ok()?;
    let trimmed_bom = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    let first_line = trimmed_bom.lines().next()?.trim();
    let gitdir_raw = first_line.strip_prefix("gitdir:")?.trim();
    if gitdir_raw.is_empty() || gitdir_raw.contains('\0') || Path::new(gitdir_raw).is_absolute() {
        return None;
    }

    let dirs = resolve_git_dirs(work_dir)?;
    #[cfg(unix)]
    let path_bytes = dirs.git_dir.as_os_str().as_bytes();
    #[cfg(not(unix))]
    let cleaned = strip_windows_verbatim_prefix(dirs.git_dir.to_str()?);
    #[cfg(not(unix))]
    let path_bytes = cleaned.as_bytes();

    if path_bytes.is_empty() || path_bytes.iter().any(|b| matches!(b, b'\n' | b'\r' | 0)) {
        return None;
    }

    let mut out = Vec::with_capacity(8 + path_bytes.len() + 1);
    out.extend_from_slice(b"gitdir: ");
    out.extend_from_slice(path_bytes);
    out.push(b'\n');
    Some(out)
}

/// Resolves `(git_dir, common_dir)` for `work_dir`:
/// - Standard repository (`work_dir/.git` is a directory): `git_dir == common_dir == work_dir/.git`.
/// - Linked `git worktree` or submodule (`work_dir/.git` is a regular file starting with `gitdir: <path>`):
///   resolves `<path>` relative to `work_dir` (or absolute), then resolves optional `<git_dir>/commondir`
///   relative to `git_dir`. Returns `None` safely if `.git` is missing, a symlink, malformed, or points
///   to a non-existent/non-directory target.
#[must_use]
pub fn resolve_git_dirs(work_dir: &Path) -> Option<ResolvedGitDirs> {
    let dot_git = work_dir.join(".git");
    let meta = fs::symlink_metadata(&dot_git).ok()?;
    if meta.file_type().is_symlink() {
        return None;
    }
    if meta.is_dir() {
        let dir = fs::canonicalize(&dot_git).unwrap_or_else(|_| normalize_lexical_path(&dot_git));
        return Some(ResolvedGitDirs {
            git_dir: dir.clone(),
            common_dir: dir,
        });
    }
    if !meta.is_file() || meta.len() > MAX_GIT_POINTER_FILE_BYTES {
        return None;
    }

    let raw = fs::read_to_string(&dot_git).ok()?;
    let trimmed_bom = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    let first_line = trimmed_bom.lines().next()?.trim();
    let gitdir_raw = first_line.strip_prefix("gitdir:")?.trim();
    if gitdir_raw.is_empty() || gitdir_raw.contains('\0') {
        return None;
    }

    let gitdir_candidate = if Path::new(gitdir_raw).is_absolute() {
        PathBuf::from(gitdir_raw)
    } else {
        work_dir.join(gitdir_raw)
    };
    let normalized_git_dir = normalize_lexical_path(&gitdir_candidate);
    if !fs::metadata(&normalized_git_dir)
        .map(|m| m.is_dir())
        .unwrap_or(false)
    {
        return None;
    }
    let git_dir = fs::canonicalize(&normalized_git_dir).unwrap_or(normalized_git_dir);

    let commondir_file = git_dir.join("commondir");
    let common_dir = match fs::symlink_metadata(&commondir_file) {
        Ok(cmeta) => {
            if cmeta.file_type().is_symlink()
                || !cmeta.is_file()
                || cmeta.len() > MAX_GIT_POINTER_FILE_BYTES
            {
                return None;
            }
            let common_raw = fs::read_to_string(&commondir_file).ok()?;
            let common_target = common_raw.lines().next()?.trim();
            if common_target.is_empty() || common_target.contains('\0') {
                return None;
            }
            let common_candidate = if Path::new(common_target).is_absolute() {
                PathBuf::from(common_target)
            } else {
                git_dir.join(common_target)
            };
            let normalized_common = normalize_lexical_path(&common_candidate);
            if !fs::metadata(&normalized_common)
                .map(|m| m.is_dir())
                .unwrap_or(false)
            {
                return None;
            }
            fs::canonicalize(&normalized_common).unwrap_or(normalized_common)
        }
        Err(e) if e.kind() == ErrorKind::NotFound => git_dir.clone(),
        Err(_) => return None,
    };

    Some(ResolvedGitDirs {
        git_dir,
        common_dir,
    })
}

/// Snapshot of the Git `HEAD` state read directly from `lower_dir/.git`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHeadState {
    /// Lowercase 40-hex commit SHA, or `None` when `HEAD` points to an unborn branch.
    pub sha: Option<String>,
    /// Active branch name (without `refs/heads/`), or `None` when detached or unborn.
    pub branch: Option<String>,
}

/// High-level Git operation classification recorded in `GitTransition::meta.audit_reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GitOp {
    Commit,
    Switch,
    Reset,
    Rebase,
    Merge,
    Other,
}

impl GitOp {
    /// Returns the canonical contract string (`Commit`, `Switch`, `Reset`, `Rebase`, `Merge`, or `Other`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Commit => "Commit",
            Self::Switch => "Switch",
            Self::Reset => "Reset",
            Self::Rebase => "Rebase",
            Self::Merge => "Merge",
            Self::Other => "Other",
        }
    }
}

/// Detected milestone transition ready to be serialized as an [`OpKind::GitTransition`] event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitTransitionInfo {
    pub before: Option<GitHeadState>,
    pub after: Option<GitHeadState>,
    pub op: GitOp,
}

/// Returns `true` if `s` is a valid 40-character hexadecimal SHA-1 object ID.
#[must_use]
pub fn is_valid_sha1_hex(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Formats `branch_before` / `branch_after` for `GitTransition::meta.audit_reason`:
/// `<name>`, `"detached"`, or `"none"` (when unborn or `.git` is missing).
#[must_use]
pub fn branch_label(state: Option<&GitHeadState>) -> &str {
    match state {
        None => "none",
        Some(s) if s.sha.is_none() => "none",
        Some(s) => s.branch.as_deref().unwrap_or("detached"),
    }
}

/// Returns `true` if `rel_path` is a `.git` metadata file whose mutation or rename target can
/// change `HEAD` or complete a milestone transition.
///
/// Lock files under `.git/refs/heads/*.lock` are excluded because Git writes the `.lock` file
/// first and atomically renames it onto `.git/refs/heads/<branch>`, which triggers via rename.
#[must_use]
pub fn is_relevant_git_file(rel_path: &RelPath) -> bool {
    let s = rel_path.as_str();
    matches!(
        s,
        ".git" | ".git/HEAD" | ".git/packed-refs" | ".git/ORIG_HEAD"
    ) || (s.starts_with(".git/refs/heads/") && !s.ends_with(".lock"))
}

/// Returns `true` if `rel_path` is `.git/rebase-merge` or `.git/rebase-apply`.
#[must_use]
pub fn is_rebase_state_dir(rel_path: &RelPath) -> bool {
    matches!(rel_path.as_str(), REBASE_MERGE_DIR | REBASE_APPLY_DIR)
}

/// Classifies a successful `unlink` (`is_dir == false`) or `rmdir` (`is_dir == true`) under
/// `.git/**`, returning `Some(is_rebase_dir_removal)` when Git state observation should run.
#[must_use]
pub fn classify_relevant_git_removal(rel_path: &RelPath, is_dir: bool) -> Option<bool> {
    if is_dir {
        is_rebase_state_dir(rel_path).then_some(true)
    } else {
        is_relevant_git_file(rel_path).then_some(false)
    }
}

/// Classifies a successful `rename` involving `.git/**`, returning `Some(is_rebase_dir_removal)`
/// if either source or destination is a relevant Git ref/HEAD file or rebase state directory.
#[must_use]
pub fn classify_relevant_git_rename(old_rel: &RelPath, new_rel: &RelPath) -> Option<bool> {
    if is_rebase_state_dir(old_rel) || is_rebase_state_dir(new_rel) {
        return Some(is_rebase_state_dir(old_rel));
    }
    if is_relevant_git_file(old_rel) || is_relevant_git_file(new_rel) {
        return Some(false);
    }
    None
}

/// Returns `true` if `rebase-merge` or `rebase-apply` currently exists inside the worktree's
/// resolved `git_dir`.
#[must_use]
pub fn rebase_dir_exists(lower_dir: &Path) -> bool {
    let Some(dirs) = resolve_git_dirs(lower_dir) else {
        return false;
    };
    fs::symlink_metadata(dirs.git_dir.join(REBASE_MERGE_NAME)).is_ok()
        || fs::symlink_metadata(dirs.git_dir.join(REBASE_APPLY_NAME)).is_ok()
}

#[derive(Debug, PartialEq, Eq)]
enum ParsedHead {
    Symref {
        target_ref: String,
        branch: Option<String>,
    },
    Detached {
        sha: String,
    },
}

fn is_safe_git_ref_path(target_ref: &str) -> bool {
    if target_ref.is_empty() || target_ref.contains('\0') || target_ref.contains('\\') {
        return false;
    }
    let mut comps = Path::new(target_ref).components();
    comps.next().is_some()
        && Path::new(target_ref)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

fn parse_head_contents(raw: &str) -> Option<ParsedHead> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("ref:") {
        let target_ref = rest.trim();
        if !is_safe_git_ref_path(target_ref) {
            return None;
        }
        let branch = target_ref
            .strip_prefix("refs/heads/")
            .filter(|b| !b.is_empty())
            .map(str::to_owned);
        return Some(ParsedHead::Symref {
            target_ref: target_ref.to_owned(),
            branch,
        });
    }
    if is_valid_sha1_hex(trimmed) {
        return Some(ParsedHead::Detached {
            sha: trimmed.to_ascii_lowercase(),
        });
    }
    None
}

/// Looks up `target_ref` in `.git/packed-refs` text, skipping `#` comments and `^<sha>` peeled lines.
#[must_use]
pub fn lookup_packed_ref(packed_refs_contents: &str, target_ref: &str) -> Option<String> {
    for raw_line in packed_refs_contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('^') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let (Some(sha), Some(ref_name)) = (parts.next(), parts.next()) else {
            continue;
        };
        if parts.next().is_some() {
            continue;
        }
        if ref_name == target_ref && is_valid_sha1_hex(sha) {
            return Some(sha.to_ascii_lowercase());
        }
    }
    None
}

fn read_loose_sha(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok().and_then(|raw| {
        let s = raw.trim();
        is_valid_sha1_hex(s).then(|| s.to_ascii_lowercase())
    })
}

/// Reads the current [`GitHeadState`] directly from `lower_dir/.git` (supporting both directory
/// `.git` repositories and `git worktree` / submodule `gitdir:` pointer files).
///
/// Returns `None` if `.git` is missing, malformed, points to a non-existent `git_dir`, or `HEAD`
/// is missing/unparseable.
#[must_use]
pub fn read_git_head_state(lower_dir: &Path) -> Option<GitHeadState> {
    let dirs = resolve_git_dirs(lower_dir)?;
    let head_raw = fs::read_to_string(dirs.git_dir.join("HEAD")).ok()?;
    match parse_head_contents(&head_raw)? {
        ParsedHead::Detached { sha } => Some(GitHeadState {
            sha: Some(sha),
            branch: None,
        }),
        ParsedHead::Symref { target_ref, branch } => {
            let is_shared_ref = target_ref.starts_with("refs/heads/")
                || target_ref.starts_with("refs/tags/")
                || target_ref.starts_with("refs/remotes/");
            let loose_sha = if is_shared_ref {
                read_loose_sha(&dirs.common_dir.join(&target_ref)).or_else(|| {
                    (dirs.git_dir != dirs.common_dir)
                        .then(|| read_loose_sha(&dirs.git_dir.join(&target_ref)))
                        .flatten()
                })
            } else {
                read_loose_sha(&dirs.git_dir.join(&target_ref)).or_else(|| {
                    (dirs.git_dir != dirs.common_dir)
                        .then(|| read_loose_sha(&dirs.common_dir.join(&target_ref)))
                        .flatten()
                })
            };
            let resolved_sha = loose_sha.or_else(|| {
                fs::read_to_string(dirs.common_dir.join("packed-refs"))
                    .ok()
                    .and_then(|raw| lookup_packed_ref(&raw, &target_ref))
                    .or_else(|| {
                        (dirs.git_dir != dirs.common_dir)
                            .then(|| {
                                fs::read_to_string(dirs.git_dir.join("packed-refs"))
                                    .ok()
                                    .and_then(|raw| lookup_packed_ref(&raw, &target_ref))
                            })
                            .flatten()
                    })
            });
            match resolved_sha {
                Some(sha) => Some(GitHeadState {
                    sha: Some(sha),
                    branch,
                }),
                None => Some(GitHeadState {
                    sha: None,
                    branch: None,
                }),
            }
        }
    }
}

/// Parses the reflog message portion of a `.git/logs/HEAD` line into a [`GitOp`].
#[must_use]
pub fn parse_reflog_op(line: &str) -> GitOp {
    let msg = line.split_once('\t').map_or(line, |(_, rhs)| rhs).trim();
    let lower = msg.to_ascii_lowercase();
    if lower.starts_with("commit") {
        GitOp::Commit
    } else if lower.starts_with("checkout:")
        || lower.starts_with("checkout ")
        || lower == "checkout"
        || lower.starts_with("switch:")
        || lower.starts_with("switch ")
        || lower == "switch"
    {
        GitOp::Switch
    } else if lower.starts_with("reset:") || lower.starts_with("reset ") || lower == "reset" {
        GitOp::Reset
    } else if lower.starts_with("rebase") {
        GitOp::Rebase
    } else if lower.starts_with("merge") || lower.starts_with("pull") {
        GitOp::Merge
    } else {
        GitOp::Other
    }
}

fn parse_reflog_line_new_sha(line: &str) -> Option<&str> {
    let (meta_part, _) = line.split_once('\t')?;
    let mut tokens = meta_part.split_whitespace();
    let old_sha = tokens.next()?;
    let new_sha = tokens.next()?;
    (is_valid_sha1_hex(old_sha) && is_valid_sha1_hex(new_sha)).then_some(new_sha)
}

fn read_git_op_from_reflog_dirs(dirs: &ResolvedGitDirs, curr_sha: Option<&str>) -> GitOp {
    let Ok(raw) = fs::read_to_string(dirs.git_dir.join("logs/HEAD")) else {
        return GitOp::Other;
    };
    let Some(last_line) = raw.lines().rev().find(|l| !l.trim().is_empty()) else {
        return GitOp::Other;
    };
    if let Some(reflog_new_sha) = parse_reflog_line_new_sha(last_line)
        && curr_sha.is_none_or(|c| !c.eq_ignore_ascii_case(reflog_new_sha))
    {
        return GitOp::Other;
    }
    parse_reflog_op(last_line)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileMetaStamp {
    len: u64,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    mtime_sec: i64,
    #[cfg(unix)]
    mtime_nsec: i64,
    #[cfg(unix)]
    ctime_sec: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

impl FileMetaStamp {
    fn from_metadata(meta: &fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                len: meta.len(),
                dev: meta.dev(),
                ino: meta.ino(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime_sec: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
            }
        }
        #[cfg(not(unix))]
        {
            Self { len: meta.len() }
        }
    }

    fn from_path(path: &Path) -> Option<Self> {
        let meta = fs::symlink_metadata(path).ok()?;
        Some(Self::from_metadata(&meta))
    }
}

#[derive(Debug, Clone)]
struct WorktreeProbeCache {
    dot_git_stamp: FileMetaStamp,
    commondir_stamp: Option<FileMetaStamp>,
    dirs: ResolvedGitDirs,
    packed_refs_cache: Option<(FileMetaStamp, String, Option<String>)>,
}

fn effective_identity(state: Option<&GitHeadState>) -> (Option<&str>, Option<&str>) {
    match state {
        None => (None, None),
        Some(s) => (
            s.sha.as_deref(),
            if s.sha.is_some() {
                s.branch.as_deref()
            } else {
                None
            },
        ),
    }
}

fn states_differ(a: Option<&GitHeadState>, b: Option<&GitHeadState>) -> bool {
    effective_identity(a) != effective_identity(b)
}

fn branch_changed(a: Option<&GitHeadState>, b: Option<&GitHeadState>) -> bool {
    branch_label(a) != branch_label(b)
}

/// Stateful per-workspace tracker coordinating rebase deferral and deduplicating `GitTransition`
/// emission across multiple VFS views.
#[derive(Debug, Clone)]
pub struct GitHeadTracker {
    lower_dir: PathBuf,
    last_committed: Option<GitHeadState>,
    in_rebase: bool,
    worktree_cache: Option<WorktreeProbeCache>,
}

impl GitHeadTracker {
    /// Initializes the tracker by reading the initial `HEAD` and rebase state from `lower_dir/.git`.
    #[must_use]
    pub fn new(lower_dir: &Path) -> Self {
        Self {
            lower_dir: lower_dir.to_path_buf(),
            last_committed: read_git_head_state(lower_dir),
            in_rebase: rebase_dir_exists(lower_dir),
            worktree_cache: None,
        }
    }

    /// Returns the last committed [`GitHeadState`] known to this tracker.
    #[must_use]
    pub fn last_committed(&self) -> Option<&GitHeadState> {
        self.last_committed.as_ref()
    }

    /// Returns `true` if the tracker is currently deferring transitions for an active rebase.
    #[must_use]
    pub fn in_rebase(&self) -> bool {
        self.in_rebase
    }

    fn resolve_dirs_cached(&mut self) -> Option<ResolvedGitDirs> {
        let dot_git = self.lower_dir.join(".git");
        let meta = match fs::symlink_metadata(&dot_git) {
            Ok(m) => m,
            Err(_) => {
                self.worktree_cache = None;
                return None;
            }
        };
        if meta.file_type().is_symlink() {
            self.worktree_cache = None;
            return None;
        }
        if meta.is_file() {
            let dot_stamp = FileMetaStamp::from_metadata(&meta);
            if let Some(ref cache) = self.worktree_cache
                && cache.dot_git_stamp == dot_stamp
                && FileMetaStamp::from_path(&cache.dirs.git_dir.join("commondir"))
                    == cache.commondir_stamp
                && cache.dirs.git_dir.is_dir()
                && cache.dirs.common_dir.is_dir()
            {
                return Some(cache.dirs.clone());
            }
            let dirs = resolve_git_dirs(&self.lower_dir)?;
            let commondir_stamp = FileMetaStamp::from_path(&dirs.git_dir.join("commondir"));
            self.worktree_cache = Some(WorktreeProbeCache {
                dot_git_stamp: dot_stamp,
                commondir_stamp,
                dirs: dirs.clone(),
                packed_refs_cache: None,
            });
            return Some(dirs);
        }
        self.worktree_cache = None;
        resolve_git_dirs(&self.lower_dir)
    }

    fn lookup_packed_ref_cached(
        &mut self,
        dirs: &ResolvedGitDirs,
        target_ref: &str,
    ) -> Option<String> {
        let common_packed = dirs.common_dir.join("packed-refs");
        let common_sha = if let Some(p_stamp) = FileMetaStamp::from_path(&common_packed) {
            if let Some(ref cache) = self.worktree_cache
                && let Some((ref c_stamp, ref c_ref, ref c_sha)) = cache.packed_refs_cache
                && *c_stamp == p_stamp
                && c_ref == target_ref
            {
                c_sha.clone()
            } else {
                let resolved = fs::read_to_string(&common_packed)
                    .ok()
                    .and_then(|raw| lookup_packed_ref(&raw, target_ref));
                if let Some(ref mut cache) = self.worktree_cache {
                    cache.packed_refs_cache =
                        Some((p_stamp, target_ref.to_owned(), resolved.clone()));
                }
                resolved
            }
        } else {
            if let Some(ref mut cache) = self.worktree_cache {
                cache.packed_refs_cache = None;
            }
            None
        };

        common_sha.or_else(|| {
            (dirs.git_dir != dirs.common_dir)
                .then(|| {
                    fs::read_to_string(dirs.git_dir.join("packed-refs"))
                        .ok()
                        .and_then(|raw| lookup_packed_ref(&raw, target_ref))
                })
                .flatten()
        })
    }

    fn read_head_state_cached(&mut self, dirs: &ResolvedGitDirs) -> Option<GitHeadState> {
        let head_raw = fs::read_to_string(dirs.git_dir.join("HEAD")).ok()?;
        match parse_head_contents(&head_raw)? {
            ParsedHead::Detached { sha } => Some(GitHeadState {
                sha: Some(sha),
                branch: None,
            }),
            ParsedHead::Symref { target_ref, branch } => {
                let is_shared_ref = target_ref.starts_with("refs/heads/")
                    || target_ref.starts_with("refs/tags/")
                    || target_ref.starts_with("refs/remotes/");
                let loose_sha = if is_shared_ref {
                    read_loose_sha(&dirs.common_dir.join(&target_ref)).or_else(|| {
                        (dirs.git_dir != dirs.common_dir)
                            .then(|| read_loose_sha(&dirs.git_dir.join(&target_ref)))
                            .flatten()
                    })
                } else {
                    read_loose_sha(&dirs.git_dir.join(&target_ref)).or_else(|| {
                        (dirs.git_dir != dirs.common_dir)
                            .then(|| read_loose_sha(&dirs.common_dir.join(&target_ref)))
                            .flatten()
                    })
                };
                let resolved_sha =
                    loose_sha.or_else(|| self.lookup_packed_ref_cached(dirs, &target_ref));
                match resolved_sha {
                    Some(sha) => Some(GitHeadState {
                        sha: Some(sha),
                        branch,
                    }),
                    None => Some(GitHeadState {
                        sha: None,
                        branch: None,
                    }),
                }
            }
        }
    }

    /// Checks `lower_dir/.git` for a milestone `HEAD` transition.
    ///
    /// While `.git/rebase-merge` or `.git/rebase-apply` exists, updates `in_rebase = true` and
    /// returns `None` while preserving the pre-rebase state in `last_committed`.
    /// When the rebase directory disappears and `HEAD` differs from `last_committed`, returns a
    /// single [`GitTransitionInfo`] classified as [`GitOp::Rebase`].
    pub fn check_transition(&mut self, is_rebase_dir_removal: bool) -> Option<GitTransitionInfo> {
        let dirs_opt = self.resolve_dirs_cached();
        let in_rebase_now = dirs_opt.as_ref().is_some_and(|dirs| {
            fs::symlink_metadata(dirs.git_dir.join(REBASE_MERGE_NAME)).is_ok()
                || fs::symlink_metadata(dirs.git_dir.join(REBASE_APPLY_NAME)).is_ok()
        });
        if in_rebase_now {
            self.in_rebase = true;
            return None;
        }

        let exited_rebase = self.in_rebase || is_rebase_dir_removal;
        self.in_rebase = false;

        let curr = match dirs_opt.as_ref() {
            Some(dirs) => self.read_head_state_cached(dirs),
            None => None,
        };
        if !states_differ(self.last_committed.as_ref(), curr.as_ref()) {
            return None;
        }

        let op = if exited_rebase {
            GitOp::Rebase
        } else {
            let parsed = match dirs_opt.as_ref() {
                Some(dirs) => {
                    read_git_op_from_reflog_dirs(dirs, curr.as_ref().and_then(|s| s.sha.as_deref()))
                }
                None => GitOp::Other,
            };
            if parsed == GitOp::Other && branch_changed(self.last_committed.as_ref(), curr.as_ref())
            {
                GitOp::Switch
            } else {
                parsed
            }
        };

        Some(GitTransitionInfo {
            before: self.last_committed.clone(),
            after: curr,
            op,
        })
    }

    /// Updates `last_committed` after the corresponding [`OpKind::GitTransition`] event commits.
    pub fn mark_committed(&mut self, after: Option<GitHeadState>) {
        self.last_committed = after;
    }
}

/// Builds an [`OpKind::GitTransition`] [`WorkspaceEvent`] matching the milestone event contract.
#[must_use]
pub fn build_git_transition_event(
    branch_id: BranchId,
    ident: AttributedIdentity,
    timestamp_ns: i64,
    transition: &GitTransitionInfo,
) -> WorkspaceEvent {
    let git_head_before = transition.before.as_ref().and_then(|s| s.sha.clone());
    let git_head_after = transition.after.as_ref().and_then(|s| s.sha.clone());
    let branch_before = branch_label(transition.before.as_ref());
    let branch_after = branch_label(transition.after.as_ref());

    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns,
        actor_id: ident.actor_id,
        session_id: ident.session_id,
        tool: ident.tool,
        trust_level: ident.trust_level,
        evidence: ident.evidence,
        op: OpKind::GitTransition,
        branch_id,
        rel_path: RelPath::new(".git/HEAD").expect("static .git/HEAD is valid RelPath"),
        dst_path: None,
        inode_id: InodeId(0),
        before_state: FileState::default(),
        after_state: FileState::default(),
        meta: EventMeta {
            coalesced_count: 1,
            audit_reason: Some(format!(
                "git_op={};branch_before={};branch_after={}",
                transition.op.as_str(),
                branch_before,
                branch_after,
            )),
            git_head_before,
            git_head_after,
            ..EventMeta::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const SHA_C: &str = "cccccccccccccccccccccccccccccccccccccccc";
    const SHA_ZERO: &str = "0000000000000000000000000000000000000000";

    #[test]
    fn parse_head_variants_and_missing_git() {
        let dir = tempfile::TempDir::new().unwrap();
        assert_eq!(read_git_head_state(dir.path()), None);

        // Broken / non-existent gitdir pointer file safely returns None.
        fs::write(dir.path().join(".git"), "gitdir: /somewhere/else\n").unwrap();
        assert_eq!(read_git_head_state(dir.path()), None);
        fs::remove_file(dir.path().join(".git")).unwrap();

        let git = dir.path().join(".git");
        fs::create_dir_all(git.join("refs/heads/feat")).unwrap();

        // Unborn branch
        fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        assert_eq!(
            read_git_head_state(dir.path()),
            Some(GitHeadState {
                sha: None,
                branch: None,
            })
        );
        assert_eq!(
            branch_label(read_git_head_state(dir.path()).as_ref()),
            "none"
        );

        // Loose ref resolution (including nested branch name with '/')
        fs::write(git.join("HEAD"), "ref: refs/heads/feat/git-coexist\n").unwrap();
        fs::write(
            git.join("refs/heads/feat/git-coexist"),
            format!("{}\n", SHA_A.to_ascii_uppercase()),
        )
        .unwrap();
        let state = read_git_head_state(dir.path()).unwrap();
        assert_eq!(
            state,
            GitHeadState {
                sha: Some(SHA_A.to_string()),
                branch: Some("feat/git-coexist".to_string()),
            }
        );
        assert_eq!(branch_label(Some(&state)), "feat/git-coexist");

        // Detached HEAD
        fs::write(git.join("HEAD"), format!("{SHA_B}\n")).unwrap();
        let detached = read_git_head_state(dir.path()).unwrap();
        assert_eq!(
            detached,
            GitHeadState {
                sha: Some(SHA_B.to_string()),
                branch: None,
            }
        );
        assert_eq!(branch_label(Some(&detached)), "detached");
    }

    #[test]
    fn packed_refs_and_loose_ref_precedence_with_peeled_lines() {
        let dir = tempfile::TempDir::new().unwrap();
        let git = dir.path().join(".git");
        fs::create_dir_all(git.join("refs/heads")).unwrap();

        fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::write(
            git.join("packed-refs"),
            format!(
                "# pack-refs with: peeled fully-peeled sorted\n\
                 {SHA_A} refs/tags/v1.0\n\
                 ^{SHA_C}\n\
                 {SHA_B} refs/heads/main\n"
            ),
        )
        .unwrap();

        // Falls back to packed-refs when loose ref does not exist; ignores peeled tag ^line.
        assert_eq!(
            read_git_head_state(dir.path()),
            Some(GitHeadState {
                sha: Some(SHA_B.to_string()),
                branch: Some("main".to_string()),
            })
        );

        // Loose ref overrides packed-refs when both exist.
        fs::write(git.join("refs/heads/main"), format!("{SHA_C}\n")).unwrap();
        assert_eq!(
            read_git_head_state(dir.path()),
            Some(GitHeadState {
                sha: Some(SHA_C.to_string()),
                branch: Some("main".to_string()),
            })
        );
    }

    #[test]
    fn reflog_hint_parsing_covers_all_ops_and_fallbacks() {
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_ZERO} {SHA_A} Test <t@e.com> 1700000000 +0000\tcommit (initial): init"
            )),
            GitOp::Commit
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_A} {SHA_B} Test <t@e.com> 1700000000 +0000\tcommit (amend): tweak"
            )),
            GitOp::Commit
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_A} {SHA_A} Test <t@e.com> 1700000000 +0000\tcheckout: moving from main to feat"
            )),
            GitOp::Switch
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_A} {SHA_A} Test <t@e.com> 1700000000 +0000\tswitch: moving from main to feat"
            )),
            GitOp::Switch
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_B} {SHA_A} Test <t@e.com> 1700000000 +0000\treset: moving to HEAD~1"
            )),
            GitOp::Reset
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_A} {SHA_B} Test <t@e.com> 1700000000 +0000\trebase (finish): returning to refs/heads/feat"
            )),
            GitOp::Rebase
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_A} {SHA_B} Test <t@e.com> 1700000000 +0000\tmerge feat: Fast-forward"
            )),
            GitOp::Merge
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_A} {SHA_B} Test <t@e.com> 1700000000 +0000\tpull origin main: Fast-forward"
            )),
            GitOp::Merge
        );
        assert_eq!(
            parse_reflog_op(&format!(
                "{SHA_A} {SHA_B} Test <t@e.com> 1700000000 +0000\tbranch: custom"
            )),
            GitOp::Other
        );
    }

    #[test]
    fn relevance_filter_matches_only_expected_git_targets() {
        let head = RelPath::new(".git/HEAD").unwrap();
        let packed = RelPath::new(".git/packed-refs").unwrap();
        let orig = RelPath::new(".git/ORIG_HEAD").unwrap();
        let branch_ref = RelPath::new(".git/refs/heads/feat/sub").unwrap();
        let branch_lock = RelPath::new(".git/refs/heads/main.lock").unwrap();
        let index_lock = RelPath::new(".git/index.lock").unwrap();
        let index = RelPath::new(".git/index").unwrap();
        let loose_obj = RelPath::new(".git/objects/aa/bbcc").unwrap();
        let rebase_merge = RelPath::new(".git/rebase-merge").unwrap();
        let rebase_apply = RelPath::new(".git/rebase-apply").unwrap();
        let rebase_inner = RelPath::new(".git/rebase-merge/done").unwrap();

        assert!(is_relevant_git_file(&head));
        assert!(is_relevant_git_file(&packed));
        assert!(is_relevant_git_file(&orig));
        assert!(is_relevant_git_file(&branch_ref));
        assert!(!is_relevant_git_file(&branch_lock));
        assert!(!is_relevant_git_file(&index_lock));
        assert!(!is_relevant_git_file(&index));
        assert!(!is_relevant_git_file(&loose_obj));

        assert_eq!(
            classify_relevant_git_removal(&rebase_merge, true),
            Some(true)
        );
        assert_eq!(
            classify_relevant_git_removal(&rebase_apply, true),
            Some(true)
        );
        assert_eq!(classify_relevant_git_removal(&rebase_inner, false), None);
        assert_eq!(
            classify_relevant_git_removal(&branch_ref, false),
            Some(false)
        );
        assert_eq!(classify_relevant_git_removal(&index_lock, false), None);

        assert_eq!(
            classify_relevant_git_rename(&RelPath::new(".git/HEAD.lock").unwrap(), &head),
            Some(false)
        );
        assert_eq!(
            classify_relevant_git_rename(
                &branch_lock,
                &RelPath::new(".git/refs/heads/main").unwrap()
            ),
            Some(false)
        );
        assert_eq!(classify_relevant_git_rename(&index_lock, &index), None);
        assert_eq!(
            classify_relevant_git_rename(
                &rebase_merge,
                &RelPath::new(".git/rebase-merge.bak").unwrap()
            ),
            Some(true)
        );
    }

    #[test]
    fn tracker_defers_during_rebase_and_emits_once_on_completion_or_skips_on_abort() {
        let dir = tempfile::TempDir::new().unwrap();
        let git = dir.path().join(".git");
        fs::create_dir_all(git.join("refs/heads")).unwrap();
        fs::create_dir_all(git.join("logs")).unwrap();
        fs::write(git.join("HEAD"), "ref: refs/heads/feat\n").unwrap();
        fs::write(git.join("refs/heads/feat"), format!("{SHA_A}\n")).unwrap();

        let mut tracker = GitHeadTracker::new(dir.path());
        assert_eq!(
            tracker.last_committed(),
            Some(&GitHeadState {
                sha: Some(SHA_A.to_string()),
                branch: Some("feat".to_string()),
            })
        );
        assert!(!tracker.in_rebase());

        // Start rebase: create .git/rebase-merge, detach HEAD, move branch, reattach HEAD.
        fs::create_dir_all(git.join("rebase-merge")).unwrap();
        fs::write(git.join("HEAD"), format!("{SHA_B}\n")).unwrap();
        assert_eq!(tracker.check_transition(false), None);
        assert!(tracker.in_rebase());

        fs::write(git.join("refs/heads/feat"), format!("{SHA_C}\n")).unwrap();
        fs::write(git.join("HEAD"), "ref: refs/heads/feat\n").unwrap();
        assert_eq!(tracker.check_transition(false), None);

        // End rebase: remove .git/rebase-merge -> single Rebase transition SHA_A -> SHA_C.
        fs::remove_dir_all(git.join("rebase-merge")).unwrap();
        let tr = tracker
            .check_transition(true)
            .expect("rebase completion should emit one transition");
        assert_eq!(tr.op, GitOp::Rebase);
        assert_eq!(
            tr.before,
            Some(GitHeadState {
                sha: Some(SHA_A.to_string()),
                branch: Some("feat".to_string()),
            })
        );
        assert_eq!(
            tr.after,
            Some(GitHeadState {
                sha: Some(SHA_C.to_string()),
                branch: Some("feat".to_string()),
            })
        );
        tracker.mark_committed(tr.after);
        assert!(!tracker.in_rebase());

        // Aborted rebase: returns to SHA_C on feat -> no transition emitted.
        fs::create_dir_all(git.join("rebase-apply")).unwrap();
        fs::write(git.join("HEAD"), format!("{SHA_B}\n")).unwrap();
        assert_eq!(tracker.check_transition(false), None);
        fs::write(git.join("HEAD"), "ref: refs/heads/feat\n").unwrap();
        fs::remove_dir_all(git.join("rebase-apply")).unwrap();
        assert_eq!(tracker.check_transition(true), None);
        assert!(!tracker.in_rebase());
    }

    #[test]
    fn tracker_falls_back_to_switch_when_branch_changes_without_reflog_match() {
        let dir = tempfile::TempDir::new().unwrap();
        let git = dir.path().join(".git");
        fs::create_dir_all(git.join("refs/heads")).unwrap();
        fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::write(git.join("refs/heads/main"), format!("{SHA_A}\n")).unwrap();

        let mut tracker = GitHeadTracker::new(dir.path());
        fs::write(git.join("refs/heads/feat"), format!("{SHA_A}\n")).unwrap();
        fs::write(git.join("HEAD"), "ref: refs/heads/feat\n").unwrap();

        let tr = tracker
            .check_transition(false)
            .expect("branch change without reflog should emit");
        assert_eq!(tr.op, GitOp::Switch);
        assert_eq!(branch_label(tr.before.as_ref()), "main");
        assert_eq!(branch_label(tr.after.as_ref()), "feat");
    }

    #[test]
    fn resolve_git_dirs_supports_worktree_relative_and_absolute_gitdir_commondir_and_malformed() {
        let dir = tempfile::TempDir::new().unwrap();
        let main_git = dir.path().join("main_repo/.git");
        let wt_git = main_git.join("worktrees/wt-alpha");
        let wt_work = dir.path().join("trees/wt-alpha");
        fs::create_dir_all(main_git.join("refs/heads")).unwrap();
        fs::create_dir_all(wt_git.join("logs")).unwrap();
        fs::create_dir_all(&wt_work).unwrap();

        fs::write(wt_git.join("commondir"), "../..\n").unwrap();
        fs::write(wt_git.join("HEAD"), "ref: refs/heads/wt-branch\n").unwrap();
        fs::write(
            main_git.join("packed-refs"),
            format!("{SHA_A} refs/heads/wt-branch\n"),
        )
        .unwrap();

        // 1. Relative `gitdir:` from work_dir + relative `commondir` from git_dir.
        fs::write(
            wt_work.join(".git"),
            "gitdir: ../../main_repo/.git/worktrees/wt-alpha\r\n",
        )
        .unwrap();
        let resolved = resolve_git_dirs(&wt_work).expect("valid relative worktree gitdir");
        assert_eq!(resolved.git_dir, fs::canonicalize(&wt_git).unwrap());
        assert_eq!(resolved.common_dir, fs::canonicalize(&main_git).unwrap());
        assert_eq!(
            read_git_head_state(&wt_work),
            Some(GitHeadState {
                sha: Some(SHA_A.to_string()),
                branch: Some("wt-branch".to_string()),
            })
        );

        // 2. Shared loose ref in `common_dir` overrides `packed-refs`, and worktree `rebase-merge` is detected.
        fs::write(main_git.join("refs/heads/wt-branch"), format!("{SHA_B}\n")).unwrap();
        assert_eq!(
            read_git_head_state(&wt_work),
            Some(GitHeadState {
                sha: Some(SHA_B.to_string()),
                branch: Some("wt-branch".to_string()),
            })
        );
        assert!(!rebase_dir_exists(&wt_work));
        fs::create_dir_all(wt_git.join("rebase-merge")).unwrap();
        assert!(rebase_dir_exists(&wt_work));
        fs::remove_dir_all(wt_git.join("rebase-merge")).unwrap();

        // 3. Absolute `gitdir:` path.
        fs::write(
            wt_work.join(".git"),
            format!("gitdir: {}\n", wt_git.display()),
        )
        .unwrap();
        let resolved_abs = resolve_git_dirs(&wt_work).expect("valid absolute worktree gitdir");
        assert_eq!(resolved_abs, resolved);

        // 4. Malformed `.git` or broken `commondir` degrades safely to `None`.
        for bad in ["", "not-a-gitdir-line\n", "gitdir:   \n"] {
            fs::write(wt_work.join(".git"), bad).unwrap();
            assert_eq!(resolve_git_dirs(&wt_work), None);
            assert_eq!(read_git_head_state(&wt_work), None);
        }
        fs::write(
            wt_work.join(".git"),
            format!("gitdir: {}\n", wt_git.display()),
        )
        .unwrap();
        fs::write(wt_git.join("commondir"), "/nonexistent/common/dir\n").unwrap();
        assert_eq!(resolve_git_dirs(&wt_work), None);
    }

    #[test]
    fn strip_windows_verbatim_prefix_and_virtualized_worktree_dot_git_bytes() {
        assert_eq!(
            strip_windows_verbatim_prefix(r"\\?\C:\repo\.git\worktrees\wt"),
            r"C:\repo\.git\worktrees\wt"
        );
        assert_eq!(
            strip_windows_verbatim_prefix(r"\\?\UNC\server\share\repo\.git"),
            r"\\server\share\repo\.git"
        );
        assert_eq!(
            strip_windows_verbatim_prefix(r"\\?\Volume{1234-5678}\repo\.git"),
            r"\\?\Volume{1234-5678}\repo\.git"
        );
        assert_eq!(
            strip_windows_verbatim_prefix("/home/user/repo/.git"),
            "/home/user/repo/.git"
        );

        let dir = tempfile::TempDir::new().unwrap();
        let main_git = dir.path().join("main_repo/.git");
        let wt_git = main_git.join("worktrees/wt-virt");
        let wt_work = dir.path().join("trees/wt-virt");
        fs::create_dir_all(&wt_git).unwrap();
        fs::create_dir_all(&wt_work).unwrap();
        fs::write(wt_git.join("commondir"), "../..\n").unwrap();
        fs::write(wt_git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::write(
            wt_work.join(".git"),
            "gitdir: ../../main_repo/.git/worktrees/wt-virt\n",
        )
        .unwrap();

        let bytes = virtualized_worktree_dot_git_bytes(&wt_work)
            .expect("relative worktree .git should virtualize");
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.starts_with("gitdir: "));
        assert!(text.ends_with('\n'));
        let target = text.trim_start_matches("gitdir: ").trim_end_matches('\n');
        assert!(
            !target.starts_with(r"\\?\"),
            "virtualized gitdir must strip Windows verbatim prefix: {target}"
        );
        assert!(Path::new(target).is_dir());
    }
}
