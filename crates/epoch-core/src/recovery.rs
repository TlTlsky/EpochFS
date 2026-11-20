//! Workspace layout bootstrap and startup crash recovery (`zone_a`).

use std::collections::VecDeque;
use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::{EpochError, EpochResult};
use crate::wal_store::WalStore;

const MAX_SYMLINK_HOPS: usize = 40;
const DEFAULT_EPOCH_DIR_NAME: &str = ".epoch";
const INTERNAL_STORE_SUBDIRS: &[&str] = &["cas", "cas/blobs", "cas/staging", "locks", "run"];
const INTERNAL_STORE_FILES: &[&str] = &[
    "meta.sqlite",
    "meta.sqlite-wal",
    "meta.sqlite-shm",
    "meta.sqlite-journal",
    "m1_vfs_audit.jsonl",
];

/// Result of resolving a candidate filesystem path without creating or mutating any files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPathInfo {
    /// Symlink-expanded absolute path (preserving normalized non-existent trailing segments).
    pub effective_path: PathBuf,
    /// Canonical paths of symbolic links traversed during resolution.
    pub visited_symlinks: Vec<PathBuf>,
}

#[derive(Debug, Clone)]
enum PathStep {
    Root,
    Cur,
    Parent,
    Normal(OsString),
}

fn push_path_steps_front(path: &Path, queue: &mut VecDeque<PathStep>) {
    let steps: Vec<PathStep> = path
        .components()
        .filter_map(|comp| match comp {
            Component::Prefix(_) => None,
            Component::RootDir => Some(PathStep::Root),
            Component::CurDir => Some(PathStep::Cur),
            Component::ParentDir => Some(PathStep::Parent),
            Component::Normal(os) => Some(PathStep::Normal(os.to_os_string())),
        })
        .collect();
    for step in steps.into_iter().rev() {
        queue.push_front(step);
    }
}

/// Resolves `raw_path` into its canonical effective path (expanding all existing symlinks and
/// normalizing `.` / `..` as well as non-existent trailing segments) WITHOUT touching disk.
///
/// When `require_dir` is `true`, an existing final target that is not a directory returns an error.
fn resolve_effective_path_inner(
    raw_path: &Path,
    require_dir: bool,
) -> EpochResult<ResolvedPathInfo> {
    if raw_path.as_os_str().is_empty() {
        return Err(EpochError::InvalidArgument(
            "path must not be empty".to_string(),
        ));
    }

    let mut current = if raw_path.is_absolute() {
        PathBuf::from("/")
    } else {
        std::env::current_dir()?.canonicalize()?
    };

    let mut queue = VecDeque::new();
    push_path_steps_front(raw_path, &mut queue);

    let mut visited_symlinks = Vec::new();
    let mut missing_tail_depth: usize = 0;
    let mut symlink_hops: usize = 0;

    while let Some(step) = queue.pop_front() {
        match step {
            PathStep::Root => {
                current = PathBuf::from("/");
                missing_tail_depth = 0;
            }
            PathStep::Cur => {
                if missing_tail_depth == 0 && !fs::metadata(&current)?.is_dir() {
                    return Err(EpochError::InvalidArgument(format!(
                        "path component is not a directory: {}",
                        current.display()
                    )));
                }
            }
            PathStep::Parent => {
                if missing_tail_depth > 0 {
                    current.pop();
                    missing_tail_depth -= 1;
                } else {
                    if !fs::metadata(&current)?.is_dir() {
                        return Err(EpochError::InvalidArgument(format!(
                            "path component is not a directory: {}",
                            current.display()
                        )));
                    }
                    current.pop();
                }
            }
            PathStep::Normal(name) => {
                if missing_tail_depth > 0 {
                    current.push(&name);
                    missing_tail_depth += 1;
                    continue;
                }

                if !fs::metadata(&current)?.is_dir() {
                    return Err(EpochError::InvalidArgument(format!(
                        "parent path component is not a directory: {}",
                        current.display()
                    )));
                }

                let next = current.join(&name);
                match fs::symlink_metadata(&next) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        symlink_hops += 1;
                        if symlink_hops > MAX_SYMLINK_HOPS {
                            return Err(EpochError::InvalidArgument(format!(
                                "too many symbolic link levels while resolving '{}'",
                                raw_path.display()
                            )));
                        }
                        visited_symlinks.push(next.clone());
                        let target = fs::read_link(&next)?;
                        push_path_steps_front(&target, &mut queue);
                    }
                    Ok(meta) => {
                        if (!queue.is_empty() || require_dir) && !meta.is_dir() {
                            return Err(EpochError::InvalidArgument(format!(
                                "store path is not a directory: {}",
                                next.display()
                            )));
                        }
                        current = next;
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {
                        current = next;
                        missing_tail_depth = 1;
                    }
                    Err(err) => return Err(EpochError::Io(err)),
                }
            }
        }
    }

    Ok(ResolvedPathInfo {
        effective_path: current,
        visited_symlinks,
    })
}

/// Resolves a directory path (such as `--store`) without creating or mutating any files on disk.
pub fn resolve_effective_path_no_touch(raw_path: &Path) -> EpochResult<ResolvedPathInfo> {
    resolve_effective_path_inner(raw_path, true)
}

fn check_visited_symlinks_disjoint(
    visited: &[PathBuf],
    canon_workspace: &Path,
    default_hidden_epoch: &Path,
    canon_mountpoint: Option<&Path>,
    context_label: &str,
) -> EpochResult<()> {
    for sym in visited {
        if sym == canon_workspace
            || (sym.starts_with(canon_workspace) && !sym.starts_with(default_hidden_epoch))
            || canon_workspace.starts_with(sym)
        {
            return Err(EpochError::InvalidArgument(format!(
                "{context_label} traverses workspace symlink '{}' overlapping backing root '{}'",
                sym.display(),
                canon_workspace.display()
            )));
        }
        if let Some(mnt) = canon_mountpoint {
            if sym == mnt || sym.starts_with(mnt) || mnt.starts_with(sym) {
                return Err(EpochError::InvalidArgument(format!(
                    "{context_label} traverses symlink '{}' overlapping mountpoint '{}' and must be disjoint",
                    sym.display(),
                    mnt.display()
                )));
            }
        }
    }
    Ok(())
}

/// Validates the effective `--store` directory (or default `<workspace>/.epoch`) against
/// `canon_workspace` (`backing`) and optional `canon_mountpoint` WITHOUT creating directories,
/// databases, or running staging cleanup.
///
/// Permits:
/// - Default hidden `<canon_workspace>/.epoch`;
/// - External disjoint `--store <dir>`;
/// - Documented parent workspace store layout (`README.md` §1.3 / `docs/02` §1) where `--store <ws_root>`
///   is an ancestor of `backing` (e.g. `<ws_root>/backing/main/`) and all concrete internal store
///   subpaths (`cas/`, `locks/`, `run/`, `meta.sqlite*`, `m1_vfs_audit.jsonl`) remain strictly
///   disjoint from `canon_workspace`.
///
/// Rejects:
/// 1. `effective_store == canon_workspace`;
/// 2. `effective_store` inside `canon_workspace` other than `<canon_workspace>/.epoch` (or traversing
///    a visible non-`.epoch` symlink inside `canon_workspace`);
/// 3. Overlap between `canon_workspace` and any concrete internal store artifact/directory;
/// 4. Any overlap between `effective_store` (or its internal artifacts) and `canon_mountpoint`.
pub fn validate_store_against_workspace_and_mount(
    canon_workspace: &Path,
    canon_mountpoint: Option<&Path>,
    store_dir: Option<&Path>,
) -> EpochResult<PathBuf> {
    let default_hidden_epoch = canon_workspace.join(DEFAULT_EPOCH_DIR_NAME);
    let candidate_raw = store_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(|| default_hidden_epoch.clone());

    let resolved = resolve_effective_path_no_touch(&candidate_raw)?;
    let effective_store = resolved.effective_path;

    if effective_store == canon_workspace {
        return Err(EpochError::InvalidArgument(format!(
            "--store directory '{}' must not equal workspace backing root '{}'",
            effective_store.display(),
            canon_workspace.display()
        )));
    }
    if effective_store.starts_with(canon_workspace) && effective_store != default_hidden_epoch {
        return Err(EpochError::InvalidArgument(format!(
            "--store directory '{}' resides inside workspace backing root '{}' and would appear in the mounted view; use default '.epoch', a parent store root (e.g. with backing/main/), or an external disjoint directory",
            effective_store.display(),
            canon_workspace.display()
        )));
    }
    for sym in &resolved.visited_symlinks {
        if sym.starts_with(canon_workspace) && sym != &default_hidden_epoch {
            return Err(EpochError::InvalidArgument(format!(
                "--store path traverses visible workspace symlink '{}' inside backing root '{}'",
                sym.display(),
                canon_workspace.display()
            )));
        }
    }

    // Check concrete internal store subpaths (`cas`, `locks`, `run`, `meta.sqlite*`, `m1_vfs_audit.jsonl`)
    // INCLUDING intermediate symlinks (`visited_symlinks`) so neither final targets nor symlink hops
    // cross `canon_workspace` or `canon_mountpoint`, while allowing clean parent `--store <ws_root>`
    // with `backing = <ws_root>/backing/main/`.
    if effective_store != default_hidden_epoch {
        for rel_sub in INTERNAL_STORE_SUBDIRS {
            let sub_resolved = resolve_effective_path_inner(&effective_store.join(rel_sub), true)?;
            check_visited_symlinks_disjoint(
                &sub_resolved.visited_symlinks,
                canon_workspace,
                &default_hidden_epoch,
                canon_mountpoint,
                &format!("--store internal directory '{rel_sub}'"),
            )?;
            let sub_eff = sub_resolved.effective_path;
            if canon_workspace == sub_eff || canon_workspace.starts_with(&sub_eff) {
                return Err(EpochError::InvalidArgument(format!(
                    "--store internal directory '{}' overlaps workspace backing root '{}'",
                    sub_eff.display(),
                    canon_workspace.display()
                )));
            }
            if sub_eff.starts_with(canon_workspace) && !sub_eff.starts_with(&default_hidden_epoch) {
                return Err(EpochError::InvalidArgument(format!(
                    "--store internal directory '{}' resolves inside workspace backing root '{}'",
                    sub_eff.display(),
                    canon_workspace.display()
                )));
            }
            if let Some(mnt) = canon_mountpoint {
                if sub_eff == mnt || sub_eff.starts_with(mnt) || mnt.starts_with(&sub_eff) {
                    return Err(EpochError::InvalidArgument(format!(
                        "--store internal directory '{}' and mountpoint '{}' must be disjoint",
                        sub_eff.display(),
                        mnt.display()
                    )));
                }
            }
        }

        for rel_file in INTERNAL_STORE_FILES {
            let file_resolved =
                resolve_effective_path_inner(&effective_store.join(rel_file), false)?;
            check_visited_symlinks_disjoint(
                &file_resolved.visited_symlinks,
                canon_workspace,
                &default_hidden_epoch,
                canon_mountpoint,
                &format!("--store internal artifact '{rel_file}'"),
            )?;
            let file_eff = file_resolved.effective_path;
            if file_eff == canon_workspace
                || (file_eff.starts_with(canon_workspace)
                    && !file_eff.starts_with(&default_hidden_epoch))
            {
                return Err(EpochError::InvalidArgument(format!(
                    "--store internal artifact '{}' resolves inside workspace backing root '{}'",
                    file_eff.display(),
                    canon_workspace.display()
                )));
            }
            if let Some(mnt) = canon_mountpoint {
                if file_eff == mnt || file_eff.starts_with(mnt) {
                    return Err(EpochError::InvalidArgument(format!(
                        "--store internal artifact '{}' and mountpoint '{}' must be disjoint",
                        file_eff.display(),
                        mnt.display()
                    )));
                }
            }
        }
    }

    if let Some(mnt) = canon_mountpoint {
        if effective_store == mnt
            || effective_store.starts_with(mnt)
            || mnt.starts_with(&effective_store)
        {
            return Err(EpochError::InvalidArgument(format!(
                "--store directory '{}' and mountpoint '{}' must be disjoint",
                effective_store.display(),
                mnt.display()
            )));
        }
        for sym in &resolved.visited_symlinks {
            if sym == mnt || sym.starts_with(mnt) {
                return Err(EpochError::InvalidArgument(format!(
                    "--store path traverses mountpoint '{}' and must be disjoint",
                    mnt.display()
                )));
            }
        }
    }

    Ok(effective_store)
}

/// Canonical directory and database layout for a workspace's metadata & CAS store
/// (either `<workspace_root>/.epoch/` by default or an explicit out-of-band `--store <dir>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceLayout {
    pub workspace_root: PathBuf,
    pub epoch_dir: PathBuf,
    pub cas_dir: PathBuf,
    pub cas_blobs_dir: PathBuf,
    pub cas_staging_dir: PathBuf,
    pub meta_db_path: PathBuf,
}

impl WorkspaceLayout {
    /// Computes layout paths rooted at an explicit `store_dir` without touching the filesystem.
    pub fn from_store_dir(workspace_root: impl AsRef<Path>, store_dir: impl AsRef<Path>) -> Self {
        let workspace_root = workspace_root.as_ref().to_path_buf();
        let epoch_dir = store_dir.as_ref().to_path_buf();
        let cas_dir = epoch_dir.join("cas");
        let cas_blobs_dir = cas_dir.join("blobs");
        let cas_staging_dir = cas_dir.join("staging");
        let meta_db_path = epoch_dir.join("meta.sqlite");
        Self {
            workspace_root,
            epoch_dir,
            cas_dir,
            cas_blobs_dir,
            cas_staging_dir,
            meta_db_path,
        }
    }

    /// Computes canonical `<workspace_root>/.epoch/` paths without touching the filesystem.
    pub fn from_root(workspace_root: impl AsRef<Path>) -> Self {
        let root = workspace_root.as_ref();
        Self::from_store_dir(root, root.join(".epoch"))
    }

    /// Returns the canonical M1 VFS JSONL attribution audit log path inside `epoch_dir`.
    pub fn audit_log_path(&self) -> PathBuf {
        self.epoch_dir.join("m1_vfs_audit.jsonl")
    }

    /// Idempotently initializes the effective store directory (`store_dir` if provided,
    /// otherwise `<workspace_root>/.epoch/`), its `cas/blobs` and `cas/staging` subdirectories,
    /// and `meta.sqlite` (SQLite WAL + `SCHEMA_SQL`).
    ///
    /// When an explicit `store_dir` is supplied, `<workspace_root>/.epoch/` is NOT created,
    /// preventing split-brain metadata or duplicate `meta.sqlite` files.
    pub fn init_with_store(
        workspace_root: impl AsRef<Path>,
        store_dir: Option<&Path>,
    ) -> EpochResult<Self> {
        let canon_workspace = workspace_root.as_ref().canonicalize()?;
        let effective_store =
            validate_store_against_workspace_and_mount(&canon_workspace, None, store_dir)?;

        fs::create_dir_all(&effective_store)?;
        let resolved_store = effective_store.canonicalize().unwrap_or(effective_store);

        let layout = Self::from_store_dir(&canon_workspace, resolved_store);
        fs::create_dir_all(&layout.cas_blobs_dir)?;
        fs::create_dir_all(&layout.cas_staging_dir)?;
        let _store = WalStore::open(&layout.meta_db_path)?;
        Ok(layout)
    }

    /// Idempotently initializes `<workspace_root>/.epoch/`, `.epoch/cas/blobs`, `.epoch/cas/staging`,
    /// and `.epoch/meta.sqlite` (SQLite WAL + `SCHEMA_SQL`).
    pub fn init(workspace_root: impl AsRef<Path>) -> EpochResult<Self> {
        Self::init_with_store(workspace_root, None)
    }

    /// Opens the initialized `WalStore` for this workspace layout.
    pub fn open_wal_store(&self) -> EpochResult<WalStore> {
        WalStore::open(&self.meta_db_path)
    }
}

/// Summary returned by startup crash reconciliation.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub cleaned_staging_parts: usize,
    pub aborted_pending_epochs: usize,
    pub wal_checkpoint_ok: bool,
}

impl RecoveryReport {
    pub fn to_json(&self) -> EpochResult<String> {
        serde_json::to_string(self)
            .map_err(|err| crate::types::EpochError::Internal(err.to_string()))
    }
}

/// Reconciles leftover CAS staging files, stale `PENDING` epochs, and WAL state on startup.
pub fn reconcile_workspace(layout: &WorkspaceLayout) -> EpochResult<RecoveryReport> {
    let mut report = RecoveryReport::default();

    if layout.cas_staging_dir.is_dir() {
        for entry in fs::read_dir(&layout.cas_staging_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                fs::remove_file(&path)?;
                report.cleaned_staging_parts += 1;
            }
        }
    }

    let store = layout.open_wal_store()?;
    store.with_connection(|conn| {
        let aborted = conn.execute(
            "UPDATE epochs SET status = 'ABORTED' WHERE status = 'PENDING'",
            [],
        )?;
        report.aborted_pending_epochs = aborted;
        conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);")?;
        report.wal_checkpoint_ok = true;
        Ok(())
    })?;

    Ok(report)
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn workspace_layout_init_and_reconcile_clean_staging_and_pending_epochs() {
        let dir = tempdir().expect("create tempdir");
        let layout = WorkspaceLayout::init(dir.path()).expect("init workspace layout");

        assert!(layout.epoch_dir.is_dir());
        assert!(layout.cas_blobs_dir.is_dir());
        assert!(layout.cas_staging_dir.is_dir());
        assert!(layout.meta_db_path.is_file());

        // Seed a leftover staging temp file and a dangling PENDING epoch.
        fs::write(layout.cas_staging_dir.join("orphan.tmp"), b"partial").unwrap();
        let store = layout.open_wal_store().unwrap();
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO epochs (epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms)
                     VALUES (1, NULL, 'MICRO_BURST', 'PENDING', 'crash', 'agent:a', 100, NULL)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();

        let report = reconcile_workspace(&layout).expect("reconcile workspace");
        assert_eq!(report.cleaned_staging_parts, 1);
        assert_eq!(report.aborted_pending_epochs, 1);
        assert!(report.wal_checkpoint_ok);
        assert_eq!(fs::read_dir(&layout.cas_staging_dir).unwrap().count(), 0);
        assert!(!report.to_json().unwrap().is_empty());
    }

    #[test]
    fn workspace_layout_init_with_explicit_store_keeps_backing_clean() {
        let dir = tempdir().expect("create tempdir");
        let backing = dir.path().join("backing");
        let store = dir.path().join("external_store");
        fs::create_dir_all(&backing).unwrap();

        let layout =
            WorkspaceLayout::init_with_store(&backing, Some(&store)).expect("init explicit store");
        assert!(!backing.join(".epoch").exists());
        assert!(layout.meta_db_path.is_file());
        assert!(layout.cas_blobs_dir.is_dir());
        assert!(layout.cas_staging_dir.is_dir());
        assert_eq!(
            layout.audit_log_path(),
            layout.epoch_dir.join("m1_vfs_audit.jsonl")
        );
    }

    #[test]
    fn resolve_and_validate_store_rejects_overlaps_and_symlinks_without_side_effects() {
        use std::os::unix::fs::symlink;

        let dir = tempdir().expect("create tempdir");
        let backing = dir.path().join("backing");
        let store_wrapping_mnt = dir.path().join("store_root");
        let mnt_inside_store = store_wrapping_mnt.join("mnt");
        fs::create_dir_all(&backing).unwrap();
        fs::create_dir_all(&mnt_inside_store).unwrap();

        // Pre-seed a staging file inside `store_wrapping_mnt/cas/staging/` before validation.
        let staging_dir = store_wrapping_mnt.join("cas/staging");
        fs::create_dir_all(&staging_dir).unwrap();
        let sentinel = staging_dir.join("preserve_me.part");
        fs::write(&sentinel, b"must-survive-rejected-mount").unwrap();

        let canon_backing = backing.canonicalize().unwrap();
        let canon_mnt = mnt_inside_store.canonicalize().unwrap();

        // 1. Store containing mountpoint -> rejected with zero side effects.
        let err = validate_store_against_workspace_and_mount(
            &canon_backing,
            Some(&canon_mnt),
            Some(&store_wrapping_mnt),
        )
        .expect_err("store containing mountpoint must fail");
        assert!(err.to_string().contains("must be disjoint"));
        assert_eq!(fs::read(&sentinel).unwrap(), b"must-survive-rejected-mount");
        assert!(!store_wrapping_mnt.join("meta.sqlite").exists());

        // 2. Non-existent nested leaf via symlink into mountpoint -> rejected without mkdir.
        let link_to_mnt = dir.path().join("sym_mnt");
        symlink(&mnt_inside_store, &link_to_mnt).unwrap();
        let missing_leaf_in_mnt = link_to_mnt.join("nested_a/nested_b");
        assert!(validate_store_against_workspace_and_mount(
            &canon_backing,
            Some(&canon_mnt),
            Some(&missing_leaf_in_mnt),
        )
        .is_err());
        assert!(!mnt_inside_store.join("nested_a").exists());

        // 3. Direct custom store inside backing (`<backing>/state`) -> rejected without creating dir/db.
        let in_backing_store = backing.join("state");
        assert!(WorkspaceLayout::init_with_store(&backing, Some(&in_backing_store)).is_err());
        assert!(!in_backing_store.exists());

        // 4. External symlink pointing to `<backing>/state/sub` -> rejected without creating dir/db.
        let sym_into_backing = dir.path().join("sym_into_backing");
        symlink(backing.join("state"), &sym_into_backing).unwrap();
        assert!(
            WorkspaceLayout::init_with_store(&backing, Some(&sym_into_backing.join("sub")))
                .is_err()
        );
        assert!(!backing.join("state").exists());

        // 5. Documented parent store layout (`--store <ws_root>` with `backing = <ws_root>/backing/main`)
        //    succeeds, whereas `backing = <ws_root>/cas` fails pre-flight without touching staging!
        let ws_root = dir.path().join("ws_doc_layout");
        let doc_backing = ws_root.join("backing/main");
        let doc_mnt = dir.path().join("doc_mnt");
        fs::create_dir_all(&doc_backing).unwrap();
        fs::create_dir_all(&doc_mnt).unwrap();

        let cas_staging = ws_root.join("cas/staging");
        fs::create_dir_all(&cas_staging).unwrap();
        let cas_sentinel = cas_staging.join("survive.part");
        fs::write(&cas_sentinel, b"keep-staging").unwrap();

        let canon_cas = ws_root.join("cas").canonicalize().unwrap();
        let canon_doc_mnt = doc_mnt.canonicalize().unwrap();
        assert!(validate_store_against_workspace_and_mount(
            &canon_cas,
            Some(&canon_doc_mnt),
            Some(&ws_root),
        )
        .is_err());
        assert_eq!(fs::read(&cas_sentinel).unwrap(), b"keep-staging");
        assert!(!ws_root.join("meta.sqlite").exists());

        let canon_doc_backing = doc_backing.canonicalize().unwrap();
        let eff = validate_store_against_workspace_and_mount(
            &canon_doc_backing,
            Some(&canon_doc_mnt),
            Some(&ws_root),
        )
        .expect("README/docs02 parent store layout with backing/main must pass");
        assert_eq!(eff, ws_root.canonicalize().unwrap());
    }
}
