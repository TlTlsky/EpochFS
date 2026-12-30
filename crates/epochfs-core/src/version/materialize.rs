//! Atomic materialization of a logical tree into a work directory.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cas::CasStore;
use crate::coalesce::{PathRoute, PathRouter};
use crate::model::{ContentHash, EpochError, FileKind, RelPath, Result};
use crate::staging::{PROMOTE_PREFIX, is_internal_promote_name, metadata_mode};
use crate::{failpoint, fsutil};

use super::{TreeEntry, matches_path_filter};

pub(super) static MATERIALIZE_TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

pub(crate) struct MaterializeOutcome {
    pub skipped_git: bool,
    pub skipped_bypass: bool,
}

pub(super) fn materialize_tree(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    paths_filter: &[RelPath],
    skip_paths: &HashSet<RelPath>,
) -> Result<MaterializeOutcome> {
    materialize_tree_inner::<fn(&Path, &Path) -> io::Result<()>>(
        work_dir,
        cas,
        router,
        target_entries,
        paths_filter,
        skip_paths,
        true,
        None,
    )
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

pub(super) fn materialize_tree_cow_hardlink_with<F>(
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
    )?;
    Ok(())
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
        ensure_target_dir(&abs, dir_entry.mode, &mut dirs_to_restore)?;
    }

    // Also ensure ancestor directories for all target Files/Symlinks (e.g. subset restore).
    for entry in target_map.values() {
        if entry.kind != FileKind::Dir {
            for anc in ancestor_rel_paths(&entry.rel_path) {
                let abs_anc = work_dir.join(anc.as_str());
                if let Some(dir_entry) = target_map.get(&anc) {
                    ensure_target_dir(&abs_anc, dir_entry.mode, &mut dirs_to_restore)?;
                } else {
                    ensure_writable_ancestor_dir(&abs_anc, &mut dirs_to_restore)?;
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
        let mut mutated = false;
        match entry.kind {
            FileKind::Dir => {}
            FileKind::File => {
                let abs = work_dir.join(entry.rel_path.as_str());
                let parent = abs.parent().unwrap_or(work_dir);
                ensure_dir_writable_temporarily(parent, &mut dirs_to_restore)?;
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
                        fsutil::set_path_mode(&abs, entry.mode)?;
                        mutated = true;
                    }
                } else {
                    promote_cas_file_copy(cas, &hash, parent, &abs, entry.mode)?;
                    mutated = true;
                }
            }
            FileKind::Symlink => {
                let abs = work_dir.join(entry.rel_path.as_str());
                let parent = abs.parent().unwrap_or(work_dir);
                ensure_dir_writable_temporarily(parent, &mut dirs_to_restore)?;
                let hash = entry.content_hash.ok_or_else(|| {
                    EpochError::Storage(format!("missing content_hash for '{}'", entry.rel_path))
                })?;
                let target_bytes = cas.get(&hash)?;
                if !symlink_matches_target(&abs, &target_bytes)? {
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
        {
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
            )?;
            let expected_dir = target_map
                .get(&rel_path)
                .is_some_and(|e| e.kind == FileKind::Dir);
            if in_filter && !expected_dir && !child_kept {
                ensure_dir_writable_temporarily(dir, dirs_to_restore)?;
                ensure_dir_writable_temporarily(&abs_path, dirs_to_restore)?;
                match fs::remove_dir(&abs_path) {
                    Ok(()) => {
                        dirs_to_restore.remove(&abs_path);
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
                ensure_dir_writable_temporarily(dir, dirs_to_restore)?;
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

pub(super) fn ancestor_rel_paths(path: &RelPath) -> Vec<RelPath> {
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
) -> Result<()> {
    if let Some(parent) = abs.parent() {
        ensure_dir_writable_temporarily(parent, dirs_to_restore)?;
    }
    match fs::symlink_metadata(abs) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                fs::remove_file(abs)?;
                fs::create_dir(abs)?;
                fsutil::set_path_mode(abs, target_mode | 0o700)?;
            } else {
                let cur = metadata_mode(&meta);
                if (cur & 0o700) != 0o700 {
                    fsutil::set_path_mode(abs, cur | 0o700)?;
                }
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            fs::create_dir(abs)?;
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
) -> Result<()> {
    match fs::symlink_metadata(abs) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(EpochError::Storage(format!(
                    "expected directory at '{}'",
                    abs.display()
                )));
            }
            ensure_dir_writable_temporarily(abs, dirs_to_restore)?;
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            if let Some(parent) = abs.parent() {
                ensure_dir_writable_temporarily(parent, dirs_to_restore)?;
            }
            fs::create_dir(abs)?;
            fsutil::set_path_mode(abs, 0o755)?;
        }
        Err(e) => return Err(EpochError::Io(e)),
    }
    Ok(())
}

fn ensure_dir_writable_temporarily(
    dir: &Path,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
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
    let (actual_hash, _) = fsutil::hash_path_blake3(abs)?;
    Ok(actual_hash == *expected_hash)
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
                    let _ = fs::remove_file(&tmp_path);
                    return false;
                }
                match fs::rename(&tmp_path, dst_abs) {
                    Ok(()) => true,
                    Err(_) => {
                        let _ = fs::remove_file(&tmp_path);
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
            let _ = fs::remove_file(dst_abs);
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
        fs::rename(&tmp_path, dst)?;
        fsutil::fsync_dir(parent)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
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
