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

use super::availability::{ContentAvailability, verified_content_availability};
use super::mutation::MutationLog;
use super::witness::{FileStamp, LinkPlan, WitnessStore, parallel_map, verify_source_file};
use super::{TreeEntry, matches_path_filter};

pub(crate) mod deltas;

pub(super) static MATERIALIZE_TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

pub(crate) struct MaterializeOutcome {
    pub skipped_git: bool,
    pub skipped_bypass: bool,
    /// Filled in for a fork only.
    pub(super) cow: CowStats,
}

/// Work done by a fork's materialization.
#[derive(Debug, Default)]
pub(super) struct CowStats {
    pub(super) linked: usize,
    pub(super) copied: usize,
    /// Stamps, taken after linking, of source files whose content is known.
    pub(super) witnessed: Vec<(FileStamp, ContentHash)>,
}

/// Where the content of a target file or symlink comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ContentSource {
    /// The work directory already holds this content at the target path.
    InPlace,
    Cas,
    /// Not in CAS, but the work directory holds a file with this content, maybe at another path.
    Disk(PathBuf),
}

/// Tracked files known to `meta.db`, indexed by content, as a source for bytes that CAS lacks.
pub(super) struct LocalFiles<'a> {
    root: &'a Path,
    by_hash: HashMap<ContentHash, Vec<&'a TreeEntry>>,
}

impl<'a> LocalFiles<'a> {
    pub(super) fn new(root: &'a Path, entries: &'a [TreeEntry]) -> Self {
        let mut by_hash: HashMap<ContentHash, Vec<&TreeEntry>> = HashMap::new();
        for entry in entries.iter().filter(|e| e.kind == FileKind::File) {
            if let Some(hash) = entry.content_hash {
                by_hash.entry(hash).or_default().push(entry);
            }
        }
        Self { root, by_hash }
    }

    /// Paths that should hold the content of `entry`. Only type and size are checked, so users of
    /// the bytes must verify the hash.
    pub(super) fn candidates(&self, entry: &TreeEntry) -> Vec<PathBuf> {
        entry
            .content_hash
            .and_then(|h| self.by_hash.get(&h))
            .into_iter()
            .flatten()
            .map(|e| self.root.join(e.rel_path.as_str()))
            .filter(|abs| {
                fs::symlink_metadata(abs).is_ok_and(|m| m.is_file() && m.len() == entry.size)
            })
            .collect()
    }
}

/// Decides for every tracked target file and symlink where its content comes from, without
/// changing anything. Paths whose content cannot be obtained are returned separately.
pub(super) fn plan_content_sources(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    tombstones: &HashSet<ContentHash>,
    target_entries: &[TreeEntry],
    current_entries: &[TreeEntry],
) -> (
    HashMap<RelPath, ContentSource>,
    Vec<(RelPath, ContentAvailability)>,
) {
    let local = LocalFiles::new(work_dir, current_entries);
    let mut verified: HashMap<ContentHash, ContentAvailability> = HashMap::new();
    let mut sources = HashMap::new();
    let mut unavailable = Vec::new();
    for entry in target_entries {
        if entry.kind == FileKind::Dir
            || !matches!(router.route(&entry.rel_path), PathRoute::Tracked)
        {
            continue;
        }
        let Some(hash) = entry.content_hash else {
            unavailable.push((entry.rel_path.clone(), ContentAvailability::NoHash));
            continue;
        };
        // An unreadable file cannot be proven equal, so it is replaced like a different one.
        let abs = work_dir.join(entry.rel_path.as_str());
        let in_place = match entry.kind {
            FileKind::Symlink => symlink_target_hash(&abs) == Some(hash),
            _ => file_matches_target(&abs, entry, &hash).unwrap_or(false),
        };
        let source = if in_place {
            ContentSource::InPlace
        } else {
            let state = *verified
                .entry(hash)
                .or_insert_with(|| verified_content_availability(cas, tombstones, entry));
            if state.is_retrievable() {
                ContentSource::Cas
            } else {
                let on_disk = (entry.kind == FileKind::File)
                    .then(|| local.candidates(entry))
                    .into_iter()
                    .flatten()
                    .find(|p| fsutil::hash_path_blake3(p).is_ok_and(|(h, _)| h == hash));
                match on_disk {
                    Some(path) => ContentSource::Disk(path),
                    None => {
                        unavailable.push((entry.rel_path.clone(), state));
                        continue;
                    }
                }
            }
        };
        sources.insert(entry.rel_path.clone(), source);
    }
    (sources, unavailable)
}

/// Applies a restore planned by [`plan_content_sources`]. On error the caller rolls `log` back.
#[allow(clippy::too_many_arguments)]
pub(super) fn materialize_tree(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    paths_filter: &[RelPath],
    skip_paths: &HashSet<RelPath>,
    sources: &HashMap<RelPath, ContentSource>,
    log: &mut MutationLog,
) -> Result<MaterializeOutcome> {
    materialize_tree_inner::<fn(&Path, &Path) -> io::Result<()>>(
        work_dir,
        cas,
        router,
        target_entries,
        paths_filter,
        skip_paths,
        Some(sources),
        None,
        log,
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
        None,
        None,
        &mut MutationLog::irreversible(),
    )
}

struct CowHardlinkSource<'a, F> {
    source_dir: &'a Path,
    plan: &'a LinkPlan,
    /// Fallback for content that is neither linkable nor in CAS (files above the size limit).
    local: LocalFiles<'a>,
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

/// Like [`materialize_tree_cow_hardlink`], sharing the files that `plan` found unchanged.
pub(super) fn materialize_fork(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    source_dir: &Path,
    source_entries: &[TreeEntry],
    plan: &LinkPlan,
) -> Result<CowStats> {
    materialize_planned_fork(
        work_dir,
        cas,
        router,
        target_entries,
        source_dir,
        source_entries,
        plan,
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
    F: Fn(&Path, &Path) -> io::Result<()> + Sync,
{
    let plan = LinkPlan::prepare(
        WitnessStore::default(),
        cas,
        source_lower_dir,
        source_head_entries,
        target_entries,
    );
    materialize_planned_fork(
        work_dir,
        cas,
        router,
        target_entries,
        source_lower_dir,
        source_head_entries,
        &plan,
        hard_link_fn,
    )
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
fn materialize_planned_fork<F>(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    source_dir: &Path,
    source_entries: &[TreeEntry],
    plan: &LinkPlan,
    hard_link_fn: F,
) -> Result<CowStats>
where
    F: Fn(&Path, &Path) -> io::Result<()> + Sync,
{
    let cow = CowHardlinkSource {
        source_dir,
        plan,
        local: LocalFiles::new(source_dir, source_entries),
        hard_link_fn,
    };
    materialize_tree_inner(
        work_dir,
        cas,
        router,
        target_entries,
        &[],
        &HashSet::new(),
        None,
        Some(&cow),
        &mut MutationLog::irreversible(),
    )
    .map(|outcome| outcome.cow)
}

#[allow(clippy::too_many_arguments)]
fn materialize_tree_inner<F>(
    work_dir: &Path,
    cas: &CasStore,
    router: &PathRouter,
    target_entries: &[TreeEntry],
    paths_filter: &[RelPath],
    skip_paths: &HashSet<RelPath>,
    planned: Option<&HashMap<RelPath, ContentSource>>,
    cow_source: Option<&CowHardlinkSource<'_, F>>,
    log: &mut MutationLog,
) -> Result<MaterializeOutcome>
where
    F: Fn(&Path, &Path) -> io::Result<()> + Sync,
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
        cow: CowStats::default(),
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
        work_dir,
        log,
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
        ensure_target_dir(&abs, dir_entry.mode, &mut dirs_to_restore, log)?;
    }

    // Also ensure ancestor directories for all target Files/Symlinks (e.g. subset restore).
    let mut ensured: HashSet<RelPath> = HashSet::new();
    for entry in target_map.values() {
        if entry.kind != FileKind::Dir {
            for anc in ancestor_rel_paths(&entry.rel_path) {
                if !ensured.insert(anc.clone()) {
                    continue;
                }
                let abs_anc = work_dir.join(anc.as_str());
                if let Some(dir_entry) = target_map.get(&anc) {
                    ensure_target_dir(&abs_anc, dir_entry.mode, &mut dirs_to_restore, log)?;
                } else {
                    ensure_writable_ancestor_dir(&abs_anc, &mut dirs_to_restore, log)?;
                }
            }
        }
    }

    // Only a planned restore can hit the failpoint; recovery and fork share this code.
    let armed_restore_fp = planned.is_some() && failpoint::armed(failpoint::RESTORE_MID_APPLY);
    let planned_file_ops = planned.filter(|_| armed_restore_fp).map_or(0, |sources| {
        target_map
            .values()
            .filter(|e| match sources.get(&e.rel_path) {
                None => false,
                Some(ContentSource::InPlace) => {
                    e.kind == FileKind::File
                        && !path_mode_is(&work_dir.join(e.rel_path.as_str()), e.mode)
                }
                Some(_) => true,
            })
            .count()
    });
    if armed_restore_fp && planned_file_ops == 0 && removed_count > 0 {
        failpoint::hit(failpoint::RESTORE_MID_APPLY);
    }
    let trigger_after = (planned_file_ops / 2).max(1);
    let mut applied_file_ops = 0usize;

    // Every directory exists and is writable by now, so files can be linked in any order. This is
    // most of the time a large fork takes, and links into different directories run in parallel.
    let shared: HashMap<RelPath, Option<FileStamp>> = cow_source.map_or_else(HashMap::new, |cow| {
        let files: Vec<&TreeEntry> = target_map
            .values()
            .copied()
            .filter(|e| cow.plan.files.contains_key(&e.rel_path))
            .collect();
        let linked = parallel_map(&files, |e| {
            try_cow_hardlink_entry(cow, cas, e, &work_dir.join(e.rel_path.as_str()))
        });
        files
            .iter()
            .zip(linked)
            .filter_map(|(e, linked)| Some((e.rel_path.clone(), linked?)))
            .collect()
    });
    let mut hardlinked_parent_dirs: BTreeSet<PathBuf> = BTreeSet::new();
    // Directory modes are lowered only in step 4, so each parent needs to be made writable once.
    let mut writable_parents: HashSet<PathBuf> = HashSet::new();

    // 3. Materialize Files and Symlinks atomically via hardlink CoW or temp file/symlink + fsync + rename.
    for entry in target_map.values() {
        let mut mutated = false;
        match entry.kind {
            FileKind::Dir => {}
            FileKind::File => {
                let abs = work_dir.join(entry.rel_path.as_str());
                let parent = abs.parent().unwrap_or(work_dir);
                if !writable_parents.contains(parent) {
                    ensure_dir_writable_temporarily(parent, &mut dirs_to_restore, log)?;
                    writable_parents.insert(parent.to_path_buf());
                }
                let hash = entry.content_hash.ok_or_else(|| {
                    EpochError::Storage(format!("missing content_hash for '{}'", entry.rel_path))
                })?;

                let hardlinked = match shared.get(&entry.rel_path) {
                    Some(lasting) => {
                        outcome.cow.linked += 1;
                        outcome
                            .cow
                            .witnessed
                            .extend(lasting.map(|stamp| (stamp, hash)));
                        true
                    }
                    None => false,
                };

                if hardlinked {
                    if !hardlinked_parent_dirs.contains(parent) {
                        hardlinked_parent_dirs.insert(parent.to_path_buf());
                    }
                    mutated = true;
                } else {
                    let source = match planned.and_then(|p| p.get(&entry.rel_path)) {
                        Some(source) => source.clone(),
                        None if file_matches_target(&abs, entry, &hash)? => ContentSource::InPlace,
                        None => ContentSource::Cas,
                    };
                    mutated = match source {
                        ContentSource::InPlace => {
                            converge_file_mode(&abs, parent, entry.mode, &hash, log)?
                        }
                        ContentSource::Cas => {
                            if cas.is_complete(&hash) || cow_source.is_none() {
                                let src = cas.open_reader(&hash)?;
                                // A planned restore and a fork can still be refused here.
                                // Recovery cannot, or one damaged object would block mounting.
                                let refuse_damage = planned.is_some() || cow_source.is_some();
                                let tmp = if refuse_damage {
                                    stage_object(src, parent, entry, &hash)?
                                } else {
                                    stage_file(src, parent, entry.mode)?
                                };
                                promote(tmp, &abs, parent, log)?;
                            } else {
                                let candidates = cow_source
                                    .map(|c| c.local.candidates(entry))
                                    .unwrap_or_default();
                                copy_first_verified(&candidates, &hash, entry, &abs, parent, log)?;
                            }
                            outcome.cow.copied += 1;
                            true
                        }
                        ContentSource::Disk(path) => {
                            let from = log.original_location(&path).to_path_buf();
                            copy_first_verified(&[from], &hash, entry, &abs, parent, log)?;
                            true
                        }
                    };
                }
            }
            FileKind::Symlink => {
                let abs = work_dir.join(entry.rel_path.as_str());
                let parent = abs.parent().unwrap_or(work_dir);
                if !writable_parents.contains(parent) {
                    ensure_dir_writable_temporarily(parent, &mut dirs_to_restore, log)?;
                    writable_parents.insert(parent.to_path_buf());
                }
                let hash = entry.content_hash.ok_or_else(|| {
                    EpochError::Storage(format!("missing content_hash for '{}'", entry.rel_path))
                })?;
                if symlink_target_hash(&abs) != Some(hash) {
                    promote_symlink(parent, &abs, &cas.get(&hash)?, log)?;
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
            log.set_mode(&dir_path, mode)?;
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
    backup_dir: &Path,
    log: &mut MutationLog,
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
            let expected_dir = target_map
                .get(&rel_path)
                .is_some_and(|e| e.kind == FileKind::Dir);
            // Originals must not be kept inside a directory that is itself about to be removed.
            let child_backup_dir = if expected_dir || !in_filter {
                abs_path.as_path()
            } else {
                backup_dir
            };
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
                child_backup_dir,
                log,
            )?;
            if in_filter && !expected_dir && !child_kept {
                ensure_dir_writable_temporarily(dir, dirs_to_restore, log)?;
                ensure_dir_writable_temporarily(&abs_path, dirs_to_restore, log)?;
                if log.remove_empty_dir(&abs_path)? {
                    dirs_to_restore.remove(&abs_path);
                } else {
                    kept_any_child = true;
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
                ensure_dir_writable_temporarily(dir, dirs_to_restore, log)?;
                if log.needs_backup_dir() {
                    ensure_dir_writable_temporarily(backup_dir, dirs_to_restore, log)?;
                }
                log.remove_file(&abs_path, backup_dir)?;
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
    log: &mut MutationLog,
) -> Result<()> {
    if let Some(parent) = abs.parent() {
        ensure_dir_writable_temporarily(parent, dirs_to_restore, log)?;
    }
    match fs::symlink_metadata(abs) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                log.remove_file(abs, abs.parent().unwrap_or(abs))?;
                log.create_dir(abs)?;
                log.set_mode(abs, target_mode | 0o700)?;
            } else {
                let cur = metadata_mode(&meta);
                if (cur & 0o700) != 0o700 {
                    log.set_mode(abs, cur | 0o700)?;
                }
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            log.create_dir(abs)?;
            log.set_mode(abs, target_mode | 0o700)?;
        }
        Err(e) => return Err(EpochError::Io(e)),
    }
    dirs_to_restore.insert(abs.to_path_buf(), target_mode & 0o7777);
    Ok(())
}

fn ensure_writable_ancestor_dir(
    abs: &Path,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
    log: &mut MutationLog,
) -> Result<()> {
    match fs::symlink_metadata(abs) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(EpochError::Storage(format!(
                    "expected directory at '{}'",
                    abs.display()
                )));
            }
            ensure_dir_writable_temporarily(abs, dirs_to_restore, log)?;
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            if let Some(parent) = abs.parent() {
                ensure_dir_writable_temporarily(parent, dirs_to_restore, log)?;
            }
            log.create_dir(abs)?;
            log.set_mode(abs, 0o755)?;
        }
        Err(e) => return Err(EpochError::Io(e)),
    }
    Ok(())
}

fn ensure_dir_writable_temporarily(
    dir: &Path,
    dirs_to_restore: &mut BTreeMap<PathBuf, u32>,
    log: &mut MutationLog,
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
        log.set_mode(dir, cur | 0o700)?;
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

fn symlink_target_hash(abs: &Path) -> Option<ContentHash> {
    let target = fs::read_link(abs).ok()?;
    Some(ContentHash::of(target.as_os_str().as_encoded_bytes()))
}

fn path_mode_is(abs: &Path, mode: u32) -> bool {
    fs::symlink_metadata(abs).is_ok_and(|m| metadata_mode(&m) == (mode & 0o7777))
}

/// Gives the file at `abs`, whose content already matches `hash`, the wanted mode.
///
/// The mode belongs to the inode, which a forked branch may share through a hardlink. A shared
/// file is therefore replaced by a private copy instead of being changed in place.
fn converge_file_mode(
    abs: &Path,
    parent: &Path,
    mode: u32,
    hash: &ContentHash,
    log: &mut MutationLog,
) -> Result<bool> {
    let meta = fs::symlink_metadata(abs)?;
    if metadata_mode(&meta) == (mode & 0o7777) {
        return Ok(false);
    }
    // Windows cannot report the link count here. A verified private copy also
    // protects hardlinks created outside EpochFS when changing the read-only bit.
    if cfg!(not(unix)) || fsutil::metadata_nlink(&meta) > 1 {
        let tmp = stage_verified_copy(abs, parent, 0o600, hash)?.ok_or_else(|| {
            EpochError::Storage(format!("'{}' changed during restore", abs.display()))
        })?;
        // Preserve the old mtime before applying readonly, then flush through the
        // original write access. A Windows read handle cannot flush the new mode.
        let mut opts = OpenOptions::new();
        opts.write(true);
        fsutil::open_nofollow(&mut opts);
        let copy = opts.open(&tmp.0)?;
        if let Ok(mtime) = meta.modified() {
            let _ = copy.set_modified(mtime);
        }
        fsutil::set_file_mode(&copy, mode & 0o7777)?;
        #[cfg(not(unix))]
        copy.sync_all()?;
        drop(copy);
        promote(tmp, abs, parent, log)?;
    } else {
        log.set_mode(abs, mode)?;
    }
    Ok(true)
}

/// Shares the source file of `entry` with `dst_abs`. Returns `None`, leaving nothing behind, if
/// the content is not known to be right or linking fails; the caller then copies from CAS.
/// The inner value is the stamp after linking, if it may be remembered.
fn try_cow_hardlink_entry<F>(
    cow: &CowHardlinkSource<'_, F>,
    cas: &CasStore,
    entry: &TreeEntry,
    dst_abs: &Path,
) -> Option<Option<FileStamp>>
where
    F: Fn(&Path, &Path) -> io::Result<()> + Sync,
{
    let mut verified = cow.plan.files.get(&entry.rel_path).copied()?;
    let src = cow.source_dir.join(entry.rel_path.as_str());
    // The stamp must hold right before linking. A concurrent fork moves `ctime` too, so check the
    // content again a few times instead of giving up on sharing.
    let mut attempts = 0;
    while !fs::symlink_metadata(&src).is_ok_and(|m| FileStamp::of(&m) == verified.stamp) {
        attempts += 1;
        let again = verify_source_file(&cow.plan.store, cas, entry, &src);
        verified = again.filter(|_| attempts <= 3)?;
    }

    match (cow.hard_link_fn)(&src, dst_abs) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {
            let dst_parent = dst_abs.parent()?;
            let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let tmp = StagedFile(
                dst_parent.join(format!("{PROMOTE_PREFIX}{}.{seq_id}", std::process::id())),
            );
            if (cow.hard_link_fn)(&src, &tmp.0).is_err() || fs::rename(&tmp.0, dst_abs).is_err() {
                return None;
            }
        }
        Err(_) => return None,
    }
    let linked = fs::symlink_metadata(dst_abs)
        .map(|m| FileStamp::of(&m))
        .ok()
        .filter(|s| s.same_but_ctime(&verified.stamp));
    let Some(stamp) = linked else {
        let _ = fs::remove_file(dst_abs);
        return None;
    };
    Some(verified.lasting.then_some(stamp))
}

/// A finished temporary file next to its destination, removed on drop unless promoted.
struct StagedFile(PathBuf);

impl Drop for StagedFile {
    fn drop(&mut self) {
        let _ = crate::staging::remove_file_clearing_readonly(&self.0);
    }
}

/// Reads through to `src` and hashes what was read.
struct HashingReader<R> {
    src: R,
    hasher: blake3::Hasher,
}

impl<R: io::Read> io::Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.src.read(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
}

/// Like [`stage_file`] for a CAS object, refusing one whose bytes do not match its hash.
fn stage_object(
    src: impl io::Read,
    parent: &Path,
    entry: &TreeEntry,
    hash: &ContentHash,
) -> Result<StagedFile> {
    let mut src = HashingReader {
        src,
        hasher: blake3::Hasher::new(),
    };
    let staged = stage_file(&mut src, parent, entry.mode)?;
    if src.hasher.finalize().as_bytes() != hash.as_bytes() {
        return Err(EpochError::NotFound(format!(
            "content of '{}' is not available: CAS object {hash} is damaged",
            entry.rel_path
        )));
    }
    Ok(staged)
}

/// Copies `src` into a durable temporary file in `parent` with the final `mode`.
fn stage_file(mut src: impl io::Read, parent: &Path, mode: u32) -> Result<StagedFile> {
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
    let staged = StagedFile(tmp_path);
    io::copy(&mut src, &mut tmp_file)?;
    fsutil::set_file_mode(&tmp_file, mode & 0o7777)?;
    tmp_file.sync_all()?;
    Ok(staged)
}

/// Copies a work-directory file, which others may be changing, and returns `None` unless the copy
/// has the expected content.
fn stage_verified_copy(
    src: &Path,
    parent: &Path,
    mode: u32,
    hash: &ContentHash,
) -> Result<Option<StagedFile>> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    // Hash while the owner can still read the copy, then set the final mode.
    let staged = stage_file(opts.open(src)?, parent, 0o600)?;
    if fsutil::hash_path_blake3(&staged.0)?.0 != *hash {
        return Ok(None);
    }
    fsutil::set_path_mode(&staged.0, mode & 0o7777)?;
    Ok(Some(staged))
}

fn copy_first_verified(
    candidates: &[PathBuf],
    hash: &ContentHash,
    entry: &TreeEntry,
    dst: &Path,
    parent: &Path,
    log: &mut MutationLog,
) -> Result<()> {
    for src in candidates {
        if let Some(tmp) = stage_verified_copy(src, parent, entry.mode, hash)? {
            return promote(tmp, dst, parent, log);
        }
    }
    Err(EpochError::NotFound(format!(
        "content of '{}' ({hash}) is no longer on disk",
        entry.rel_path
    )))
}

fn promote(tmp: StagedFile, dst: &Path, parent: &Path, log: &mut MutationLog) -> Result<()> {
    log.replace_file(&tmp.0, dst)?;
    fsutil::fsync_dir(parent)
}

fn promote_symlink(
    parent: &Path,
    dst: &Path,
    target_bytes: &[u8],
    log: &mut MutationLog,
) -> Result<()> {
    let seq_id = MATERIALIZE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!("{PROMOTE_PREFIX}{}.{seq_id}", std::process::id()));

    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let target_os = std::ffi::OsStr::from_bytes(target_bytes);
        std::os::unix::fs::symlink(target_os, &tmp_path)?;
        promote(StagedFile(tmp_path), dst, parent, log)
    }
    #[cfg(not(unix))]
    {
        let _ = (parent, dst, target_bytes, &tmp_path, log);
        Err(EpochError::Platform(
            "symlink materialization requires Unix".into(),
        ))
    }
}
