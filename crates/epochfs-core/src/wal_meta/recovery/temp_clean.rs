//! Cleanup of temporary files left behind by interrupted operations.

use std::fs;
#[cfg(unix)]
use std::io;
use std::io::ErrorKind;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::fsutil;
use crate::model::{BranchId, EpochError, Result};
use crate::staging::is_internal_promote_name;

use super::fsck::FsckMode;
use super::os_str_bytes;
use super::quarantine::LostFoundRecorder;

const FORK_TMP_PREFIX: &str = ".fork-tmp-";
const WORKSPACE_TMP_PREFIX: &str = ".workspace.json.tmp.";
const SESSION_TMP_MARKER: &str = ".json.tmp.";

/// Temporary-file cleanup and quarantine counters included in [`FsckReport`](super::FsckReport).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TempCleanReport {
    pub cas_tmp_removed: usize,
    pub staging_quarantined: usize,
    pub promote_quarantined: usize,
    pub state_tmp_removed: usize,
    pub skipped_live: usize,
    pub residue_remaining: usize,
}

pub(super) fn clean_temp_files(
    state_dir: &Path,
    work_dir: &Path,
    branch_id: &BranchId,
    mode: FsckMode,
    quarantine_reason: &str,
    lost_found: &mut LostFoundRecorder,
    warnings: &mut Vec<String>,
) -> Result<TempCleanReport> {
    let repair = mode == FsckMode::OfflineRepair;
    let is_online = mode == FsckMode::OnlineVerify;
    let mut report = TempCleanReport::default();
    let self_pid = std::process::id();

    // 1. cas/tmp/*.part
    let cas_tmp_dir = state_dir.join("cas").join("tmp");
    if fsutil::is_real_dir(&cas_tmp_dir)? {
        for entry in fs::read_dir(&cas_tmp_dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.ends_with(".part") {
                continue;
            }
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(name_str, '-')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.cas_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    // 2. Branch staging *.stage files -> quarantine into lost+found/staging/
    let branch_staging_dir = state_dir.join("staging").join(branch_id.as_str());
    clean_staging_dir_entries(
        &branch_staging_dir,
        repair,
        quarantine_reason,
        lost_found,
        &mut report,
    )?;
    if branch_id.as_str() == "main" {
        let legacy_staging_dir = state_dir.join("staging");
        clean_staging_dir_entries(
            &legacy_staging_dir,
            repair,
            quarantine_reason,
            lost_found,
            &mut report,
        )?;
    }

    // 3. Work dir `.epochfs-promote.*` temps -> quarantine into lost+found/promote/
    if fsutil::is_real_dir(work_dir)? {
        scan_promote_temps_recursive(
            work_dir,
            "",
            repair,
            quarantine_reason,
            lost_found,
            &mut report,
        )?;
    }

    // 4. Pure state-dir temps: staging/deferred/<branch>/*.pending, forks/.fork-tmp-*,
    // .workspace.json.tmp.*, sessions/.*.json.tmp.*
    let deferred_branch_dir = state_dir
        .join("staging")
        .join("deferred")
        .join(branch_id.as_str());
    if fsutil::is_real_dir(&deferred_branch_dir)? {
        for entry in fs::read_dir(&deferred_branch_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.ends_with(".pending") {
                continue;
            }
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if is_online {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    let forks_dir = state_dir.join("forks");
    if fsutil::is_real_dir(&forks_dir)? {
        for entry in fs::read_dir(&forks_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(rest) = name_str.strip_prefix(FORK_TMP_PREFIX) else {
                continue;
            };
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(rest, '-')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                if meta.is_dir() {
                    remove_dir_tree_best_effort(&path)?;
                } else {
                    fsutil::remove_if_exists(&path)?;
                }
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    if fsutil::is_real_dir(state_dir)? {
        for entry in fs::read_dir(state_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(rest) = name_str.strip_prefix(WORKSPACE_TMP_PREFIX) else {
                continue;
            };
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(rest, '.')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    let sessions_dir = state_dir.join("sessions");
    if fsutil::is_real_dir(&sessions_dir)? {
        for entry in fs::read_dir(&sessions_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some((_, rest)) = name_str.split_once(SESSION_TMP_MARKER) else {
                continue;
            };
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if let Some(pid) = parse_leading_pid(rest, '.')
                && pid != self_pid
                && is_pid_live(pid)
            {
                report.skipped_live += 1;
                continue;
            }
            if repair {
                fsutil::remove_if_exists(&path)?;
                report.state_tmp_removed += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }

    if !repair && report.residue_remaining > 0 {
        warnings.push(format!(
            "detected {} temporary residue item(s) (read-only mode; not cleaned)",
            report.residue_remaining
        ));
    }

    Ok(report)
}

fn clean_staging_dir_entries(
    staging_dir: &Path,
    repair: bool,
    quarantine_reason: &str,
    lost_found: &mut LostFoundRecorder,
    report: &mut TempCleanReport,
) -> Result<()> {
    if !fsutil::is_real_dir(staging_dir)? {
        return Ok(());
    }
    let mut entries: Vec<_> =
        fs::read_dir(staging_dir)?.collect::<std::result::Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.ends_with(".stage") {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        if repair {
            lost_found.quarantine_move_file(
                &path,
                "staging",
                name_str,
                "staging_residue",
                &format!("staging/{name_str}"),
                quarantine_reason,
            )?;
            report.staging_quarantined += 1;
        } else {
            report.residue_remaining += 1;
        }
    }
    Ok(())
}

fn scan_promote_temps_recursive(
    dir: &Path,
    rel_prefix: &str,
    repair: bool,
    quarantine_reason: &str,
    lost_found: &mut LostFoundRecorder,
    report: &mut TempCleanReport,
) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<std::result::Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let os_name = entry.file_name();
        let Some(name) = os_name.to_str() else {
            continue;
        };
        if name == ".git" {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        let ft = meta.file_type();
        let rel_str = if rel_prefix.is_empty() {
            name.to_string()
        } else {
            format!("{rel_prefix}/{name}")
        };

        if ft.is_dir() {
            scan_promote_temps_recursive(
                &path,
                &rel_str,
                repair,
                quarantine_reason,
                lost_found,
                report,
            )?;
            continue;
        }

        if is_internal_promote_name(name) {
            if repair {
                // The directory may have its final read-only mode already.
                let _guard = fsutil::TempWritableDirGuard::acquire(dir)?;
                if ft.is_symlink() {
                    let target = fs::read_link(&path)?;
                    let bytes = os_str_bytes(target.as_os_str());
                    lost_found.quarantine_bytes_to(
                        "promote",
                        &rel_str,
                        bytes,
                        "promote_residue",
                        &rel_str,
                        quarantine_reason,
                    )?;
                    // `remove_if_exists` refuses symlinks, which would make every mount fail here.
                    fs::remove_file(&path)?;
                } else if ft.is_file() {
                    lost_found.quarantine_move_file(
                        &path,
                        "promote",
                        &rel_str,
                        "promote_residue",
                        &rel_str,
                        quarantine_reason,
                    )?;
                }
                report.promote_quarantined += 1;
            } else {
                report.residue_remaining += 1;
            }
        }
    }
    Ok(())
}

fn dir_has_matching_file<F: Fn(&str) -> bool>(dir: &Path, match_name: F) -> Result<bool> {
    if !fsutil::is_real_dir(dir)? {
        return Ok(false);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !match_name(name_str) {
            continue;
        }
        let meta = fs::symlink_metadata(entry.path())?;
        if !meta.file_type().is_symlink() && meta.is_file() {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn has_state_temp_residue(state_dir: &Path, branch_id: &BranchId) -> Result<bool> {
    if dir_has_matching_file(&state_dir.join("cas").join("tmp"), |n| n.ends_with(".part"))? {
        return Ok(true);
    }
    if dir_has_matching_file(&state_dir.join("staging").join(branch_id.as_str()), |n| {
        n.ends_with(".stage")
    })? {
        return Ok(true);
    }
    if branch_id.as_str() == "main"
        && dir_has_matching_file(&state_dir.join("staging"), |n| n.ends_with(".stage"))?
    {
        return Ok(true);
    }
    if dir_has_matching_file(
        &state_dir
            .join("staging")
            .join("deferred")
            .join(branch_id.as_str()),
        |n| n.ends_with(".pending"),
    )? {
        return Ok(true);
    }
    let forks_dir = state_dir.join("forks");
    if fsutil::is_real_dir(&forks_dir)? {
        for entry in fs::read_dir(&forks_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|n| n.starts_with(FORK_TMP_PREFIX))
            {
                let meta = fs::symlink_metadata(entry.path())?;
                if !meta.file_type().is_symlink() {
                    return Ok(true);
                }
            }
        }
    }
    if dir_has_matching_file(state_dir, |n| n.starts_with(WORKSPACE_TMP_PREFIX))? {
        return Ok(true);
    }
    if dir_has_matching_file(&state_dir.join("sessions"), |n| {
        n.contains(SESSION_TMP_MARKER)
    })? {
        return Ok(true);
    }
    Ok(false)
}

fn remove_dir_tree_best_effort(dir: &Path) -> Result<()> {
    let _ = fsutil::make_dir_writable_recursive(dir);
    match fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(EpochError::Io(e)),
    }
}

fn parse_leading_pid(s: &str, sep: char) -> Option<u32> {
    let head = s.split(sep).next()?;
    let pid = head.parse::<u32>().ok()?;
    (pid > 0).then_some(pid)
}

fn is_pid_live(pid: u32) -> bool {
    #[cfg(unix)]
    {
        let Ok(raw_pid) = i32::try_from(pid) else {
            return false;
        };
        if raw_pid <= 0 {
            return false;
        }
        let rc = unsafe { libc::kill(raw_pid as libc::pid_t, 0) };
        if rc == 0 {
            return true;
        }
        matches!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM))
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}
