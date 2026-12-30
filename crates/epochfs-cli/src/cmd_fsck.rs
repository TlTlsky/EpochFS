use anyhow::{Context, Result, bail};
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{BranchId, EpochError};
use epochfs_core::runtime::{DaemonRequest, DaemonResponse};
use epochfs_core::wal_meta::{
    FsckMode, FsckReport, Journal, MetaDb, RecoveryOptions, WalRebuildReport,
    check_offline_read_only_with_options, read_fsck_watermark, rebuild_damaged_meta_db,
    rebuild_damaged_wal, recover_branch, verify_online,
};

use crate::cmd_workspace::{
    BranchDaemonCall, WorkspaceLocator, resolve_workspace, try_flush_all_reachable_daemons,
    try_send_branch_daemon_request,
};
use crate::output::print_fsck_report;

pub fn run_fsck(
    locator: WorkspaceLocator,
    branch: Option<String>,
    json_out: bool,
    check_only: bool,
    verify_content: bool,
    incremental: bool,
) -> Result<bool> {
    let ws = resolve_workspace(&locator)?;
    let target_branch = ws.target_branch(branch)?;
    let branch_id = BranchId::new(&target_branch);
    let work_dir = ws.work_dir(&target_branch)?;

    let (mut report, online_mounted) = execute_fsck_with_options(
        &ws.state_dir,
        &work_dir,
        &branch_id,
        check_only,
        verify_content,
        incremental,
    )?;

    if report.ws_id.is_none() {
        report.ws_id = Some(ws.meta.ws_id);
    }

    if online_mounted {
        let note = localized!(
            format,
            "note: branch '{target_branch}' is currently mounted; running read-only online verification (repair requires unmount)",
            "分支“{target_branch}”已挂载，本次仅执行在线只读检查。请先卸载再修复。"
        );
        if json_out {
            eprintln!("{note}");
        } else {
            println!("{note}");
        }
    }

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_fsck_report(&report);
    }

    Ok(report.ok)
}

#[cfg(test)]
fn execute_fsck(
    state_dir: &std::path::Path,
    work_dir: &std::path::Path,
    branch_id: &BranchId,
    check_only: bool,
    verify_content: bool,
) -> Result<(FsckReport, bool)> {
    execute_fsck_with_options(
        state_dir,
        work_dir,
        branch_id,
        check_only,
        verify_content,
        false,
    )
}

pub(crate) fn execute_fsck_with_options(
    state_dir: &std::path::Path,
    work_dir: &std::path::Path,
    branch_id: &BranchId,
    check_only: bool,
    verify_content: bool,
    incremental: bool,
) -> Result<(FsckReport, bool)> {
    let daemon_alive = matches!(
        try_send_branch_daemon_request(state_dir, branch_id.as_str(), &DaemonRequest::Ping)?,
        BranchDaemonCall::Responded(DaemonResponse::Pong { .. })
    );

    if daemon_alive {
        try_flush_all_reachable_daemons(state_dir)?;
        let report = verify_online(
            state_dir,
            work_dir,
            branch_id,
            &RecoveryOptions {
                mode: FsckMode::OnlineVerify,
                verify_content,
                incremental,
            },
        )?;
        return Ok((report, true));
    }

    if check_only {
        if branch_id.as_str() != "main" {
            let db_path = state_dir.join("meta.db");
            if !db_path.exists() {
                bail!("branch '{branch_id}' does not exist; run `epochfs fork` first");
            }
            let db = MetaDb::open_read_only_offline(&db_path)?;
            if db.get_branch(branch_id)?.is_none() {
                bail!("branch '{branch_id}' does not exist; run `epochfs fork` first");
            }
        }
        if Journal::is_branch_locked(state_dir, branch_id)? {
            let report = verify_online(
                state_dir,
                work_dir,
                branch_id,
                &RecoveryOptions {
                    mode: FsckMode::OnlineVerify,
                    verify_content,
                    incremental,
                },
            )?;
            return Ok((report, true));
        }
        let report = check_offline_read_only_with_options(
            state_dir,
            work_dir,
            branch_id,
            &RecoveryOptions {
                mode: FsckMode::OfflineCheck,
                verify_content,
                incremental,
            },
        )?;
        return Ok((report, false));
    }

    let mut rebuild_note = match rebuild_damaged_wal(state_dir) {
        Ok(rep) if rep.rebuilt => Some(rebuild_note(&rep)),
        Ok(rep) if rep.damage.is_none() => None,
        // Stop here: opening the journal could truncate a damaged last frame.
        Ok(rep) => {
            let reasons = rep.gaps.iter().map(|gap| {
                localized!(
                    format,
                    "wal.log cannot be rebuilt from meta.db: {gap}",
                    "无法用 meta.db 重建 wal.log：{gap}"
                )
            });
            let reasons = reasons.collect();
            return damaged_wal_report(state_dir, work_dir, branch_id, verify_content, reasons);
        }
        Err(EpochError::Conflict(reason)) => {
            let reasons = vec![reason];
            return damaged_wal_report(state_dir, work_dir, branch_id, verify_content, reasons);
        }
        Err(err) => return Err(err.into()),
    };
    if rebuild_note.is_none() {
        match rebuild_damaged_meta_db(state_dir) {
            Ok(problem) => rebuild_note = problem.map(|p| meta_db_note(&p)),
            // Another branch is mounted; the check below reports what is wrong.
            Err(EpochError::Conflict(_)) => {}
            Err(err) => return Err(err.into()),
        }
    }
    let (mut report, online) =
        repair_offline(state_dir, work_dir, branch_id, verify_content, incremental)?;
    if let Some(note) = rebuild_note {
        report.warnings.insert(0, note);
    }
    Ok((report, online))
}

fn meta_db_note(problem: &str) -> String {
    localized!(
        format,
        "meta.db was damaged ({problem}) and has been rebuilt from the snapshot and the log; ReadSet records and claims made since that snapshot are lost, the old file is in recovery/",
        "meta.db 损坏（{problem}），已用快照和日志重建；该快照之后的读取记录和 claim 已丢失，原文件在 recovery/"
    )
}

fn rebuild_note(rep: &WalRebuildReport) -> String {
    let backup = rep.backup_dir.as_deref().unwrap_or("-");
    if let Some(damage) = rep.damage.as_ref().filter(|d| d.file.is_some()) {
        return localized!(
            format,
            "the log was damaged ({damage}) and has been rebuilt from meta.db ({} transactions, {} events); the original is in {backup}",
            "日志损坏（{damage}），已用 meta.db 重建（事务 {} 个，事件 {} 个）；原文件保存在 {backup}",
            rep.rebuilt_txs,
            rep.rebuilt_events,
        );
    }
    let offset = rep.damage.as_ref().map_or(0, |d| d.offset);
    localized!(
        format,
        "wal.log was corrupt at offset {offset} and has been rebuilt from meta.db ({} transactions, {} events); the original is in {backup}",
        "wal.log 在偏移 {offset} 处损坏，已用 meta.db 重建（事务 {} 个，事件 {} 个）；原文件保存在 {backup}",
        rep.rebuilt_txs,
        rep.rebuilt_events,
    )
}

/// Read-only report for a workspace whose damaged WAL was left as it is for `reasons`.
fn damaged_wal_report(
    state_dir: &std::path::Path,
    work_dir: &std::path::Path,
    branch_id: &BranchId,
    verify_content: bool,
    reasons: Vec<String>,
) -> Result<(FsckReport, bool)> {
    let mut report = check_offline_read_only_with_options(
        state_dir,
        work_dir,
        branch_id,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content,
            incremental: false,
        },
    )
    .with_context(|| reasons.join("; "))?;
    report.errors.extend(reasons);
    report.ok = false;
    Ok((report, false))
}

fn repair_offline(
    state_dir: &std::path::Path,
    work_dir: &std::path::Path,
    branch_id: &BranchId,
    verify_content: bool,
    incremental: bool,
) -> Result<(FsckReport, bool)> {
    let wm_cursor = if incremental {
        read_fsck_watermark(state_dir, branch_id).map(|wm| wm.wal_cursor())
    } else {
        None
    };

    match Journal::open_for_branch_with_watermark(state_dir, branch_id, wm_cursor) {
        Ok((mut journal, open_report, _)) => {
            if branch_id.as_str() != "main" && journal.db().get_branch(branch_id)?.is_none() {
                bail!("branch '{branch_id}' does not exist; run `epochfs fork` first");
            }
            let cas = CasStore::open(state_dir, CasConfig::default())?;
            let router = PathRouter::load(work_dir)?;
            let report = recover_branch(
                &mut journal,
                &open_report,
                state_dir,
                work_dir,
                branch_id,
                &cas,
                &router,
                &RecoveryOptions {
                    mode: FsckMode::OfflineRepair,
                    verify_content,
                    incremental,
                },
            )?;
            Ok((report, false))
        }
        Err(EpochError::Conflict(_)) => {
            if branch_id.as_str() != "main" {
                let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
                if db.get_branch(branch_id)?.is_none() {
                    bail!("branch '{branch_id}' does not exist; run `epochfs fork` first");
                }
            }
            let report = verify_online(
                state_dir,
                work_dir,
                branch_id,
                &RecoveryOptions {
                    mode: FsckMode::OnlineVerify,
                    verify_content,
                    incremental,
                },
            )?;
            Ok((report, true))
        }
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use epochfs_core::workspace::write_workspace_json;

    use super::*;

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "epochfs_fsck_cli_{name}_{}_{seq}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn offline_fsck_selects_repair_and_check_only_and_detects_busy_lock() {
        let dir = TestDir::new("modes");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("a.txt"), b"hello\n").unwrap();

        let (mut journal, _) = Journal::open(&state).unwrap();
        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();
        write_workspace_json(&state, "demo-fsck", &lower).unwrap();
        drop(journal);

        let (rep_repair, online) = execute_fsck(&state, &lower, &branch_id, false, false).unwrap();
        assert!(!online);
        assert_eq!(rep_repair.mode, FsckMode::OfflineRepair);
        assert!(rep_repair.ok);

        let (rep_check, online) = execute_fsck(&state, &lower, &branch_id, true, true).unwrap();
        assert!(!online);
        assert_eq!(rep_check.mode, FsckMode::OfflineCheck);
        assert!(rep_check.ok);

        let (_held_journal, _) = Journal::open_for_branch(&state, &branch_id).unwrap();
        let (rep_online, online) = execute_fsck(&state, &lower, &branch_id, false, false).unwrap();
        assert!(online);
        assert_eq!(rep_online.mode, FsckMode::OnlineVerify);
    }

    #[test]
    fn offline_fsck_check_only_does_not_truncate_three_byte_torn_wal() {
        let dir = TestDir::new("torn_check_only");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("a.txt"), b"hello\n").unwrap();

        let branch_id = BranchId::new("main");
        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            let cas = CasStore::open(&state, CasConfig::default()).unwrap();
            let router = PathRouter::load(&lower).unwrap();
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
                .unwrap();
            write_workspace_json(&state, "demo-torn-fsck", &lower).unwrap();
        }

        let wal_path = state.join("wal").join("wal.log");
        let db_path = state.join("meta.db");
        fs::write(&wal_path, b"EPO").unwrap();
        let db_before = fs::read(&db_path).unwrap();

        let (rep_check, online) = execute_fsck(&state, &lower, &branch_id, true, true).unwrap();
        assert!(!online);
        assert_eq!(rep_check.mode, FsckMode::OfflineCheck);
        assert!(rep_check.ok);
        assert!(!rep_check.wal.torn_tail_repaired);
        assert_eq!(fs::metadata(&wal_path).unwrap().len(), 3);
        assert_eq!(fs::read(&wal_path).unwrap(), b"EPO");
        assert_eq!(fs::read(&db_path).unwrap(), db_before);
    }

    #[test]
    fn offline_fsck_rebuilds_damaged_wal_or_explains_why_not() {
        use epochfs_core::version::{CheckpointOptions, create_checkpoint_with_journal};

        let dir = TestDir::new("rebuild");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("a.txt"), b"hello\n").unwrap();
        let branch_id = BranchId::new("main");
        let (mut journal, _) = Journal::open(&state).unwrap();
        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();
        for name in ["cp1", "cp2"] {
            let opts = CheckpointOptions {
                name: name.into(),
                ..Default::default()
            };
            create_checkpoint_with_journal(&mut journal, &branch_id, &opts).unwrap();
        }
        let wal = state.join("wal").join("wal.log");
        let mut bytes = fs::read(&wal).unwrap();
        bytes[40] ^= 0xff;
        fs::write(&wal, &bytes).unwrap();

        // `journal` still holds the lock of `main`.
        let (rep, _) = execute_fsck(&state, &lower, &branch_id, false, false).unwrap();
        assert!(!rep.ok);
        assert!(
            rep.errors.iter().any(|e| e.contains("still mounted")),
            "{rep:?}"
        );
        assert_eq!(fs::read(&wal).unwrap(), bytes);
        drop(journal);

        let (rep, _) = execute_fsck(&state, &lower, &branch_id, false, false).unwrap();
        assert!(rep.ok, "{rep:?}");
        assert!(rep.warnings[0].contains("wal-backup-"), "{rep:?}");

        fs::write(&wal, &bytes).unwrap();
        for name in ["meta.db", "meta.db-wal", "meta.db-shm"] {
            let _ = fs::remove_file(state.join(name));
        }
        let (rep, _) = execute_fsck(&state, &lower, &branch_id, false, false).unwrap();
        assert!(!rep.ok);
        assert!(
            rep.errors
                .iter()
                .any(|e| e.contains("meta.db cannot be opened")),
            "{rep:?}"
        );
        assert_eq!(fs::read(&wal).unwrap(), bytes);
    }

    #[cfg(unix)]
    #[test]
    fn offline_fsck_check_only_runs_in_non_writable_state_dir_without_sqlite_sidecars() {
        use std::os::unix::fs::PermissionsExt;

        fn listing(dir: &std::path::Path) -> Vec<(String, u32, Vec<u8>)> {
            let mut out: Vec<_> = fs::read_dir(dir)
                .unwrap()
                .map(|e| {
                    let path = e.unwrap().path();
                    let meta = fs::symlink_metadata(&path).unwrap();
                    let bytes = if meta.is_file() {
                        fs::read(&path).unwrap()
                    } else {
                        Vec::new()
                    };
                    let name = path.file_name().unwrap().to_string_lossy().into_owned();
                    (name, meta.permissions().mode(), bytes)
                })
                .collect();
            out.sort();
            out
        }

        let dir = TestDir::new("ro_state_check_only");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("hello.txt"), b"seed\n").unwrap();
        let branch_id = BranchId::new("main");
        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            let cas = CasStore::open(&state, CasConfig::default()).unwrap();
            let router = PathRouter::load(&lower).unwrap();
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
                .unwrap();
            write_workspace_json(&state, "demo-ro-fsck", &lower).unwrap();
        }
        let before = listing(&state);
        assert!(!state.join("meta.db-wal").exists() && !state.join("meta.db-shm").exists());

        fs::set_permissions(&state, fs::Permissions::from_mode(0o500)).unwrap();
        let res = execute_fsck(&state, &lower, &branch_id, true, true);
        fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
        let (rep, online) = res.unwrap();
        assert!(!online);
        assert_eq!(rep.mode, FsckMode::OfflineCheck);
        assert!(rep.ok, "errors: {:?}", rep.errors);
        assert_eq!(listing(&state), before);

        let (rep, _) = execute_fsck(&state, &lower, &branch_id, true, true).unwrap();
        assert!(rep.ok, "errors: {:?}", rep.errors);
        assert_eq!(listing(&state), before);
    }
}
