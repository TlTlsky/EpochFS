use anyhow::{Result, bail};
use clap::{Args, Subcommand};
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::concurrency::resolve_conflict_with_journal;
use epochfs_core::model::{
    BranchId, ConflictKeepStrategy, ConflictResolveReport, ConflictStatusFilter, RelPath,
};
use epochfs_core::runtime::{DaemonRequest, DaemonResponse};
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::{
    OfflineUse, WorkspaceLocator, resolve_workspace, run_branch_daemon_or_offline,
    try_flush_branch_daemon, validate_identity_pair,
};
use crate::output::{print_conflict_record, print_conflict_resolve_report, print_conflicts_list};

#[derive(Debug, Clone, Args)]
pub struct ConflictResolveArgs {
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    pub target: String,
    #[arg(long, value_name = "STRATEGY")]
    pub keep: ConflictKeepStrategy,
    #[arg(long)]
    pub branch: Option<String>,
    #[arg(long)]
    pub force: bool,
    #[arg(long, requires = "session")]
    pub actor: Option<String>,
    #[arg(long, requires = "actor")]
    pub session: Option<String>,
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Subcommand)]
pub enum ConflictsCommand {
    /// List recorded write-write conflicts in the workspace
    List {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long, default_value_t = ConflictStatusFilter::Open, value_name = "STATUS")]
        status: ConflictStatusFilter,
        #[arg(long)]
        path: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Inspect full details of a recorded conflict (by conflict_id, @seq:<n>, or seq)
    Inspect {
        #[command(flatten)]
        locator: WorkspaceLocator,
        target: String,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Resolve an open conflict by keeping curr, prev, or base
    Resolve(ConflictResolveArgs),
}

pub fn run_conflicts(cmd: ConflictsCommand) -> Result<()> {
    match cmd {
        ConflictsCommand::List {
            locator,
            branch,
            status,
            path,
            json: json_out,
        } => run_conflicts_list(locator, branch, status, path, json_out),
        ConflictsCommand::Inspect {
            locator,
            target,
            branch,
            json: json_out,
        } => run_conflicts_inspect(locator, target, branch, json_out),
        ConflictsCommand::Resolve(args) => run_conflicts_resolve(args),
    }
}

fn list_conflicts_for_locator(
    locator: &WorkspaceLocator,
    branch: Option<String>,
    status: ConflictStatusFilter,
    path: Option<String>,
) -> Result<Vec<epochfs_core::model::ConflictRecord>> {
    let parsed_path = path.as_deref().map(RelPath::new).transpose()?;
    let ws = resolve_workspace(locator)?;
    let branch_filter = ws.resolve_branch_filter_and_flush(branch, false, true)?;

    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    Ok(db.list_conflicts(branch_filter.as_ref(), status, parsed_path.as_ref())?)
}

fn inspect_conflict_for_locator(
    locator: &WorkspaceLocator,
    target: &str,
    branch: Option<String>,
) -> Result<epochfs_core::model::ConflictRecord> {
    let ws = resolve_workspace(locator)?;
    let target_branch = ws.target_branch(branch)?;
    let branch_id = BranchId::new(&target_branch);

    try_flush_branch_daemon(&ws.state_dir, &target_branch)?;

    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    db.get_conflict_by_id_or_seq(&branch_id, target)?
        .ok_or_else(|| anyhow::anyhow!("conflict '{target}' not found on branch '{target_branch}'"))
}

fn resolve_conflict_for_args(args: &ConflictResolveArgs) -> Result<ConflictResolveReport> {
    let identity = validate_identity_pair(args.actor.clone(), args.session.clone())?;
    let ws = resolve_workspace(&args.locator)?;
    let target_branch = ws.target_branch(args.branch.clone())?;
    let branch_id = BranchId::new(&target_branch);

    let (actor_id, session_id) = match &identity {
        Some((a, s)) => (Some(a.clone()), Some(s.clone())),
        None => (None, None),
    };

    let req = DaemonRequest::ResolveConflict {
        conflict: args.target.clone(),
        strategy: args.keep,
        force: args.force,
        actor_id,
        session_id,
    };
    let work_dir = ws.work_dir(&target_branch)?;
    run_branch_daemon_or_offline(
        &ws.state_dir,
        &branch_id,
        &req,
        &work_dir,
        OfflineUse::ReplaceFiles,
        |resp| match resp {
            DaemonResponse::ConflictResolved { report } => Ok(report),
            other => bail!("unexpected daemon response to ResolveConflict: {other:?}"),
        },
        |journal| {
            let cas = CasStore::open(&ws.state_dir, CasConfig::default())?;
            Ok(resolve_conflict_with_journal(
                journal,
                &work_dir,
                &branch_id,
                &cas,
                &args.target,
                args.keep,
                identity,
            )?)
        },
    )
}

fn run_conflicts_list(
    locator: WorkspaceLocator,
    branch: Option<String>,
    status: ConflictStatusFilter,
    path: Option<String>,
    json_out: bool,
) -> Result<()> {
    let conflicts = list_conflicts_for_locator(&locator, branch, status, path)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&conflicts)?);
    } else {
        print_conflicts_list(&conflicts);
    }
    Ok(())
}

fn run_conflicts_inspect(
    locator: WorkspaceLocator,
    target: String,
    branch: Option<String>,
    json_out: bool,
) -> Result<()> {
    let record = inspect_conflict_for_locator(&locator, &target, branch)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&record)?);
    } else {
        print_conflict_record(&record);
    }
    Ok(())
}

fn run_conflicts_resolve(args: ConflictResolveArgs) -> Result<()> {
    let report = resolve_conflict_for_args(&args)?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_conflict_resolve_report(&report, args.force);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    #[cfg(target_os = "linux")]
    use std::io::{BufRead, BufReader, Write};
    #[cfg(target_os = "linux")]
    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    #[cfg(target_os = "linux")]
    use std::thread;

    use epochfs_core::model::{
        ActorId, ConflictEventMeta, ConflictMode, ConflictStatus, ContentHash, EventMeta,
        EvidenceSource, FileKind, FileState, InodeId, OpKind, RelPath, SessionId, ToolContext,
        TrustLevel, WorkspaceEvent,
    };
    use epochfs_core::wal_meta::Journal;
    use epochfs_core::workspace::write_workspace_json;

    use super::*;

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "epochfs_conflicts_{name}_{}_{seq}",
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

    fn seed_conflict_workspace(
        name: &str,
    ) -> (
        TestDir,
        PathBuf,
        PathBuf,
        ContentHash,
        ContentHash,
        ContentHash,
        RelPath,
    ) {
        let dir = TestDir::new(name);
        let state_dir = dir.0.join("state");
        let lower_dir = dir.0.join("lower");
        fs::create_dir_all(&lower_dir).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        write_workspace_json(&state_dir, "ws-cfl", &lower_dir).unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

        let h_base = cas.put_bytes(b"base-v0").unwrap().hash;
        let h_prev = cas.put_bytes(b"prev-v1").unwrap().hash;
        let h_curr = cas.put_bytes(b"curr-v2").unwrap().hash;

        let rel = RelPath::new("src/shared.rs").unwrap();
        let sidecar_rel = RelPath::new("src/shared.rs.epochfs-conflict.agy-s1.1000").unwrap();
        fs::create_dir_all(lower_dir.join("src")).unwrap();
        fs::write(lower_dir.join(rel.as_str()), b"curr-v2").unwrap();
        fs::write(lower_dir.join(sidecar_rel.as_str()), b"prev-v1").unwrap();

        let ev = WorkspaceEvent {
            seq: 0,
            tx_id: 0,
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s2"),
            tool: ToolContext {
                tool_name: "write_file".into(),
                pid: 42,
                ppid: 1,
                exe_basename: "language_server".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Write,
            branch_id: BranchId::new("main"),
            rel_path: rel.clone(),
            dst_path: None,
            inode_id: InodeId(2),
            before_state: FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: 7,
                mode: 0o644,
                content_hash: Some(h_prev),
            },
            after_state: FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: 7,
                mode: 0o644,
                content_hash: Some(h_curr),
            },
            meta: EventMeta {
                coalesced_count: 1,
                conflict_status: ConflictStatus::WriteWriteConflict {
                    base: Some(h_base),
                    prev: Some(h_prev),
                    curr: Some(h_curr),
                },
                conflict: Some(ConflictEventMeta {
                    conflict_id: Some("cfl-1".into()),
                    mode: ConflictMode::Sidecar,
                    base_hash: Some(h_base),
                    prev_hash: Some(h_prev),
                    curr_hash: Some(h_curr),
                    base_mode: Some(0o644),
                    base_size: Some(7),
                    prev_mode: Some(0o644),
                    prev_size: Some(7),
                    curr_mode: Some(0o644),
                    curr_size: Some(7),
                    prev_actor: Some(ActorId::new("agent:antigravity")),
                    prev_session: Some(SessionId::new("agy-s1")),
                    sidecar_path: Some(sidecar_rel.clone()),
                }),
                ..EventMeta::default()
            },
        };
        journal.commit(vec![ev]).unwrap();
        drop(journal);

        (
            dir,
            state_dir,
            lower_dir,
            h_base,
            h_prev,
            h_curr,
            sidecar_rel,
        )
    }

    #[test]
    fn interrupted_resolution_keeps_or_finishes_removing_the_sidecar() {
        let (_dir, state_dir, lower_dir, .., sidecar_rel) = seed_conflict_workspace("interrupted");
        let sidecar = lower_dir.join(sidecar_rel.as_str());
        let main = BranchId::new("main");
        let resolve = |actor: &str| {
            let (mut journal, _) = Journal::open(&state_dir).unwrap();
            let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
            let actor = (ActorId::new(actor), SessionId::new("s"));
            let keep = ConflictKeepStrategy::Prev;
            resolve_conflict_with_journal(
                &mut journal,
                &lower_dir,
                &main,
                &cas,
                "cfl-1",
                keep,
                Some(actor),
            )
        };
        let settle = || {
            crate::cmd_workspace::open_settled_branch_journal(
                &state_dir,
                &main,
                &lower_dir,
                crate::cmd_workspace::OfflineUse::ReplaceFiles,
            )
            .unwrap()
        };

        // The event exceeds the WAL payload limit, which is noticed after the disk was changed.
        resolve(&"x".repeat(epochfs_core::wal_meta::MAX_PAYLOAD_LEN)).unwrap_err();
        settle();
        assert_eq!(fs::read(&sidecar).unwrap(), b"prev-v1");
        assert_eq!(
            fs::read(lower_dir.join("src/shared.rs")).unwrap(),
            b"curr-v2"
        );

        resolve("user:local").unwrap();
        assert!(!sidecar.exists());
        // Killed between the commit and the removal; then a file the user has edited since.
        fs::write(&sidecar, b"prev-v1").unwrap();
        settle();
        assert!(!sidecar.exists());
        fs::write(&sidecar, b"edited").unwrap();
        settle();
        assert_eq!(fs::read(&sidecar).unwrap(), b"edited");
    }

    #[test]
    fn offline_conflicts_list_inspect_and_resolve_flow() {
        let (_dir, state_dir, lower_dir, _h_base, h_prev, _h_curr, sidecar_rel) =
            seed_conflict_workspace("offline");
        let locator = WorkspaceLocator {
            state_dir: Some(state_dir.clone()),
            ..Default::default()
        };

        let open =
            list_conflicts_for_locator(&locator, None, ConflictStatusFilter::Open, None).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].conflict_id, "cfl-1");
        assert_eq!(open[0].status, "Open");
        assert_eq!(
            list_conflicts_for_locator(
                &locator,
                None,
                ConflictStatusFilter::Open,
                Some("src/shared.rs".to_string()),
            )
            .unwrap()
            .len(),
            1
        );
        assert!(
            list_conflicts_for_locator(
                &locator,
                None,
                ConflictStatusFilter::Open,
                Some("src/other.rs".to_string()),
            )
            .unwrap()
            .is_empty()
        );
        assert!(
            list_conflicts_for_locator(
                &locator,
                None,
                ConflictStatusFilter::Open,
                Some("/abs/path.rs".to_string()),
            )
            .is_err()
        );
        assert!(
            list_conflicts_for_locator(&locator, None, ConflictStatusFilter::Resolved, None)
                .unwrap()
                .is_empty()
        );

        let by_id = inspect_conflict_for_locator(&locator, "cfl-1", None).unwrap();
        let by_at_seq =
            inspect_conflict_for_locator(&locator, &format!("@seq:{}", open[0].event_seq), None)
                .unwrap();
        let by_bare_seq =
            inspect_conflict_for_locator(&locator, &open[0].event_seq.to_string(), None).unwrap();
        assert_eq!(by_id, by_at_seq);
        assert_eq!(by_id, by_bare_seq);

        let report = resolve_conflict_for_args(&ConflictResolveArgs {
            locator: locator.clone(),
            target: "@seq:1".into(),
            keep: ConflictKeepStrategy::Prev,
            branch: None,
            force: false,
            actor: Some("user:local".into()),
            session: Some("human-main".into()),
            json: false,
        })
        .unwrap();
        assert_eq!(report.conflict_id, "cfl-1");
        assert_eq!(report.strategy, ConflictKeepStrategy::Prev);
        assert_eq!(report.kept_hash, Some(h_prev));
        assert_eq!(report.removed_sidecar, Some(sidecar_rel.clone()));
        assert!(!report.deleted_target);
        assert_eq!(
            fs::read(lower_dir.join("src/shared.rs")).unwrap(),
            b"prev-v1"
        );
        assert!(!lower_dir.join(sidecar_rel.as_str()).exists());

        assert!(
            list_conflicts_for_locator(&locator, None, ConflictStatusFilter::Open, None)
                .unwrap()
                .is_empty()
        );
        let resolved =
            list_conflicts_for_locator(&locator, None, ConflictStatusFilter::Resolved, None)
                .unwrap();
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].resolved_seq, Some(report.audit_seq));
        assert_eq!(
            resolved[0].resolved_strategy,
            Some(ConflictKeepStrategy::Prev)
        );

        assert!(
            resolve_conflict_for_args(&ConflictResolveArgs {
                locator,
                target: "cfl-1".into(),
                keep: ConflictKeepStrategy::Curr,
                branch: None,
                force: true,
                actor: None,
                session: None,
                json: false,
            })
            .is_err()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn live_conflicts_resolve_routes_through_branch_daemon_socket() {
        let (_dir, state_dir, _lower_dir, _h_base, h_prev, _h_curr, sidecar_rel) =
            seed_conflict_workspace("live");
        let sock_path = epochfs_linux::mount::daemon_socket_for_branch(&state_dir, "main");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let expected_report = ConflictResolveReport {
            conflict_id: "cfl-1".to_string(),
            branch_id: BranchId::new("main"),
            event_seq: 1,
            rel_path: RelPath::new("src/shared.rs").unwrap(),
            strategy: ConflictKeepStrategy::Prev,
            audit_seq: 99,
            kept_hash: Some(h_prev),
            removed_sidecar: Some(sidecar_rel),
            deleted_target: false,
            detached_handles: 1,
        };
        let report_for_srv = expected_report.clone();

        let srv = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut line = String::new();
            BufReader::new(&stream).read_line(&mut line).unwrap();
            let req: DaemonRequest = serde_json::from_str(line.trim()).unwrap();
            match req {
                DaemonRequest::ResolveConflict {
                    conflict,
                    strategy,
                    force,
                    actor_id,
                    session_id,
                } => {
                    assert_eq!(conflict, "cfl-1");
                    assert_eq!(strategy, ConflictKeepStrategy::Prev);
                    assert!(force);
                    assert_eq!(actor_id, Some(ActorId::new("user:local")));
                    assert_eq!(session_id, Some(SessionId::new("human-cli")));
                }
                other => panic!("unexpected daemon request: {other:?}"),
            }
            let resp = DaemonResponse::ConflictResolved {
                report: report_for_srv,
            };
            writeln!(stream, "{}", serde_json::to_string(&resp).unwrap()).unwrap();
            stream.flush().unwrap();
        });

        let locator = WorkspaceLocator {
            state_dir: Some(state_dir),
            ..Default::default()
        };
        let report = resolve_conflict_for_args(&ConflictResolveArgs {
            locator,
            target: "cfl-1".into(),
            keep: ConflictKeepStrategy::Prev,
            branch: None,
            force: true,
            actor: Some("user:local".into()),
            session: Some("human-cli".into()),
            json: false,
        })
        .unwrap();
        srv.join().unwrap();
        assert_eq!(report, expected_report);
    }
}
