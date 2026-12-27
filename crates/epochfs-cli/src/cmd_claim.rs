use anyhow::{Result, bail};
use clap::{Args, Subcommand};
use epochfs_core::model::{BranchId, RelPath, SessionId};
use epochfs_core::readset::{
    ClaimFilter, ClaimKind, ClaimStatus, RegisterClaim, list_claims, parse_claim_id,
    register_claim, verify_claims,
};
use epochfs_core::wal_meta::MetaDb;
use serde_json::json;

use crate::cmd_workspace::{
    WorkspaceLocator, resolve_optional_actor, resolve_optional_session, resolve_required_session,
    resolve_workspace, try_flush_all_reachable_readsets, try_flush_branch_daemon,
    try_flush_branch_readsets, validate_identity_flag,
};
use crate::output::{print_claim_record, print_claim_verify_reports, print_claims_list};

#[derive(Debug, Clone, Args)]
pub struct ClaimAddArgs {
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    #[arg(long)]
    pub branch: Option<String>,
    /// Session ID whose ReadSet binds the claim (falls back to EPOCHFS_SESSION)
    #[arg(long)]
    pub session: Option<String>,
    /// Actor ID recording the claim (falls back to EPOCHFS_ACTOR)
    #[arg(long)]
    pub actor: Option<String>,
    #[arg(long)]
    pub kind: ClaimKind,
    #[arg(long)]
    pub summary: String,
    #[arg(long, num_args = 1.., value_delimiter = ',')]
    pub paths: Vec<String>,
    #[arg(long = "path-literal", hide = true)]
    pub literal_paths: Vec<String>,
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Subcommand)]
pub enum ClaimCommand {
    /// Register a derived claim bound to the session's current ReadSet
    Add(ClaimAddArgs),
    /// List stored derived claims
    List {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        status: Option<ClaimStatus>,
        #[arg(long)]
        json: bool,
    },
    /// Live-verify matched derived claims against the branch tree
    Verify {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(value_name = "CLAIM_ID")]
        claim_ids: Vec<String>,
        #[arg(long)]
        json: bool,
    },
}

pub fn normalize_claim_paths(raw_paths: &[String]) -> Result<Vec<RelPath>> {
    raw_paths.iter().map(|s| Ok(RelPath::new(s)?)).collect()
}

pub fn run_claim(cmd: ClaimCommand) -> Result<u8> {
    match cmd {
        ClaimCommand::Add(args) => run_claim_add(args),
        ClaimCommand::List {
            locator,
            branch,
            session,
            status,
            json: json_out,
        } => run_claim_list(locator, branch, session, status, json_out),
        ClaimCommand::Verify {
            locator,
            branch,
            session,
            claim_ids,
            json: json_out,
        } => run_claim_verify(locator, branch, session, claim_ids, json_out),
    }
}

fn run_claim_add(mut args: ClaimAddArgs) -> Result<u8> {
    let session_id = resolve_required_session(args.session)?;
    let actor_id = resolve_optional_actor(args.actor)?;
    args.paths.extend(args.literal_paths);
    let parsed_paths = if args.paths.is_empty() {
        None
    } else {
        Some(normalize_claim_paths(&args.paths)?)
    };

    let ws = resolve_workspace(&args.locator)?;
    let target_branch = ws.target_branch(args.branch)?;
    try_flush_branch_daemon(&ws.state_dir, &target_branch)?;
    try_flush_branch_readsets(&ws.state_dir, &target_branch)?;

    let mut db = MetaDb::open(ws.state_dir.join("meta.db"))?;
    let rec = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new(&target_branch),
            session_id,
            actor_id,
            kind: args.kind,
            summary: args.summary,
            paths: parsed_paths,
        },
    )?;

    if rec.status == ClaimStatus::Stale {
        eprintln!(
            "warning: claim {} is Stale at creation ({} stale dependency/dependencies)",
            rec.display_id,
            rec.stale_reasons.len()
        );
    }

    if args.json {
        println!("{}", serde_json::to_string_pretty(&rec)?);
    } else {
        print_claim_record(&rec);
    }
    Ok(0)
}

fn run_claim_list(
    locator: WorkspaceLocator,
    branch: Option<String>,
    session: Option<String>,
    status: Option<ClaimStatus>,
    json_out: bool,
) -> Result<u8> {
    let session_id = match session {
        Some(s) => {
            validate_identity_flag("--session", &s)?;
            Some(SessionId::new(s))
        }
        None => None,
    };

    let ws = resolve_workspace(&locator)?;
    let branch_id = ws.resolve_branch_filter_and_flush(branch, false, true)?;
    match &branch_id {
        Some(b) => try_flush_branch_readsets(&ws.state_dir, b.as_str())?,
        None => try_flush_all_reachable_readsets(&ws.state_dir)?,
    }

    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    let claims = list_claims(
        &db,
        &ClaimFilter {
            branch_id,
            session_id,
            ids: Vec::new(),
            status,
        },
    )?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&claims)?);
    } else {
        print_claims_list(&claims);
    }
    Ok(0)
}

fn run_claim_verify(
    locator: WorkspaceLocator,
    branch: Option<String>,
    session: Option<String>,
    claim_ids: Vec<String>,
    json_out: bool,
) -> Result<u8> {
    let session_id = if claim_ids.is_empty() {
        resolve_optional_session(session)?
    } else {
        match session {
            Some(s) => {
                validate_identity_flag("--session", &s)?;
                Some(SessionId::new(s))
            }
            None => None,
        }
    };

    let mut ids = Vec::with_capacity(claim_ids.len());
    for raw in &claim_ids {
        ids.push(parse_claim_id(raw)?);
    }

    let ws = resolve_workspace(&locator)?;
    let branch_id = ws.resolve_branch_filter_and_flush(branch, false, true)?;
    match &branch_id {
        Some(b) => try_flush_branch_readsets(&ws.state_dir, b.as_str())?,
        None => try_flush_all_reachable_readsets(&ws.state_dir)?,
    }

    let mut db = MetaDb::open(ws.state_dir.join("meta.db"))?;
    let reports = verify_claims(
        &mut db,
        &ClaimFilter {
            branch_id,
            session_id,
            ids,
            status: None,
        },
    )?;

    if reports.is_empty() {
        bail!("no matching claims found");
    }

    let verified_count = reports.len();
    let stale_count = reports
        .iter()
        .filter(|r| r.status == ClaimStatus::Stale)
        .count();
    let overall_status = if stale_count > 0 {
        ClaimStatus::Stale
    } else {
        ClaimStatus::Fresh
    };

    if json_out {
        let payload = json!({
            "status": overall_status,
            "verified_count": verified_count,
            "stale_count": stale_count,
            "claims": reports,
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        print_claim_verify_reports(&reports, overall_status);
    }

    Ok(if stale_count > 0 { 3 } else { 0 })
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    #[test]
    fn claim_kind_from_str_accepts_pascal_case_and_aliases() {
        assert_eq!(ClaimKind::from_str("Summary").unwrap(), ClaimKind::Summary);
        assert_eq!(ClaimKind::from_str("summary").unwrap(), ClaimKind::Summary);
        assert_eq!(
            ClaimKind::from_str("RiskAnalysis").unwrap(),
            ClaimKind::RiskAnalysis
        );
        assert_eq!(
            ClaimKind::from_str("risk-analysis").unwrap(),
            ClaimKind::RiskAnalysis
        );
        assert_eq!(
            ClaimKind::from_str("risk_analysis").unwrap(),
            ClaimKind::RiskAnalysis
        );
        assert_eq!(
            ClaimKind::from_str("TestResult").unwrap(),
            ClaimKind::TestResult
        );
        assert_eq!(
            ClaimKind::from_str("test-result").unwrap(),
            ClaimKind::TestResult
        );
        assert_eq!(
            ClaimKind::from_str("TEST-RESULT").unwrap(),
            ClaimKind::TestResult
        );
        assert_eq!(
            ClaimKind::from_str("CodeReview").unwrap(),
            ClaimKind::CodeReview
        );
        assert_eq!(
            ClaimKind::from_str("code-review").unwrap(),
            ClaimKind::CodeReview
        );
        assert!(ClaimKind::from_str("unknown").is_err());
    }

    #[test]
    fn claim_status_from_str_accepts_case_insensitive_variants() {
        assert_eq!(ClaimStatus::from_str("Fresh").unwrap(), ClaimStatus::Fresh);
        assert_eq!(ClaimStatus::from_str("fresh").unwrap(), ClaimStatus::Fresh);
        assert_eq!(ClaimStatus::from_str("Stale").unwrap(), ClaimStatus::Stale);
        assert_eq!(ClaimStatus::from_str("stale").unwrap(), ClaimStatus::Stale);
        assert!(ClaimStatus::from_str("pending").is_err());
    }

    #[test]
    fn normalize_claim_paths_strips_leading_dot_slash_and_rejects_bad_paths() {
        let parsed = normalize_claim_paths(&[
            "./src/lib.rs".to_string(),
            "src//util.rs/".to_string(),
            "README.md".to_string(),
        ])
        .unwrap();
        assert_eq!(
            parsed.iter().map(RelPath::as_str).collect::<Vec<&str>>(),
            vec!["src/lib.rs", "src/util.rs", "README.md"]
        );

        for bad in ["./", ".", "/etc/passwd", "../up", ""] {
            assert!(
                normalize_claim_paths(&[bad.to_string()]).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn parse_claim_id_accepts_clm_prefix_and_bare_integer() {
        assert_eq!(parse_claim_id("clm-12").unwrap(), 12);
        assert_eq!(parse_claim_id("12").unwrap(), 12);
        assert!(parse_claim_id("clm-0").is_err());
        assert!(parse_claim_id("0").is_err());
        assert!(parse_claim_id("clm-abc").is_err());
        assert!(parse_claim_id("").is_err());
    }

    #[test]
    fn offline_claim_add_list_verify_and_exit_codes() {
        use std::fs;

        use epochfs_core::cas::{CasConfig, CasStore};
        use epochfs_core::coalesce::PathRouter;
        use epochfs_core::model::{
            ActorId, ContentHash, EvidenceSource, FileKind, FileState, InodeId, OpKind,
            ToolContext, TrustLevel, WorkspaceEvent,
        };
        use epochfs_core::wal_meta::Journal;
        use epochfs_core::workspace::write_workspace_json;

        let dir = std::env::temp_dir().join(format!("epochfs_claim_cli_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let lower = dir.join("lower");
        let state = dir.join("state");
        fs::create_dir_all(lower.join("dir,1")).unwrap();
        fs::write(lower.join("a.txt"), b"v1").unwrap();
        fs::write(lower.join("dir,1/file,2.rs"), b"comma-v1").unwrap();

        let (mut journal, _) = Journal::open(&state).unwrap();
        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap();
        let h_v1 = ContentHash::of(b"v1");
        let rel_a = RelPath::new("a.txt").unwrap();
        journal
            .db()
            .upsert_readset_entry(&SessionId::new("agy-s1"), &branch, &rel_a, &h_v1, 1, 100)
            .unwrap();
        let h_comma = ContentHash::of(b"comma-v1");
        let rel_comma = RelPath::new("dir,1/file,2.rs").unwrap();
        journal
            .db()
            .upsert_readset_entry(
                &SessionId::new("agy-s1"),
                &branch,
                &rel_comma,
                &h_comma,
                1,
                101,
            )
            .unwrap();
        write_workspace_json(&state, "demo-clm", &lower).unwrap();

        let locator = WorkspaceLocator {
            state_dir: Some(state.clone()),
            ..Default::default()
        };

        assert!(
            run_claim(ClaimCommand::Verify {
                locator: locator.clone(),
                branch: None,
                session: Some("agy-s1".to_string()),
                claim_ids: Vec::new(),
                json: true,
            })
            .is_err()
        );

        let add_code = run_claim(ClaimCommand::Add(ClaimAddArgs {
            locator: locator.clone(),
            branch: None,
            session: Some("agy-s1".to_string()),
            actor: Some("agent:antigravity".to_string()),
            kind: ClaimKind::TestResult,
            summary: "pass".to_string(),
            paths: vec!["./a.txt".to_string()],
            literal_paths: Vec::new(),
            json: true,
        }))
        .unwrap();
        assert_eq!(add_code, 0);

        let comma_add_code = run_claim(ClaimCommand::Add(ClaimAddArgs {
            locator: locator.clone(),
            branch: None,
            session: Some("agy-s1".to_string()),
            actor: Some("agent:antigravity".to_string()),
            kind: ClaimKind::Summary,
            summary: "comma file intact".to_string(),
            paths: Vec::new(),
            literal_paths: vec!["dir,1/file,2.rs".to_string()],
            json: true,
        }))
        .unwrap();
        assert_eq!(comma_add_code, 0);
        {
            let db_ro = MetaDb::open_read_only(state.join("meta.db")).unwrap();
            let comma_claims = list_claims(
                &db_ro,
                &ClaimFilter {
                    branch_id: Some(branch.clone()),
                    session_id: Some(SessionId::new("agy-s1")),
                    ids: vec![2],
                    status: None,
                },
            )
            .unwrap();
            assert_eq!(comma_claims.len(), 1);
            assert_eq!(comma_claims[0].status, ClaimStatus::Fresh);
            assert_eq!(comma_claims[0].dependencies.len(), 1);
            assert_eq!(
                comma_claims[0].dependencies[0].rel_path.as_str(),
                "dir,1/file,2.rs"
            );
        }

        let verify_fresh = run_claim(ClaimCommand::Verify {
            locator: locator.clone(),
            branch: None,
            session: Some("agy-s1".to_string()),
            claim_ids: vec!["clm-1".to_string()],
            json: true,
        })
        .unwrap();
        assert_eq!(verify_fresh, 0);

        assert!(
            run_claim(ClaimCommand::Add(ClaimAddArgs {
                locator: locator.clone(),
                branch: None,
                session: Some("agy-s1".to_string()),
                actor: None,
                kind: ClaimKind::Summary,
                summary: "unread".to_string(),
                paths: vec!["unread.txt".to_string()],
                literal_paths: Vec::new(),
                json: false,
            }))
            .is_err()
        );

        let h_v2 = cas.put_bytes(b"v2").unwrap().hash;
        journal
            .commit(vec![WorkspaceEvent {
                seq: 0,
                tx_id: 0,
                timestamp_ns: 200,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("agy-s2"),
                tool: ToolContext {
                    tool_name: "write_file".into(),
                    pid: 1,
                    ppid: 1,
                    exe_basename: "tool".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
                op: OpKind::Write,
                branch_id: branch.clone(),
                rel_path: rel_a.clone(),
                dst_path: None,
                inode_id: InodeId(1),
                before_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 2,
                    mode: 0o644,
                    content_hash: Some(h_v1),
                },
                after_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 2,
                    mode: 0o644,
                    content_hash: Some(h_v2),
                },
                meta: Default::default(),
            }])
            .unwrap();
        drop(journal);

        assert_eq!(
            run_claim(ClaimCommand::List {
                locator: locator.clone(),
                branch: None,
                session: Some("agy-s1".to_string()),
                status: Some(ClaimStatus::Stale),
                json: true,
            })
            .unwrap(),
            0
        );

        let verify_stale = run_claim(ClaimCommand::Verify {
            locator: locator.clone(),
            branch: None,
            session: None,
            claim_ids: vec!["1".to_string()],
            json: true,
        })
        .unwrap();
        assert_eq!(verify_stale, 3);

        let stale_birth = run_claim(ClaimCommand::Add(ClaimAddArgs {
            locator,
            branch: None,
            session: Some("agy-s1".to_string()),
            actor: Some("agent:antigravity".to_string()),
            kind: ClaimKind::CodeReview,
            summary: "late bind".to_string(),
            paths: Vec::new(),
            literal_paths: Vec::new(),
            json: false,
        }))
        .unwrap();
        assert_eq!(stale_birth, 0);

        let _ = fs::remove_dir_all(&dir);
    }
}
