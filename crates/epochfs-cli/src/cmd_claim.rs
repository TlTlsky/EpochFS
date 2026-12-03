use anyhow::{Result, bail};
use clap::Subcommand;
use epochfs_core::model::{ActorId, BranchId, RelPath, SessionId};
use epochfs_core::readset::{
    ClaimFilter, ClaimKind, ClaimStatus, RegisterClaim, list_claims, parse_claim_id,
    register_claim, verify_claims,
};
use epochfs_core::wal_meta::MetaDb;
use serde_json::json;

use crate::cmd_workspace::{
    WorkspaceLocator, resolve_target_branch, resolve_workspace, try_flush_all_reachable_daemons,
    try_flush_branch_daemon, validate_identity_flag,
};
use crate::output::{print_claim_record, print_claim_verify_reports, print_claims_list};

#[derive(Debug, Subcommand)]
pub enum ClaimCommand {
    /// Register a derived claim bound to the session's current ReadSet
    Add {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        session: String,
        #[arg(long)]
        actor: Option<String>,
        #[arg(long, value_parser = parse_claim_kind)]
        kind: ClaimKind,
        #[arg(long)]
        summary: String,
        #[arg(long, num_args = 1.., value_delimiter = ',')]
        paths: Vec<String>,
        #[arg(long)]
        json: bool,
    },
    /// List stored derived claims
    List {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long, value_parser = parse_claim_status)]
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

pub fn parse_claim_kind(raw: &str) -> std::result::Result<ClaimKind, String> {
    let normalized: String = raw
        .trim()
        .chars()
        .filter(|c| !matches!(c, '-' | '_'))
        .flat_map(|c| c.to_lowercase())
        .collect();
    match normalized.as_str() {
        "summary" => Ok(ClaimKind::Summary),
        "riskanalysis" => Ok(ClaimKind::RiskAnalysis),
        "testresult" => Ok(ClaimKind::TestResult),
        "codereview" => Ok(ClaimKind::CodeReview),
        _ => Err(format!(
            "unknown claim kind '{raw}'; expected one of: Summary, RiskAnalysis, TestResult, CodeReview (or kebab-case aliases like test-result)"
        )),
    }
}

pub fn parse_claim_status(raw: &str) -> std::result::Result<ClaimStatus, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "fresh" => Ok(ClaimStatus::Fresh),
        "stale" => Ok(ClaimStatus::Stale),
        _ => Err(format!(
            "unknown claim status '{raw}'; expected 'Fresh' or 'Stale'"
        )),
    }
}

pub fn normalize_claim_paths(raw_paths: &[String]) -> Result<Vec<RelPath>> {
    let mut out = Vec::with_capacity(raw_paths.len());
    for raw in raw_paths {
        let stripped = raw.strip_prefix("./").unwrap_or(raw);
        out.push(RelPath::new(stripped)?);
    }
    Ok(out)
}

pub fn run_claim(cmd: ClaimCommand) -> Result<u8> {
    match cmd {
        ClaimCommand::Add {
            locator,
            branch,
            session,
            actor,
            kind,
            summary,
            paths,
            json: json_out,
        } => run_claim_add(
            locator, branch, session, actor, kind, summary, paths, json_out,
        ),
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

#[allow(clippy::too_many_arguments)]
fn run_claim_add(
    locator: WorkspaceLocator,
    branch: Option<String>,
    session: String,
    actor: Option<String>,
    kind: ClaimKind,
    summary: String,
    paths: Vec<String>,
    json_out: bool,
) -> Result<u8> {
    validate_identity_flag("--session", &session)?;
    let actor_id = match actor {
        Some(a) => {
            validate_identity_flag("--actor", &a)?;
            Some(ActorId::new(a))
        }
        None => None,
    };
    let parsed_paths = if paths.is_empty() {
        None
    } else {
        Some(normalize_claim_paths(&paths)?)
    };

    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    try_flush_branch_daemon(&state_dir, &target_branch)?;

    let mut db = MetaDb::open(state_dir.join("meta.db"))?;
    let rec = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: BranchId::new(&target_branch),
            session_id: SessionId::new(session),
            actor_id,
            kind,
            summary,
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

    if json_out {
        println!("{}", serde_json::to_string_pretty(&rec)?);
    } else {
        print_claim_record(&rec);
    }
    Ok(0)
}

fn resolve_optional_branch_filter(
    state_dir: &std::path::Path,
    locator: &WorkspaceLocator,
    branch: Option<String>,
) -> Result<Option<BranchId>> {
    if branch.is_some() || locator.mount.is_some() {
        let target_branch = resolve_target_branch(state_dir, locator, branch)?;
        try_flush_branch_daemon(state_dir, &target_branch)?;
        Ok(Some(BranchId::new(target_branch)))
    } else {
        try_flush_all_reachable_daemons(state_dir)?;
        Ok(None)
    }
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

    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let branch_id = resolve_optional_branch_filter(&state_dir, &locator, branch)?;

    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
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
    let session_id = match session {
        Some(s) => {
            validate_identity_flag("--session", &s)?;
            Some(SessionId::new(s))
        }
        None => None,
    };

    let mut ids = Vec::with_capacity(claim_ids.len());
    for raw in &claim_ids {
        ids.push(parse_claim_id(raw)?);
    }

    let (state_dir, _meta) = resolve_workspace(&locator)?;
    let branch_id = resolve_optional_branch_filter(&state_dir, &locator, branch)?;

    let mut db = MetaDb::open(state_dir.join("meta.db"))?;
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
    use super::*;

    #[test]
    fn parse_claim_kind_accepts_pascal_case_and_aliases() {
        assert_eq!(parse_claim_kind("Summary").unwrap(), ClaimKind::Summary);
        assert_eq!(parse_claim_kind("summary").unwrap(), ClaimKind::Summary);
        assert_eq!(
            parse_claim_kind("RiskAnalysis").unwrap(),
            ClaimKind::RiskAnalysis
        );
        assert_eq!(
            parse_claim_kind("risk-analysis").unwrap(),
            ClaimKind::RiskAnalysis
        );
        assert_eq!(
            parse_claim_kind("risk_analysis").unwrap(),
            ClaimKind::RiskAnalysis
        );
        assert_eq!(
            parse_claim_kind("TestResult").unwrap(),
            ClaimKind::TestResult
        );
        assert_eq!(
            parse_claim_kind("test-result").unwrap(),
            ClaimKind::TestResult
        );
        assert_eq!(
            parse_claim_kind("TEST-RESULT").unwrap(),
            ClaimKind::TestResult
        );
        assert_eq!(
            parse_claim_kind("CodeReview").unwrap(),
            ClaimKind::CodeReview
        );
        assert_eq!(
            parse_claim_kind("code-review").unwrap(),
            ClaimKind::CodeReview
        );
        assert!(parse_claim_kind("unknown").is_err());
    }

    #[test]
    fn parse_claim_status_accepts_case_insensitive_variants() {
        assert_eq!(parse_claim_status("Fresh").unwrap(), ClaimStatus::Fresh);
        assert_eq!(parse_claim_status("fresh").unwrap(), ClaimStatus::Fresh);
        assert_eq!(parse_claim_status("Stale").unwrap(), ClaimStatus::Stale);
        assert_eq!(parse_claim_status("stale").unwrap(), ClaimStatus::Stale);
        assert!(parse_claim_status("pending").is_err());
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
            ContentHash, EvidenceSource, FileKind, FileState, InodeId, OpKind, ToolContext,
            TrustLevel, WorkspaceEvent,
        };
        use epochfs_core::wal_meta::Journal;
        use epochfs_core::workspace::write_workspace_json;

        let dir = std::env::temp_dir().join(format!("epochfs_claim_cli_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let lower = dir.join("lower");
        let state = dir.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("a.txt"), b"v1").unwrap();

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
        write_workspace_json(&state, "demo-clm", &lower).unwrap();

        let locator = WorkspaceLocator {
            state_dir: Some(state.clone()),
            ..Default::default()
        };

        // 0 claims matched -> error (maps to exit 1 in main).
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

        // Add Fresh claim -> exit 0.
        let add_code = run_claim(ClaimCommand::Add {
            locator: locator.clone(),
            branch: None,
            session: "agy-s1".to_string(),
            actor: Some("agent:antigravity".to_string()),
            kind: ClaimKind::TestResult,
            summary: "pass".to_string(),
            paths: vec!["./a.txt".to_string()],
            json: true,
        })
        .unwrap();
        assert_eq!(add_code, 0);

        // Verify Fresh -> exit 0.
        let verify_fresh = run_claim(ClaimCommand::Verify {
            locator: locator.clone(),
            branch: None,
            session: Some("agy-s1".to_string()),
            claim_ids: vec!["clm-1".to_string()],
            json: true,
        })
        .unwrap();
        assert_eq!(verify_fresh, 0);

        // Unread path refused.
        assert!(
            run_claim(ClaimCommand::Add {
                locator: locator.clone(),
                branch: None,
                session: "agy-s1".to_string(),
                actor: None,
                kind: ClaimKind::Summary,
                summary: "unread".to_string(),
                paths: vec!["unread.txt".to_string()],
                json: false,
            })
            .is_err()
        );

        // Mutate a.txt via journal commit -> clm-1 becomes Stale.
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

        // List Stale -> exit 0.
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

        // Verify Stale -> exit 3.
        let verify_stale = run_claim(ClaimCommand::Verify {
            locator: locator.clone(),
            branch: None,
            session: None,
            claim_ids: vec!["1".to_string()],
            json: true,
        })
        .unwrap();
        assert_eq!(verify_stale, 3);

        // Stale-at-birth claim add -> still exits 0.
        let stale_birth = run_claim(ClaimCommand::Add {
            locator,
            branch: None,
            session: "agy-s1".to_string(),
            actor: Some("agent:antigravity".to_string()),
            kind: ClaimKind::CodeReview,
            summary: "late bind".to_string(),
            paths: Vec::new(),
            json: false,
        })
        .unwrap();
        assert_eq!(stale_birth, 0);

        let _ = fs::remove_dir_all(&dir);
    }
}
