use std::fs;
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Subcommand;
use epochfs_core::model::BranchId;
use epochfs_core::readset::{
    HandoffBundle, HandoffExportRequest, HandoffVerdict, export_handoff, verify_handoff,
};
use epochfs_core::version::validate_checkpoint_name;
use epochfs_core::wal_meta::MetaDb;
use serde_json::json;

use crate::cmd_workspace::{
    WorkspaceLocator, resolve_required_session, resolve_workspace, try_flush_branch_daemon,
    validate_ws_name, write_output_file_atomic,
};
use crate::output::{print_handoff_export_summary, print_handoff_verify_report};

#[derive(Debug, Subcommand)]
pub enum HandoffCommand {
    /// Export a self-contained cross-agent handoff bundle
    Export {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        /// Session ID to export (falls back to EPOCHFS_SESSION)
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        checkpoint: Option<String>,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Verify a handoff bundle against the current workspace state.
    ///
    /// Use --branch first, then the active branch found via --mount or the current
    /// directory, then the bundle's source branch when offline.
    Verify {
        #[command(flatten)]
        locator: WorkspaceLocator,
        /// Branch to verify against (defaults to the mounted branch, else the bundle's own)
        #[arg(long)]
        branch: Option<String>,
        #[arg(value_name = "BUNDLE")]
        bundle: PathBuf,
        #[arg(long)]
        strict_tree: bool,
        #[arg(long)]
        json: bool,
    },
}

pub fn run_handoff(cmd: HandoffCommand) -> Result<u8> {
    match cmd {
        HandoffCommand::Export {
            locator,
            branch,
            session,
            checkpoint,
            out,
            json: json_out,
        } => run_handoff_export(locator, branch, session, checkpoint, out, json_out),
        HandoffCommand::Verify {
            locator,
            branch,
            bundle,
            strict_tree,
            json: json_out,
        } => run_handoff_verify(locator, branch, bundle, strict_tree, json_out),
    }
}

fn verdict_exit_code(verdict: HandoffVerdict) -> u8 {
    match verdict {
        HandoffVerdict::Accept => 0,
        HandoffVerdict::Reject => 3,
    }
}

fn run_handoff_export(
    locator: WorkspaceLocator,
    branch: Option<String>,
    session: Option<String>,
    checkpoint: Option<String>,
    out: Option<PathBuf>,
    json_out: bool,
) -> Result<u8> {
    let session_id = resolve_required_session(session)?;
    if let Some(ref cp) = checkpoint {
        validate_checkpoint_name(cp)?;
    }

    let ws = resolve_workspace(&locator)?;
    let target_branch = ws.target_branch(branch)?;
    try_flush_branch_daemon(&ws.state_dir, &target_branch)?;

    let mut db = MetaDb::open(ws.state_dir.join("meta.db"))?;
    let bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: ws.meta.ws_id,
            branch_id: BranchId::new(&target_branch),
            session_id,
            checkpoint,
        },
    )?;

    let serialized = serde_json::to_string_pretty(&bundle)?;

    match out {
        None => {
            let _ = json_out;
            println!("{serialized}");
        }
        Some(out_path) => {
            let mut bytes = serialized.into_bytes();
            bytes.push(b'\n');
            write_output_file_atomic(&out_path, &bytes, true)?;

            if json_out {
                let summary = json!({
                    "out": out_path.to_string_lossy(),
                    "bundle_digest": bundle.bundle_digest,
                    "claims": bundle.claims.len(),
                    "readset": bundle.readset.len(),
                    "excluded_stale_claims": bundle.excluded_stale_claims,
                    "export_warnings": bundle.export_warnings,
                });
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                print_handoff_export_summary(&out_path, &bundle);
            }
        }
    }

    Ok(0)
}

fn run_handoff_verify(
    locator: WorkspaceLocator,
    branch: Option<String>,
    bundle_path: PathBuf,
    strict_tree: bool,
    json_out: bool,
) -> Result<u8> {
    let ws = resolve_workspace(&locator)?;

    let raw = fs::read(&bundle_path)
        .with_context(|| format!("failed to read handoff bundle '{}'", bundle_path.display()))?;
    let bundle: HandoffBundle = serde_json::from_slice(&raw)
        .with_context(|| format!("failed to parse handoff bundle '{}'", bundle_path.display()))?;

    let branch_override = match branch {
        Some(b) => {
            validate_ws_name(&b)?;
            try_flush_branch_daemon(&ws.state_dir, &b)?;
            Some(BranchId::new(b))
        }
        // A mounted view is what the receiver works on, so it wins over the bundle's branch.
        None if ws.mount.is_some() => {
            let mounted = ws.target_branch(None)?;
            try_flush_branch_daemon(&ws.state_dir, &mounted)?;
            Some(BranchId::new(mounted))
        }
        None => {
            if validate_ws_name(bundle.branch_id.as_str()).is_ok() {
                try_flush_branch_daemon(&ws.state_dir, bundle.branch_id.as_str())?;
            }
            None
        }
    };

    let db = MetaDb::open_read_only(ws.state_dir.join("meta.db"))?;
    let report = verify_handoff(
        &db,
        &bundle,
        branch_override.as_ref(),
        &ws.meta.ws_id,
        strict_tree,
    )?;

    // The bundle comes from another agent. Do not print untrusted terminal control characters.
    if report.branch_id != bundle.branch_id
        && validate_ws_name(bundle.branch_id.as_str()).is_ok()
        && validate_ws_name(report.branch_id.as_str()).is_ok()
    {
        let notice = localized!(
            format,
            "note: cross-branch verification: bundle source branch '{}' verified against target branch '{}'",
            "提示：跨分支核验：交接包来源分支“{}”正在按目标分支“{}”进行核验",
            bundle.branch_id,
            report.branch_id
        );
        if json_out {
            eprintln!("{notice}");
        } else {
            println!("{notice}");
        }
    }
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_handoff_verify_report(&report);
    }

    Ok(verdict_exit_code(report.verdict))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verdict_exit_code_maps_accept_to_0_and_reject_to_3() {
        assert_eq!(verdict_exit_code(HandoffVerdict::Accept), 0);
        assert_eq!(verdict_exit_code(HandoffVerdict::Reject), 3);
    }

    #[test]
    fn write_output_file_atomic_sets_0600_and_refuses_symlinks() {
        let dir = std::env::temp_dir().join(format!("epochfs_handoff_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let target = dir.join("nested/bundle.json");
        write_output_file_atomic(&target, b"{\"ok\":true}\n", true).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"ok\":true}\n");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        write_output_file_atomic(&target, b"{\"ok\":2}\n", true).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"ok\":2}\n");

        #[cfg(unix)]
        {
            let link = dir.join("link.json");
            std::os::unix::fs::symlink(&target, &link).unwrap();
            assert!(write_output_file_atomic(&link, b"{}", true).is_err());
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn offline_handoff_export_and_verify_returns_0_then_3_on_tamper_or_change() {
        use epochfs_core::cas::{CasConfig, CasStore};
        use epochfs_core::coalesce::PathRouter;
        use epochfs_core::model::{ActorId, ContentHash, RelPath, SessionId};
        use epochfs_core::readset::{ClaimKind, RegisterClaim, register_claim};
        use epochfs_core::wal_meta::Journal;
        use epochfs_core::workspace::write_workspace_json;

        let dir = std::env::temp_dir().join(format!("epochfs_handoff_cli_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let lower = dir.join("lower");
        let state = dir.join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("a.txt"), b"hello").unwrap();

        let (mut journal, _) = Journal::open(&state).unwrap();
        let cas = CasStore::open(&state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap();
        journal
            .db()
            .upsert_readset_entry(
                &SessionId::new("agy-s1"),
                &branch,
                &RelPath::new("a.txt").unwrap(),
                &ContentHash::of(b"hello"),
                1,
                100,
            )
            .unwrap();
        write_workspace_json(&state, "demo-ho", &lower).unwrap();
        drop(journal);

        let mut db = MetaDb::open(state.join("meta.db")).unwrap();
        register_claim(
            &mut db,
            RegisterClaim {
                branch_id: branch,
                session_id: SessionId::new("agy-s1"),
                actor_id: Some(ActorId::new("agent:antigravity")),
                kind: ClaimKind::Summary,
                summary: "read a.txt".to_string(),
                paths: None,
            },
        )
        .unwrap();
        drop(db);

        let locator = WorkspaceLocator {
            state_dir: Some(state),
            ..Default::default()
        };
        let bundle_path = dir.join("out/handoff.json");

        assert_eq!(
            run_handoff(HandoffCommand::Export {
                locator: locator.clone(),
                branch: None,
                session: Some("agy-s1".to_string()),
                checkpoint: None,
                out: Some(bundle_path.clone()),
                json: true,
            })
            .unwrap(),
            0
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&bundle_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        assert_eq!(
            run_handoff(HandoffCommand::Export {
                locator: locator.clone(),
                branch: None,
                session: Some("agy-s1".to_string()),
                checkpoint: None,
                out: None,
                json: false,
            })
            .unwrap(),
            0
        );

        assert_eq!(
            run_handoff(HandoffCommand::Verify {
                locator: locator.clone(),
                branch: None,
                bundle: bundle_path.clone(),
                strict_tree: false,
                json: true,
            })
            .unwrap(),
            0
        );

        let tampered_path = dir.join("out/tampered.json");
        let raw = fs::read_to_string(&bundle_path).unwrap();
        fs::write(&tampered_path, raw.replace("read a.txt", "forged summary")).unwrap();
        assert_eq!(
            run_handoff(HandoffCommand::Verify {
                locator: locator.clone(),
                branch: None,
                bundle: tampered_path,
                strict_tree: false,
                json: true,
            })
            .unwrap(),
            3
        );

        let bad_path = dir.join("out/bad.json");
        fs::write(&bad_path, b"not json").unwrap();
        assert!(
            run_handoff(HandoffCommand::Verify {
                locator,
                branch: None,
                bundle: bad_path,
                strict_tree: false,
                json: false,
            })
            .is_err()
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
