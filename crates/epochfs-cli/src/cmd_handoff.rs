use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use clap::Subcommand;
use epochfs_core::model::BranchId;
use epochfs_core::model::SessionId;
use epochfs_core::readset::{
    HandoffBundle, HandoffExportRequest, HandoffVerdict, export_handoff, verify_handoff,
};
use epochfs_core::version::validate_checkpoint_name;
use epochfs_core::wal_meta::MetaDb;
use serde_json::{Value, json};

use crate::cmd_workspace::{
    WorkspaceLocator, detect_mounted_branch, resolve_target_branch, resolve_workspace,
    try_flush_branch_daemon, validate_identity_flag, validate_ws_name,
};
use crate::output::{print_handoff_export_summary, print_handoff_verify_report};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Subcommand)]
pub enum HandoffCommand {
    /// Export a self-contained cross-agent handoff bundle
    Export {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        session: String,
        #[arg(long)]
        checkpoint: Option<String>,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Verify a handoff bundle against the current workspace state
    Verify {
        #[command(flatten)]
        locator: WorkspaceLocator,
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

fn workspace_id_from_meta(meta: &Value) -> Result<String> {
    let ws_id = meta
        .get("ws_id")
        .and_then(Value::as_str)
        .context("workspace.json missing ws_id")?
        .to_string();
    validate_ws_name(&ws_id)?;
    Ok(ws_id)
}

fn verdict_exit_code(verdict: HandoffVerdict) -> u8 {
    match verdict {
        HandoffVerdict::Accept => 0,
        HandoffVerdict::Reject => 3,
    }
}

fn write_bundle_atomic_0600(out_path: &Path, bytes: &[u8]) -> Result<()> {
    match fs::symlink_metadata(out_path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            bail!(
                "refusing to write handoff bundle through symlink '{}'",
                out_path.display()
            );
        }
        Ok(meta) if meta.is_dir() => {
            bail!(
                "handoff output path '{}' is a directory",
                out_path.display()
            );
        }
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }

    let parent = out_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.exists() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory '{}'", parent.display()))?;
    }

    let file_name = out_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("handoff.json");
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .with_context(|| format!("failed to create temp file '{}'", tmp_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, out_path).with_context(|| {
            format!(
                "failed to rename '{}' to '{}'",
                tmp_path.display(),
                out_path.display()
            )
        })?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

fn run_handoff_export(
    locator: WorkspaceLocator,
    branch: Option<String>,
    session: String,
    checkpoint: Option<String>,
    out: Option<PathBuf>,
    json_out: bool,
) -> Result<u8> {
    validate_identity_flag("--session", &session)?;
    if let Some(ref cp) = checkpoint {
        validate_checkpoint_name(cp)?;
    }

    let (state_dir, meta) = resolve_workspace(&locator)?;
    let workspace_id = workspace_id_from_meta(&meta)?;
    let target_branch = resolve_target_branch(&state_dir, &locator, branch)?;
    try_flush_branch_daemon(&state_dir, &target_branch)?;

    let mut db = MetaDb::open(state_dir.join("meta.db"))?;
    let bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id,
            branch_id: BranchId::new(&target_branch),
            session_id: SessionId::new(session),
            checkpoint,
        },
    )?;

    // Day 9: redact
    let serialized = serde_json::to_string_pretty(&bundle)?;

    match out {
        None => {
            let _ = json_out;
            println!("{serialized}");
        }
        Some(out_path) => {
            let mut bytes = serialized.into_bytes();
            bytes.push(b'\n');
            write_bundle_atomic_0600(&out_path, &bytes)?;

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
    let (state_dir, meta) = resolve_workspace(&locator)?;
    let workspace_id = workspace_id_from_meta(&meta)?;

    let raw = fs::read(&bundle_path)
        .with_context(|| format!("failed to read handoff bundle '{}'", bundle_path.display()))?;
    let bundle: HandoffBundle = serde_json::from_slice(&raw)
        .with_context(|| format!("failed to parse handoff bundle '{}'", bundle_path.display()))?;

    let branch_override = match branch {
        Some(b) => {
            validate_ws_name(&b)?;
            try_flush_branch_daemon(&state_dir, &b)?;
            Some(BranchId::new(b))
        }
        None => {
            if validate_ws_name(bundle.branch_id.as_str()).is_ok() {
                try_flush_branch_daemon(&state_dir, bundle.branch_id.as_str())?;
            }
            if let Some(ref mnt) = locator.mount
                && let Some(mounted) = detect_mounted_branch(&state_dir, mnt)
                && mounted != bundle.branch_id.as_str()
                && validate_ws_name(&mounted).is_ok()
            {
                try_flush_branch_daemon(&state_dir, &mounted)?;
            }
            None
        }
    };

    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
    let report = verify_handoff(
        &db,
        &bundle,
        branch_override.as_ref(),
        &workspace_id,
        strict_tree,
    )?;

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
    fn write_bundle_atomic_sets_0600_and_refuses_symlinks() {
        let dir = std::env::temp_dir().join(format!("epochfs_handoff_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let target = dir.join("nested/bundle.json");
        write_bundle_atomic_0600(&target, b"{\"ok\":true}\n").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"ok\":true}\n");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Overwrite works atomically too.
        write_bundle_atomic_0600(&target, b"{\"ok\":2}\n").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"ok\":2}\n");

        #[cfg(unix)]
        {
            let link = dir.join("link.json");
            std::os::unix::fs::symlink(&target, &link).unwrap();
            assert!(write_bundle_atomic_0600(&link, b"{}").is_err());
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn offline_handoff_export_and_verify_returns_0_then_3_on_tamper_or_change() {
        use epochfs_core::cas::{CasConfig, CasStore};
        use epochfs_core::coalesce::PathRouter;
        use epochfs_core::model::{ActorId, ContentHash, RelPath};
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

        // Export with --out and --json -> exit 0, mode 0600.
        assert_eq!(
            run_handoff(HandoffCommand::Export {
                locator: locator.clone(),
                branch: None,
                session: "agy-s1".to_string(),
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

        // Export without --out -> exit 0.
        assert_eq!(
            run_handoff(HandoffCommand::Export {
                locator: locator.clone(),
                branch: None,
                session: "agy-s1".to_string(),
                checkpoint: None,
                out: None,
                json: false,
            })
            .unwrap(),
            0
        );

        // Verify valid bundle -> exit 0.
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

        // Tamper summary inside bundle -> exit 3 (Reject).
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

        // Invalid JSON bundle -> error (exit 1 in main).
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
