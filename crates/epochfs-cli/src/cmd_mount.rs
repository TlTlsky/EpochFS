use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use epochfs_core::AttributionProbe;
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{ActorId, BranchId, SessionId};
use epochfs_core::wal_meta::Journal;
use epochfs_linux::fuse_fs::InterceptConfig;
use epochfs_linux::mount::{
    MultiViewCallbacks, run_mount_multiview, unmount, validate_lower_dir, validate_mount_paths,
    validate_state_dir_placement,
};
use epochfs_linux::proc_probe::{LinuxAttributionProbe, ViewKind, ViewRegistration};

use crate::cmd_workspace::{discover_state_dir, load_workspace_json, verify_workspace_lower};

fn validate_identity_flag(flag: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{flag} must not be empty");
    }
    if value.chars().any(char::is_control) {
        bail!("{flag} must not contain control characters");
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn run_mount(
    lower: PathBuf,
    mountpoint: PathBuf,
    state_dir: Option<PathBuf>,
    ready_file: Option<PathBuf>,
    coalesce_ms: u64,
    branch: String,
    actor: Option<String>,
    session: Option<String>,
) -> Result<()> {
    if branch.trim().is_empty() {
        bail!("--branch must not be empty");
    }
    let (primary_kind, default_actor, default_session) = match (actor, session) {
        (Some(a), Some(s)) => {
            validate_identity_flag("--actor", &a)?;
            validate_identity_flag("--session", &s)?;
            (
                ViewKind::IsolatedSession,
                ActorId::new(a),
                SessionId::new(s),
            )
        }
        (None, None) => (
            ViewKind::PrimaryShared,
            ActorId::new("user:local"),
            SessionId::new("local"),
        ),
        _ => bail!("--actor and --session must be provided together"),
    };

    let canon_lower = validate_lower_dir(&lower)?;
    let state_dir = match state_dir {
        Some(dir) => dir,
        None => discover_state_dir(&canon_lower)?,
    };
    let (canon_lower, canon_mnt) = validate_mount_paths(&canon_lower, &mountpoint)?;
    let state_dir = validate_state_dir_placement(&state_dir, &canon_lower, Some(&canon_mnt))?;
    let meta = load_workspace_json(&state_dir)?;
    let ws_id = verify_workspace_lower(&meta, &canon_lower)?;

    let (mut journal, report) = Journal::open(&state_dir)?;
    let cas = CasStore::open(&state_dir, CasConfig::default())?;
    let router = PathRouter::load(&canon_lower)?;
    let branch_id = BranchId::new(branch);
    let seeded = journal.ensure_baseline_seeded(&canon_lower, &cas, &router, &branch_id)?;

    let probe = Arc::new(LinuxAttributionProbe::with_default_runtime()?);
    probe.register_view(ViewRegistration {
        view_id: "primary".to_string(),
        mount_point: canon_mnt.clone(),
        kind: primary_kind,
        default_actor,
        default_session,
    });

    let probe_on_reg = Arc::clone(&probe);
    let probe_on_unreg = Arc::clone(&probe);
    let callbacks = MultiViewCallbacks {
        on_register_view: Box::new(move |info| {
            probe_on_reg.register_view(ViewRegistration {
                view_id: info.view_id.clone(),
                mount_point: info.mountpoint.clone(),
                kind: ViewKind::IsolatedSession,
                default_actor: info.actor_id.clone(),
                default_session: info.session_id.clone(),
            });
        }),
        on_unregister_view: Box::new(move |view_id| {
            probe_on_unreg.unregister_view(view_id);
        }),
    };

    eprintln!(
        "epochfs: wal frames={}, valid_len={}, replayed_txs={}, torn_tail_repaired={}, incomplete_txs={}, invalid_txs={}, seeded_entries={}, coalesce_ms={}, branch={}",
        report.wal_frames,
        report.wal_valid_len,
        report.replayed_txs,
        report.torn_tail_repaired,
        report.incomplete_txs.len(),
        report.invalid_txs.len(),
        seeded,
        coalesce_ms,
        branch_id
    );

    let cfg = InterceptConfig {
        state_dir,
        branch_id,
        coalesce_window: Duration::from_millis(coalesce_ms),
    };
    let probe_dyn: Arc<dyn AttributionProbe> = probe;
    run_mount_multiview(
        &canon_lower,
        &canon_mnt,
        &ws_id,
        ready_file.as_deref(),
        journal,
        cas,
        cfg,
        probe_dyn,
        callbacks,
    )?;
    Ok(())
}

pub fn run_unmount(mountpoint: PathBuf) -> Result<()> {
    unmount(&mountpoint)?;
    Ok(())
}
