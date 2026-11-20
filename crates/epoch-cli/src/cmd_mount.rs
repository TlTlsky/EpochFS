use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use epoch_core::recovery::{
    reconcile_workspace, validate_store_against_workspace_and_mount, RecoveryReport,
    WorkspaceLayout,
};
use epoch_core::traits::EpochStorageEngine;
use epoch_core::wal_store::WalStore;
use epoch_fuse::{BackgroundSession, EpochFuseFs, LoopbackMountConfig};

use crate::cli_args::MountArgs;

/// Validates `--store` (if specified) or resolves the default workspace `.epoch` store directory.
pub(crate) fn resolve_store_dir(store: Option<&Path>) -> Result<PathBuf> {
    match store {
        Some(path) => {
            if path.exists() && !path.is_dir() {
                bail!("--store path is not a directory: {}", path.display());
            }
            Ok(path.to_path_buf())
        }
        None => Ok(std::env::current_dir()?.join(".epoch")),
    }
}

/// Installs a SIGINT/SIGTERM channel listener for blocking until daemon shutdown.
pub fn install_shutdown_channel() -> Result<Receiver<()>> {
    let (tx, rx) = mpsc::sync_channel::<()>(1);
    ctrlc::set_handler(move || {
        let _ = tx.try_send(());
    })
    .context("failed to register SIGINT/SIGTERM shutdown handler")?;
    Ok(rx)
}

/// Resolves the single effective store layout (`--store <dir>` if provided, else `<workspace>/.epoch`),
/// initializes `cas/blobs`, `cas/staging`, and `meta.sqlite` (WAL + `synchronous = FULL`),
/// and runs startup crash reconciliation against that single store directory.
pub(crate) fn init_mount_store(
    canon_workspace: &Path,
    store: Option<&Path>,
) -> Result<(WorkspaceLayout, Arc<WalStore>, RecoveryReport)> {
    if let Some(store_dir) = store {
        if store_dir.exists() && !store_dir.is_dir() {
            bail!("--store path is not a directory: {}", store_dir.display());
        }
    }

    let layout = WorkspaceLayout::init_with_store(canon_workspace, store).with_context(|| {
        format!(
            "initialize workspace store layout for '{}'",
            canon_workspace.display()
        )
    })?;

    if layout.epoch_dir == canon_workspace {
        bail!(
            "--store directory '{}' must not equal workspace backing root '{}'",
            layout.epoch_dir.display(),
            canon_workspace.display()
        );
    }

    let recovery = reconcile_workspace(&layout)
        .with_context(|| format!("reconcile workspace store '{}'", layout.epoch_dir.display()))?;
    let wal = Arc::new(
        layout
            .open_wal_store()
            .with_context(|| format!("open WalStore '{}'", layout.meta_db_path.display()))?,
    );

    Ok((layout, wal, recovery))
}

/// Initializes the unified store layout, constructs `EpochFuseFs` sharing that exact store
/// for WAL epoch resolution and VFS JSONL auditing, and spawns the FUSE mount session.
pub(crate) fn start_mounted_session(
    args: &MountArgs,
    store: Option<&Path>,
) -> Result<(
    PathBuf,
    PathBuf,
    WorkspaceLayout,
    Arc<WalStore>,
    RecoveryReport,
    BackgroundSession,
)> {
    if !args.workspace.exists() {
        bail!(
            "workspace path does not exist: {}",
            args.workspace.display()
        );
    }
    if !args.workspace.is_dir() {
        bail!(
            "workspace path is not a directory: {}",
            args.workspace.display()
        );
    }
    if !args.mountpoint.exists() {
        bail!(
            "mountpoint path does not exist: {}",
            args.mountpoint.display()
        );
    }
    if !args.mountpoint.is_dir() {
        bail!(
            "mountpoint path is not a directory: {}",
            args.mountpoint.display()
        );
    }

    let canon_workspace = args
        .workspace
        .canonicalize()
        .with_context(|| format!("canonicalize workspace '{}'", args.workspace.display()))?;
    let canon_mountpoint = args
        .mountpoint
        .canonicalize()
        .with_context(|| format!("canonicalize mountpoint '{}'", args.mountpoint.display()))?;

    let cfg = LoopbackMountConfig {
        workspace: canon_workspace.clone(),
        mountpoint: canon_mountpoint.clone(),
        allow_non_empty: args.allow_non_empty,
        ready_file: args.ready_file.clone(),
    };
    epoch_fuse::ensure_fuse_available()?;
    epoch_fuse::validate_mount_config(&cfg)?;
    validate_store_against_workspace_and_mount(&canon_workspace, Some(&canon_mountpoint), store)?;

    let (layout, wal, recovery) = init_mount_store(&canon_workspace, store)?;

    let mount_gen = wal
        .current_mount_gen()
        .context("read persisted mount_gen from WalStore")?;

    let fs = EpochFuseFs::new_with_store_dir(&canon_workspace, &layout.epoch_dir)
        .with_context(|| format!("initialize EpochFuseFs for '{}'", canon_workspace.display()))?
        .with_mount_gen(mount_gen)
        .with_wal_store(Arc::clone(&wal));

    let session = epoch_fuse::spawn_loopback_mount(&cfg, fs)?;
    Ok((
        canon_workspace,
        canon_mountpoint,
        layout,
        wal,
        recovery,
        session,
    ))
}

/// Executes `epoch mount`: initializes the effective store (`--store` or `<workspace>/.epoch`),
/// mounts FUSE, writes `ready_file`, and holds the session until `SIGINT`/`SIGTERM` (or external unmount).
pub fn execute(args: MountArgs, store: Option<&Path>) -> Result<()> {
    let shutdown_rx = install_shutdown_channel()?;
    let (canon_workspace, canon_mountpoint, layout, _wal, recovery, session) =
        start_mounted_session(&args, store)?;

    tracing::debug!(
        store_dir = %layout.epoch_dir.display(),
        meta_db = %layout.meta_db_path.display(),
        cas_dir = %layout.cas_dir.display(),
        cleaned_staging = recovery.cleaned_staging_parts,
        aborted_pending = recovery.aborted_pending_epochs,
        "initialized EpochFS WAL and CAS layout"
    );
    tracing::info!(
        workspace = %canon_workspace.display(),
        mountpoint = %canon_mountpoint.display(),
        store = %layout.epoch_dir.display(),
        foreground = args.foreground,
        conflict_policy = ?args.conflict_policy,
        filter_profile = ?args.filter_profile,
        "EpochFS FUSE mount active"
    );

    loop {
        match shutdown_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                tracing::info!("received shutdown signal; unmounting EpochFS");
                break;
            }
            Err(RecvTimeoutError::Timeout) => {
                if session.guard.is_finished() {
                    tracing::info!("FUSE session loop exited (external unmount); shutting down");
                    break;
                }
            }
        }
    }

    drop(session);
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::cli_args::{ConflictPolicyArg, FilterProfileArg};

    #[test]
    fn execute_rejects_missing_workspace_or_mountpoint() {
        let dir = tempdir().unwrap();
        let args = MountArgs {
            workspace: dir.path().join("missing_ws"),
            mountpoint: dir.path().join("missing_mnt"),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };
        assert!(start_mounted_session(&args, None).is_err());
    }

    #[test]
    fn init_mount_store_initializes_wal_and_cas() {
        let dir = tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        let (layout, wal, recovery) = init_mount_store(&ws, None).unwrap();
        assert!(layout.cas_blobs_dir.is_dir());
        assert!(layout.cas_staging_dir.is_dir());
        assert!(layout.meta_db_path.is_file());
        assert!(recovery.wal_checkpoint_ok);

        let conn = rusqlite::Connection::open(&layout.meta_db_path).unwrap();
        let journal_mode: String = conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        assert_eq!(journal_mode.to_lowercase(), "wal");
        drop(conn);

        let wal_sync: i64 = wal
            .with_connection(|c| Ok(c.pragma_query_value(None, "synchronous", |row| row.get(0))?))
            .unwrap();
        assert_eq!(wal_sync, 2);
    }

    #[test]
    fn explicit_store_mount_writes_db_and_audit_only_to_store_dir() {
        let dir = tempdir().unwrap();
        let backing = dir.path().join("backing");
        let mnt = dir.path().join("mnt");
        let store = dir.path().join("out_of_band_store");
        let ready = dir.path().join("ready.marker");
        std::fs::create_dir_all(&backing).unwrap();
        std::fs::create_dir_all(&mnt).unwrap();

        let args = MountArgs {
            workspace: backing.clone(),
            mountpoint: mnt.clone(),
            foreground: true,
            ready_file: Some(ready.clone()),
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };

        let (_canon_ws, _canon_mnt, layout, _wal, _recovery, session) =
            start_mounted_session(&args, Some(&store)).expect("mount with explicit --store");

        assert_eq!(std::fs::read_to_string(&ready).unwrap(), "ready\n");
        std::fs::write(mnt.join("hello_store.txt"), b"explicit-store-payload\n")
            .expect("write file inside mountpoint");
        assert_eq!(
            std::fs::read_to_string(mnt.join("hello_store.txt")).unwrap(),
            "explicit-store-payload\n"
        );

        drop(session);

        // Neither meta.sqlite nor m1_vfs_audit.jsonl may leak into <backing>/.epoch!
        assert!(
            !backing.join(".epoch").exists(),
            "backing/.epoch must not be created when --store is explicitly provided"
        );

        let canon_store = store.canonicalize().unwrap();
        assert_eq!(layout.epoch_dir, canon_store);
        assert!(canon_store.join("meta.sqlite").is_file());
        assert!(canon_store.join("cas/blobs").is_dir());
        assert!(canon_store.join("cas/staging").is_dir());

        let audit_path = canon_store.join("m1_vfs_audit.jsonl");
        assert!(
            audit_path.is_file(),
            "expected m1_vfs_audit.jsonl inside explicit --store directory"
        );
        let audit_raw = std::fs::read_to_string(&audit_path).unwrap();
        let records: Vec<epoch_fuse::VfsAuditRecord> = audit_raw
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("parse audit json"))
            .collect();
        assert!(
            records
                .iter()
                .any(|r| r.op == "write" && r.rel_path == "hello_store.txt"),
            "expected write audit record in <store>/m1_vfs_audit.jsonl, got: {records:?}"
        );
    }

    #[test]
    fn rejected_mount_preserves_existing_staging_files_and_never_creates_db() {
        use std::os::unix::fs::symlink;

        let dir = tempdir().unwrap();
        let backing = dir.path().join("backing");
        let store = dir.path().join("store_parent");
        let mnt_inside_store = store.join("empty_mnt");
        std::fs::create_dir_all(&backing).unwrap();
        std::fs::create_dir_all(&mnt_inside_store).unwrap();

        // Pre-populate `<store>/cas/staging/keep.part` exactly as in PR #3 review reproduction.
        let staging = store.join("cas/staging");
        std::fs::create_dir_all(&staging).unwrap();
        let staging_file = staging.join("keep.part");
        std::fs::write(&staging_file, b"do-not-delete-on-rejected-mount").unwrap();

        let args = MountArgs {
            workspace: backing.clone(),
            mountpoint: mnt_inside_store.clone(),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };

        let err = match start_mounted_session(&args, Some(&store)) {
            Ok(_) => panic!("mount must fail when --store contains mountpoint"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("must be disjoint"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            std::fs::read(&staging_file).unwrap(),
            b"do-not-delete-on-rejected-mount",
            "rejected mount must not delete pre-existing staging files"
        );
        assert!(
            !store.join("meta.sqlite").exists(),
            "rejected mount must not create meta.sqlite"
        );

        // Also test symlinked + non-existent leaf path inside mountpoint.
        let ext_mnt = dir.path().join("standalone_mnt");
        std::fs::create_dir_all(&ext_mnt).unwrap();
        let sym_to_mnt = dir.path().join("mnt_alias");
        symlink(&ext_mnt, &sym_to_mnt).unwrap();
        let missing_sub_store = sym_to_mnt.join("new_store/leaf");

        let args2 = MountArgs {
            workspace: backing,
            mountpoint: ext_mnt.clone(),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };
        assert!(start_mounted_session(&args2, Some(&missing_sub_store)).is_err());
        assert!(
            !ext_mnt.join("new_store").exists(),
            "rejected mount must not create directories inside mountpoint"
        );
    }

    #[test]
    fn custom_store_inside_backing_direct_or_symlink_is_rejected_while_default_dot_epoch_stays_hidden(
    ) {
        use std::os::unix::fs::symlink;

        let dir = tempdir().unwrap();
        let backing = dir.path().join("backing");
        let mnt = dir.path().join("mnt");
        std::fs::create_dir_all(&backing).unwrap();
        std::fs::create_dir_all(&mnt).unwrap();

        let base_args = MountArgs {
            workspace: backing.clone(),
            mountpoint: mnt.clone(),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };

        // 1. Direct `--store <backing>/state` (both non-existent and pre-existing with sentinel) -> rejected!
        let direct_in_backing = backing.join("state");
        assert!(start_mounted_session(&base_args, Some(&direct_in_backing)).is_err());
        assert!(!direct_in_backing.exists());

        std::fs::create_dir_all(direct_in_backing.join("cas/staging")).unwrap();
        let sentinel = direct_in_backing.join("cas/staging/user_file.txt");
        std::fs::write(&sentinel, b"keep").unwrap();
        assert!(start_mounted_session(&base_args, Some(&direct_in_backing)).is_err());
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"keep");
        assert!(!direct_in_backing.join("meta.sqlite").exists());
        std::fs::remove_dir_all(&direct_in_backing).unwrap();

        // 2. External symlink `--store <tmp>/sym_state` -> `<backing>/state` -> rejected!
        let sym_into_backing = dir.path().join("sym_state");
        symlink(backing.join("state_via_sym"), &sym_into_backing).unwrap();
        assert!(start_mounted_session(&base_args, Some(&sym_into_backing)).is_err());
        assert!(!backing.join("state_via_sym").exists());

        // 3. Symlink inside backing `--store <backing>/visible_link` -> `<tmp>/ext_store` -> rejected!
        let ext_target = dir.path().join("ext_target");
        std::fs::create_dir_all(&ext_target).unwrap();
        let visible_link = backing.join("visible_link");
        symlink(&ext_target, &visible_link).unwrap();
        assert!(start_mounted_session(&base_args, Some(&visible_link)).is_err());
        assert!(!ext_target.join("meta.sqlite").exists());
        std::fs::remove_file(&visible_link).unwrap();

        // 4. Default store (`None` -> `<backing>/.epoch`) succeeds and stays hidden from user mount view!
        std::fs::write(backing.join("README.md"), b"ok\n").unwrap();
        let (_ws, _mnt, layout, _wal, _rec, session) =
            start_mounted_session(&base_args, None).expect("default .epoch mount must succeed");
        assert_eq!(
            layout.epoch_dir,
            backing.canonicalize().unwrap().join(".epoch")
        );
        assert!(layout.meta_db_path.is_file());

        let visible_names: Vec<String> = std::fs::read_dir(&mnt)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(visible_names, vec!["README.md".to_string()]);
        assert!(std::fs::metadata(mnt.join(".epoch")).is_err());

        drop(session);
    }

    #[test]
    fn parent_workspace_root_store_with_backing_main_mounts_cleanly_and_rejects_internal_subpath_overlap(
    ) {
        let dir = tempdir().unwrap();
        let ws_root = dir.path().join("ws_uuid_layout");
        let backing_main = ws_root.join("backing/main");
        let mnt = dir.path().join("independent_mnt");
        std::fs::create_dir_all(&backing_main).unwrap();
        std::fs::create_dir_all(&mnt).unwrap();

        // First verify genuine conflict (`workspace = <ws_root>/cas`) fails BEFORE touching staging or creating DB!
        let cas_dir = ws_root.join("cas");
        let cas_staging = cas_dir.join("staging");
        std::fs::create_dir_all(&cas_staging).unwrap();
        let keep_part = cas_staging.join("keep_conflict.part");
        std::fs::write(&keep_part, b"must-remain-intact").unwrap();

        let conflict_args = MountArgs {
            workspace: cas_dir,
            mountpoint: mnt.clone(),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };
        assert!(
            start_mounted_session(&conflict_args, Some(&ws_root)).is_err(),
            "using <store>/cas as backing workspace must be rejected pre-flight"
        );
        assert_eq!(std::fs::read(&keep_part).unwrap(), b"must-remain-intact");
        assert!(!ws_root.join("meta.sqlite").exists());
        std::fs::remove_file(&keep_part).unwrap();

        // Now verify the documented README §1.3 / docs/02 §1 layout (`--store <ws_root>`, `backing/main/`, independent `mnt`)!
        let valid_args = MountArgs {
            workspace: backing_main.clone(),
            mountpoint: mnt.clone(),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };

        let (_canon_ws, _canon_mnt, layout, _wal, _rec, session) =
            start_mounted_session(&valid_args, Some(&ws_root))
                .expect("documented --store <ws_root> with backing/main/ must mount cleanly");

        std::fs::write(mnt.join("src_file.rs"), b"pub fn ok() -> bool { true }\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(mnt.join("src_file.rs")).unwrap(),
            "pub fn ok() -> bool { true }\n"
        );

        // Internal store artifacts (`meta.sqlite`, `cas`, `m1_vfs_audit.jsonl`) MUST NOT appear in mounted view!
        let visible_entries: Vec<String> = std::fs::read_dir(&mnt)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(visible_entries, vec!["src_file.rs".to_string()]);
        assert!(std::fs::metadata(mnt.join("meta.sqlite")).is_err());
        assert!(std::fs::metadata(mnt.join("cas")).is_err());
        assert!(std::fs::metadata(mnt.join("m1_vfs_audit.jsonl")).is_err());

        drop(session);

        assert!(!backing_main.join(".epoch").exists());
        let canon_store = ws_root.canonicalize().unwrap();
        assert_eq!(layout.epoch_dir, canon_store);
        assert!(canon_store.join("meta.sqlite").is_file());
        assert!(canon_store.join("m1_vfs_audit.jsonl").is_file());
    }

    #[test]
    fn internal_store_subpaths_traversing_workspace_or_mountpoint_symlinks_are_rejected_before_cleanup(
    ) {
        use std::os::unix::fs::symlink;

        let dir = tempdir().unwrap();
        let ws_root = dir.path().join("ws_parent_store");
        let backing_main = ws_root.join("backing/main");
        let mnt = dir.path().join("mnt");
        let ext_victim = dir.path().join("external_victim_dir");
        std::fs::create_dir_all(&backing_main).unwrap();
        std::fs::create_dir_all(&mnt).unwrap();
        std::fs::create_dir_all(&ext_victim).unwrap();
        std::fs::create_dir_all(ws_root.join("cas")).unwrap();

        let victim_file = ext_victim.join("ordinary_file.txt");
        std::fs::write(&victim_file, b"must-not-be-deleted-by-reconcile").unwrap();

        // Case 1: `<ws_root>/cas/staging` -> `<backing_main>/hop` -> `<ext_victim>`.
        let ws_hop = backing_main.join("hop_to_ext");
        symlink(&ext_victim, &ws_hop).unwrap();
        symlink(&ws_hop, ws_root.join("cas/staging")).unwrap();

        let args_ws_hop = MountArgs {
            workspace: backing_main.clone(),
            mountpoint: mnt.clone(),
            foreground: true,
            ready_file: None,
            allow_non_empty: false,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };
        assert!(
            start_mounted_session(&args_ws_hop, Some(&ws_root)).is_err(),
            "internal cas/staging symlink traversing workspace must fail pre-flight"
        );
        assert_eq!(
            std::fs::read(&victim_file).unwrap(),
            b"must-not-be-deleted-by-reconcile"
        );
        assert!(!ws_root.join("meta.sqlite").exists());

        std::fs::remove_file(ws_root.join("cas/staging")).unwrap();
        std::fs::remove_file(&ws_hop).unwrap();

        // Case 2: `<ws_root>/cas/staging` -> `<mnt>/hop` -> `<ext_victim>` (with allow_non_empty).
        let mnt_hop = mnt.join("hop_to_ext");
        symlink(&ext_victim, &mnt_hop).unwrap();
        symlink(&mnt_hop, ws_root.join("cas/staging")).unwrap();

        let args_mnt_hop = MountArgs {
            workspace: backing_main.clone(),
            mountpoint: mnt.clone(),
            foreground: true,
            ready_file: None,
            allow_non_empty: true,
            conflict_policy: ConflictPolicyArg::AuditedLww,
            filter_profile: FilterProfileArg::Full,
        };
        assert!(
            start_mounted_session(&args_mnt_hop, Some(&ws_root)).is_err(),
            "internal cas/staging symlink traversing mountpoint must fail pre-flight"
        );
        assert_eq!(
            std::fs::read(&victim_file).unwrap(),
            b"must-not-be-deleted-by-reconcile"
        );
        assert!(!ws_root.join("meta.sqlite").exists());

        std::fs::remove_file(ws_root.join("cas/staging")).unwrap();
        std::fs::remove_file(&mnt_hop).unwrap();

        // Case 3: Clean parent store layout still mounts cleanly once bad symlink hops are absent.
        let (_ws, _mnt, layout, _wal, _rec, session) =
            start_mounted_session(&args_ws_hop, Some(&ws_root))
                .expect("clean parent store layout must still mount");
        assert!(layout.meta_db_path.is_file());
        drop(session);
        assert_eq!(
            std::fs::read(&victim_file).unwrap(),
            b"must-not-be-deleted-by-reconcile"
        );
    }
}
