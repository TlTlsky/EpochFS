use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use clap::Args;
use epochfs_core::cas::{CasConfig, CasStore, DEFAULT_LARGE_FILE_THRESHOLD};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::ensure_private_dir;
use epochfs_core::model::{ActorId, BranchId, EpochError, RelPath, SessionId, TrustLevel};
use epochfs_core::runtime::{
    ActiveViewInfo, DaemonRequest, DaemonResponse, parse_epochfs_mountinfo,
};
use epochfs_core::security_gc::{
    policy::active_sensitive_rules_or_default, redact::RULE_NAMES as REDACTION_RULE_NAMES,
};
use epochfs_core::wal_meta::recovery::LowerSyncReport;
use epochfs_core::wal_meta::{Journal, JournalStatus, open_and_recover_branch_for_mount};
use epochfs_core::workspace as ws_core;
#[cfg(not(target_os = "linux"))]
use epochfs_core::workspace::validate_lower_dir_basic;
pub use epochfs_core::workspace::{
    WorkspaceMeta, load_workspace_meta, validate_ws_name, verify_workspace_lower,
};
use epochfs_core::workspace::{
    default_state_dir_in, default_ws_id, derive_state_dir_aliases, discover_state_dir_in,
    register_workspace_in, resolve_init_ws_id, state_base_dir, validate_state_dir_placement,
    verify_reinit_ws_name, write_workspace_json,
};
#[cfg(target_os = "linux")]
pub use epochfs_core::workspace::{discover_state_dir, register_workspace};
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{
    daemon_socket_for_branch, discover_mounted_branch_for_mountpoint, query_daemon_views,
    send_branch_daemon_request, validate_lower_dir,
};
use serde_json::{Value, json};

use crate::output::{SecurityStateDirReport, SecurityStatusReport, print_security_status};

static TMP_FILE_SEQ: AtomicU64 = AtomicU64::new(1);

pub const SHARED_MOUNT_PID_NOTE: &str = "Per-session isolated mount views (`epochfs view create`) provide kernel VFS entry-level L3 session isolation (MountView). On a single shared mountpoint, multiple sessions sharing one daemon PID (e.g. Antigravity `language_server`, Cursor, Windsurf, or VS Code extension hosts) are honestly attributed to process/tool level (e.g. `agent:antigravity`, L2 ProcLineage) without fabricating per-session IDs.";

/// Unified four-way mutually exclusive workspace locator (auto-discovers from env/CWD when omitted).
#[derive(Debug, Clone, Default, Args)]
#[group(id = "workspace_locator", required = false, multiple = false)]
pub struct WorkspaceLocator {
    /// Locate workspace by backing lower directory
    #[arg(long)]
    pub lower: Option<PathBuf>,

    /// Locate workspace by explicit state directory
    #[arg(long)]
    pub state_dir: Option<PathBuf>,

    /// Locate workspace by workspace ID or name under $XDG_STATE_HOME/epochfs/workspaces/<ws>
    #[arg(long)]
    pub workspace: Option<String>,

    /// Locate workspace by active FUSE mountpoint
    #[arg(long)]
    pub mount: Option<PathBuf>,
}

/// Resolved workspace state directory, typed metadata, and active mountpoint (if located via mount).
#[derive(Debug, Clone)]
pub struct ResolvedWorkspace {
    pub state_dir: PathBuf,
    pub meta: WorkspaceMeta,
    pub mount: Option<PathBuf>,
}

impl ResolvedWorkspace {
    pub fn work_dir(&self, branch: &str) -> Result<PathBuf> {
        branch_work_dir(&self.state_dir, &self.meta, branch)
    }

    pub fn target_branch(&self, branch: Option<String>) -> Result<String> {
        if let Some(b) = branch {
            validate_ws_name(&b)?;
            return Ok(b);
        }
        let Some(ref mnt) = self.mount else {
            return Ok("main".to_string());
        };
        if let Some(detected) = detect_mounted_branch(&self.state_dir, mnt) {
            return Ok(detected);
        }
        // Only a live daemon knows which branch a mountpoint shows. Assuming `main` here would run
        // the command against the wrong files.
        if !list_fork_branches(&self.state_dir)?.is_empty() {
            bail!(
                "no running daemon answers for mountpoint '{}', so its branch is unknown; pass --branch",
                mnt.display()
            );
        }
        Ok("main".to_string())
    }

    /// Resolves an optional branch filter and flushes the relevant live daemon(s) beforehand.
    ///
    /// When `filter_on_main_mount` is `false` (used by `checkpoint list`), a primary `"main"`
    /// mount lists checkpoints across all branches unless `--branch main` was passed explicitly.
    pub fn resolve_branch_filter_and_flush(
        &self,
        branch: Option<String>,
        all: bool,
        filter_on_main_mount: bool,
    ) -> Result<Option<BranchId>> {
        if all {
            try_flush_all_reachable_daemons(&self.state_dir)?;
            return Ok(None);
        }
        if let Some(b) = branch {
            validate_ws_name(&b)?;
            try_flush_branch_daemon(&self.state_dir, &b)?;
            return Ok(Some(BranchId::new(b)));
        }
        if let Some(ref mnt) = self.mount {
            let detected = detect_mounted_branch(&self.state_dir, mnt);
            if filter_on_main_mount {
                let target = detected.unwrap_or_else(|| "main".to_string());
                try_flush_branch_daemon(&self.state_dir, &target)?;
                return Ok(Some(BranchId::new(target)));
            }
            if let Some(target) = detected.filter(|b| b != "main") {
                try_flush_branch_daemon(&self.state_dir, &target)?;
                return Ok(Some(BranchId::new(target)));
            }
        }
        try_flush_all_reachable_daemons(&self.state_dir)?;
        Ok(None)
    }
}

/// Resolves a workspace `state_dir` by `ws_id` or alias.
#[cfg(any(target_os = "linux", test))]
pub fn resolve_state_dir_by_ws_id(ws_id_or_alias: &str) -> Result<PathBuf> {
    Ok(ws_core::resolve_state_dir_by_ws_id(ws_id_or_alias, false)?)
}

#[cfg(any(target_os = "linux", test))]
pub fn parse_ws_id_from_mountinfo(mountinfo: &str, canon_mnt: &Path) -> Option<String> {
    parse_epochfs_mountinfo(mountinfo, None)
        .into_iter()
        .rev()
        .find(|(_, mnt)| Path::new(mnt) == canon_mnt)
        .map(|(ws_id, _)| ws_id)
}

/// Finds the deepest active EpochFS mountpoint in `mountinfo` that is equal to or an ancestor of
/// `canon_cwd`, returning `(ws_id, mountpoint)`.
pub fn find_mount_ancestor_in_mountinfo(
    mountinfo: &str,
    canon_cwd: &Path,
) -> Option<(String, PathBuf)> {
    let mut best: Option<(usize, String, PathBuf)> = None;
    for (ws_id, mnt_str) in parse_epochfs_mountinfo(mountinfo, None).into_iter().rev() {
        let mnt_path = PathBuf::from(&mnt_str);
        if canon_cwd.starts_with(&mnt_path) {
            let depth = mnt_path.components().count();
            if best.as_ref().is_none_or(|(d, _, _)| depth > *d) {
                best = Some((depth, ws_id, mnt_path));
            }
        }
    }
    best.map(|(_, ws_id, mnt_path)| (ws_id, mnt_path))
}

#[cfg(target_os = "linux")]
fn normalize_mountpoint_arg(mnt: &Path) -> Result<PathBuf> {
    if let Ok(canon) = fs::canonicalize(mnt) {
        return Ok(canon);
    }
    let abs = if mnt.is_relative() {
        std::env::current_dir()
            .context("failed to determine current directory")?
            .join(mnt)
    } else {
        mnt.to_path_buf()
    };
    if let (Some(parent), Some(leaf)) = (abs.parent(), abs.file_name())
        && let Ok(canon_parent) = fs::canonicalize(parent)
    {
        return Ok(canon_parent.join(leaf));
    }
    bail!(
        "invalid mountpoint '{}': path does not exist",
        mnt.display()
    )
}

#[cfg(target_os = "linux")]
fn resolve_state_dir_by_mount_in(
    base_dir: &Path,
    mountinfo: &str,
    mnt: &Path,
) -> Result<(PathBuf, PathBuf)> {
    let canon_mnt = normalize_mountpoint_arg(mnt)?;
    let ws_id = parse_ws_id_from_mountinfo(mountinfo, &canon_mnt).with_context(|| {
        format!(
            "mountpoint '{}' is not an active EpochFS mount in /proc/self/mountinfo",
            canon_mnt.display()
        )
    })?;
    let sd = ws_core::resolve_state_dir_by_ws_id_in(base_dir, &ws_id, true)?;
    Ok((sd, canon_mnt))
}

#[cfg(not(target_os = "linux"))]
fn resolve_state_dir_by_mount_in(
    _base_dir: &Path,
    _mountinfo: &str,
    _mnt: &Path,
) -> Result<(PathBuf, PathBuf)> {
    bail!("locating workspace by active mount (`--mount`) is only supported on Linux")
}

fn resolve_init_state_dir_in(
    base_dir: &Path,
    canon_lower: &Path,
    state_dir: Option<PathBuf>,
    requested_name: Option<&str>,
) -> Result<(PathBuf, bool)> {
    if let Some(name) = requested_name {
        validate_ws_name(name)?;
    }
    match state_dir {
        Some(dir) => Ok((dir, true)),
        None => match discover_state_dir_in(base_dir, canon_lower) {
            Ok(existing_dir) => {
                let meta = load_workspace_meta(&existing_dir)?;
                let existing_ws_id = verify_workspace_lower(&meta, canon_lower)?;
                verify_reinit_ws_name(&existing_ws_id, requested_name)?;
                Ok((existing_dir, false))
            }
            Err(EpochError::NotFound(_)) => {
                let target_ws_id = match requested_name {
                    Some(name) => name.to_string(),
                    None => default_ws_id(canon_lower),
                };
                Ok((default_state_dir_in(base_dir, &target_ws_id)?, false))
            }
            Err(err) => Err(err.into()),
        },
    }
}

fn init_workspace_in(
    base_dir: &Path,
    canon_lower: &Path,
    state_dir: &Path,
    explicit_state_dir: bool,
    requested_name: Option<&str>,
) -> Result<(String, usize)> {
    let (final_ws_id, already_initialized) =
        resolve_init_ws_id(state_dir, canon_lower, requested_name)?;

    let (mut journal, report) = Journal::open(state_dir)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    ensure_private_dir(&state_dir.join("staging"), 0o700)?;
    ensure_private_dir(&state_dir.join("forks"), 0o700)?;
    ensure_private_dir(&state_dir.join("lost+found"), 0o700)?;
    let router = PathRouter::load(canon_lower)?;
    let seeded =
        journal.ensure_baseline_seeded(canon_lower, &cas, &router, &BranchId::new("main"))?;

    if !already_initialized {
        crate::cmd_stats::record_baseline(state_dir, journal.db())?;
        write_workspace_json(state_dir, &final_ws_id, canon_lower)?;
    }

    let aliases = derive_state_dir_aliases(state_dir, explicit_state_dir, requested_name);
    register_workspace_in(base_dir, &final_ws_id, canon_lower, state_dir, &aliases)?;

    if report.replayed_txs > 0 || report.torn_tail_repaired {
        localized!(
            eprintln,
            "epochfs init: replayed {} wal tx(s), torn_tail_repaired={}",
            "初始化工作区：已重放 {} 条 WAL 事务，已修复破损尾部={}",
            report.replayed_txs,
            report.torn_tail_repaired
        );
    }
    Ok((final_ws_id, seeded))
}

fn run_init_in(
    base_dir: &Path,
    lower: PathBuf,
    state_dir: Option<PathBuf>,
    name: Option<String>,
) -> Result<(String, PathBuf, usize)> {
    if let Some(ref n) = name {
        validate_ws_name(n)?;
    }
    #[cfg(target_os = "linux")]
    let canon_lower = validate_lower_dir(&lower)?;
    #[cfg(not(target_os = "linux"))]
    let canon_lower = validate_lower_dir_basic(&lower)?;
    let (state_dir, explicit_state_dir) =
        resolve_init_state_dir_in(base_dir, &canon_lower, state_dir, name.as_deref())?;
    let state_dir = validate_state_dir_placement(&state_dir, &canon_lower, None)?;
    let (final_ws_id, seeded) = init_workspace_in(
        base_dir,
        &canon_lower,
        &state_dir,
        explicit_state_dir,
        name.as_deref(),
    )?;
    Ok((final_ws_id, state_dir, seeded))
}

pub fn run_init(lower: PathBuf, state_dir: Option<PathBuf>, name: Option<String>) -> Result<()> {
    let base_dir = state_base_dir()?;
    let (final_ws_id, state_dir, seeded) = run_init_in(&base_dir, lower, state_dir, name)?;
    localized!(
        println,
        "ws_id: {final_ws_id}\nstate_dir: {}\nseeded_entries: {seeded}",
        "已初始化工作区：{final_ws_id}\n状态目录：{}\n初始条目数：{seeded}",
        state_dir.display()
    );
    Ok(())
}

/// Pure, testable workspace resolution supporting explicit flags and deterministic env/mount/CWD fallback.
pub fn resolve_workspace_with<F>(
    locator: &WorkspaceLocator,
    base_dir: Option<&Path>,
    cwd: Option<&Path>,
    mountinfo: Option<&str>,
    mut env_lookup: F,
) -> Result<ResolvedWorkspace>
where
    F: FnMut(&str) -> Option<OsString>,
{
    let need_base = || -> Result<PathBuf> {
        match base_dir {
            Some(b) => Ok(b.to_path_buf()),
            None => Ok(state_base_dir()?),
        }
    };
    let read_mountinfo = || -> Result<String> {
        match mountinfo {
            Some(m) => Ok(m.to_string()),
            #[cfg(target_os = "linux")]
            None => fs::read_to_string("/proc/self/mountinfo")
                .context("failed to read /proc/self/mountinfo"),
            #[cfg(not(target_os = "linux"))]
            None => Ok(String::new()),
        }
    };

    let (state_dir, mount) = match (
        &locator.lower,
        &locator.state_dir,
        &locator.workspace,
        &locator.mount,
    ) {
        (Some(l), None, None, None) => {
            let canon = fs::canonicalize(l)
                .with_context(|| format!("invalid lower dir '{}'", l.display()))?;
            (discover_state_dir_in(&need_base()?, &canon)?, None)
        }
        (None, Some(s), None, None) => (s.clone(), None),
        (None, None, Some(ws), None) => (
            ws_core::resolve_state_dir_by_ws_id_in(&need_base()?, ws, false)?,
            None,
        ),
        (None, None, None, Some(mnt)) => {
            let (sd, canon_mnt) =
                resolve_state_dir_by_mount_in(&need_base()?, &read_mountinfo()?, mnt)?;
            (sd, Some(canon_mnt))
        }
        (None, None, None, None) => {
            let non_empty_env = |f: &mut F, key: &str| f(key).filter(|v| !v.is_empty());
            if let Some(mnt) = non_empty_env(&mut env_lookup, "EPOCHFS_MOUNT") {
                let mnt_path = PathBuf::from(mnt);
                let (sd, canon_mnt) =
                    resolve_state_dir_by_mount_in(&need_base()?, &read_mountinfo()?, &mnt_path)?;
                (sd, Some(canon_mnt))
            } else if let Some(sd) = non_empty_env(&mut env_lookup, "EPOCHFS_STATE_DIR") {
                (PathBuf::from(sd), None)
            } else if let Some(ws) = non_empty_env(&mut env_lookup, "EPOCHFS_WORKSPACE") {
                let ws_str = ws
                    .to_str()
                    .ok_or_else(|| anyhow::anyhow!("EPOCHFS_WORKSPACE must be valid UTF-8"))?;
                (
                    ws_core::resolve_state_dir_by_ws_id_in(&need_base()?, ws_str, false)?,
                    None,
                )
            } else if let Some(lower) = non_empty_env(&mut env_lookup, "EPOCHFS_LOWER") {
                let lower_path = PathBuf::from(lower);
                let canon = fs::canonicalize(&lower_path)
                    .with_context(|| format!("invalid EPOCHFS_LOWER '{}'", lower_path.display()))?;
                (discover_state_dir_in(&need_base()?, &canon)?, None)
            } else {
                let base = need_base()?;
                let cur_dir = match cwd {
                    Some(c) => c.to_path_buf(),
                    None => std::env::current_dir()
                        .context("failed to determine current working directory")?,
                };
                let canon_cwd = fs::canonicalize(&cur_dir).unwrap_or_else(|_| cur_dir.clone());

                let mut discovered: Option<(PathBuf, Option<PathBuf>)> = None;
                if let Ok(raw_mi) = read_mountinfo()
                    && !raw_mi.is_empty()
                    && let Some((ws_id, mnt_path)) =
                        find_mount_ancestor_in_mountinfo(&raw_mi, &canon_cwd)
                {
                    match ws_core::resolve_state_dir_by_ws_id_in(&base, &ws_id, true) {
                        Ok(sd) => discovered = Some((sd, Some(mnt_path))),
                        Err(EpochError::NotFound(_)) => {}
                        Err(err) => return Err(err.into()),
                    }
                }

                match discovered {
                    Some(pair) => pair,
                    None => match ws_core::discover_state_dir_for_ancestor_in(&base, &canon_cwd) {
                        Ok(sd) => (sd, None),
                        Err(EpochError::NotFound(_)) => bail!(
                            "no EpochFS workspace found for '{}' (checked EPOCHFS_MOUNT/EPOCHFS_STATE_DIR/EPOCHFS_WORKSPACE/EPOCHFS_LOWER, active mounts, and registered workspaces); run `epochfs init --lower <DIR>` or pass --mount/--workspace/--lower/--state-dir",
                            canon_cwd.display()
                        ),
                        Err(err) => return Err(err.into()),
                    },
                }
            }
        }
        _ => bail!("specify at most one of --lower, --state-dir, --workspace, or --mount"),
    };

    let meta = load_workspace_meta(&state_dir)?;
    Ok(ResolvedWorkspace {
        state_dir,
        meta,
        mount,
    })
}

pub fn resolve_workspace(locator: &WorkspaceLocator) -> Result<ResolvedWorkspace> {
    resolve_workspace_with(locator, None, None, None, |k| std::env::var_os(k))
}

pub fn validate_identity_flag(flag: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{flag} must not be empty");
    }
    if value.chars().any(char::is_control) {
        bail!("{flag} must not contain control characters");
    }
    Ok(())
}

pub fn validate_identity_pair(
    actor: Option<String>,
    session: Option<String>,
) -> Result<Option<(ActorId, SessionId)>> {
    match (actor, session) {
        (Some(a), Some(s)) => {
            validate_identity_flag("--actor", &a)?;
            validate_identity_flag("--session", &s)?;
            Ok(Some((ActorId::new(a), SessionId::new(s))))
        }
        (None, None) => Ok(None),
        _ => bail!("--actor and --session must be provided together"),
    }
}

fn resolve_identity_with(
    cli_val: Option<String>,
    env_val: Option<String>,
    cli_flag: &str,
    env_key: &str,
) -> Result<Option<String>> {
    if let Some(v) = cli_val {
        validate_identity_flag(cli_flag, &v)?;
        return Ok(Some(v));
    }
    if let Some(v) = env_val.filter(|s| !s.is_empty()) {
        validate_identity_flag(env_key, &v)?;
        return Ok(Some(v));
    }
    Ok(None)
}

pub fn resolve_optional_session_with(
    cli_session: Option<String>,
    env_session: Option<String>,
) -> Result<Option<SessionId>> {
    Ok(
        resolve_identity_with(cli_session, env_session, "--session", "EPOCHFS_SESSION")?
            .map(SessionId::new),
    )
}

pub fn resolve_optional_session(cli_session: Option<String>) -> Result<Option<SessionId>> {
    resolve_optional_session_with(cli_session, std::env::var("EPOCHFS_SESSION").ok())
}

pub fn resolve_required_session_with(
    cli_session: Option<String>,
    env_session: Option<String>,
) -> Result<SessionId> {
    resolve_optional_session_with(cli_session, env_session)?.ok_or_else(|| {
        anyhow::anyhow!("missing session ID: pass --session <SESSION> or set EPOCHFS_SESSION")
    })
}

pub fn resolve_required_session(cli_session: Option<String>) -> Result<SessionId> {
    resolve_required_session_with(cli_session, std::env::var("EPOCHFS_SESSION").ok())
}

pub fn resolve_optional_actor_with(
    cli_actor: Option<String>,
    env_actor: Option<String>,
) -> Result<Option<ActorId>> {
    Ok(resolve_identity_with(cli_actor, env_actor, "--actor", "EPOCHFS_ACTOR")?.map(ActorId::new))
}

pub fn resolve_optional_actor(cli_actor: Option<String>) -> Result<Option<ActorId>> {
    resolve_optional_actor_with(cli_actor, std::env::var("EPOCHFS_ACTOR").ok())
}

pub fn parse_rel_path_or_root(raw: &str) -> Result<RelPath> {
    Ok(RelPath::parse_or_root(if raw == "." { "" } else { raw })?)
}

pub fn parse_rel_paths(raw_paths: &[String]) -> Result<Vec<RelPath>> {
    raw_paths
        .iter()
        .map(|s| parse_rel_path_or_root(s))
        .collect()
}

pub fn branch_work_dir(state_dir: &Path, meta: &WorkspaceMeta, branch: &str) -> Result<PathBuf> {
    validate_ws_name(branch)?;
    if branch == "main" {
        Ok(meta.lower_dir.clone())
    } else {
        Ok(state_dir.join("forks").join(branch))
    }
}

#[cfg(target_os = "linux")]
pub fn detect_mounted_branch(state_dir: &Path, mnt: &Path) -> Option<String> {
    let target = normalize_mountpoint_arg(mnt).ok()?;
    discover_mounted_branch_for_mountpoint(state_dir, &target)
}

#[cfg(not(target_os = "linux"))]
pub fn detect_mounted_branch(_state_dir: &Path, _mnt: &Path) -> Option<String> {
    None
}

pub enum BranchDaemonCall {
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    Responded(DaemonResponse),
    Unreachable,
}

#[cfg(target_os = "linux")]
pub fn try_send_branch_daemon_request(
    state_dir: &Path,
    branch: &str,
    req: &DaemonRequest,
) -> Result<BranchDaemonCall> {
    validate_ws_name(branch)?;
    let sock = daemon_socket_for_branch(state_dir, branch);
    if fs::symlink_metadata(&sock).is_err() {
        return Ok(BranchDaemonCall::Unreachable);
    }
    match send_branch_daemon_request(state_dir, branch, req) {
        Ok(resp) => Ok(BranchDaemonCall::Responded(resp)),
        Err(EpochError::Io(ref io_err))
            if matches!(
                io_err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            Ok(BranchDaemonCall::Unreachable)
        }
        Err(err) => Err(err.into()),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn try_send_branch_daemon_request(
    _state_dir: &Path,
    branch: &str,
    _req: &DaemonRequest,
) -> Result<BranchDaemonCall> {
    validate_ws_name(branch)?;
    Ok(BranchDaemonCall::Unreachable)
}

pub fn list_fork_branches(state_dir: &Path) -> Result<Vec<String>> {
    let forks_dir = state_dir.join("forks");
    let Ok(meta) = fs::symlink_metadata(&forks_dir) else {
        return Ok(Vec::new());
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(Vec::new());
    }
    let mut branches = Vec::new();
    for entry in fs::read_dir(&forks_dir)? {
        let entry = entry?;
        let Ok(entry_meta) = fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if entry_meta.file_type().is_symlink() || !entry_meta.is_dir() {
            continue;
        }
        if let Some(name) = entry.file_name().to_str()
            && name != "main"
            && validate_ws_name(name).is_ok()
        {
            branches.push(name.to_owned());
        }
    }
    branches.sort();
    Ok(branches)
}

pub fn try_flush_branch_daemon(state_dir: &Path, branch: &str) -> Result<()> {
    match try_send_branch_daemon_request(state_dir, branch, &DaemonRequest::Flush)? {
        BranchDaemonCall::Responded(DaemonResponse::Flushed) | BranchDaemonCall::Unreachable => {
            Ok(())
        }
        BranchDaemonCall::Responded(DaemonResponse::Error { message }) => {
            bail!("daemon flush failed on branch '{branch}': {message}")
        }
        BranchDaemonCall::Responded(other) => {
            bail!("unexpected daemon response to Flush: {other:?}")
        }
    }
}

pub fn try_flush_all_reachable_daemons(state_dir: &Path) -> Result<()> {
    try_flush_branch_daemon(state_dir, "main")?;
    for branch in list_fork_branches(state_dir)? {
        try_flush_branch_daemon(state_dir, &branch)?;
    }
    Ok(())
}

/// What an offline command does with the files in a branch's work directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfflineUse {
    /// Overwrites them (restore, conflict resolution).
    ReplaceFiles,
    /// Reports success for having recorded them as they are (checkpoint).
    RecordFiles,
}

/// Opens an unmounted branch after running mount recovery on its work directory.
///
/// Files there can differ from committed history: they were edited while nothing was mounted, or a
/// killed daemon had not committed them yet. As on the next mount, offline edits are committed to
/// history (a restore would otherwise overwrite the only copy, and a checkpoint would miss them),
/// and uncommitted leftovers of a crash are rolled back.
pub fn open_settled_branch_journal(
    state_dir: &Path,
    branch_id: &BranchId,
    work_dir: &Path,
    offline_use: OfflineUse,
) -> Result<Journal> {
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    let router = PathRouter::load(work_dir)?;
    let (journal, _, report) =
        open_and_recover_branch_for_mount(state_dir, work_dir, branch_id, &cas, &router)
            .map_err(|err| explain_offline_lock_conflict(state_dir, branch_id, err))?;
    for warning in &report.warnings {
        eprintln!("epochfs: {warning}");
    }
    let rolled_back = rolled_back_notice(branch_id, &report.lower_sync);
    if offline_use == OfflineUse::ReplaceFiles {
        if let Some(notice) = rolled_back {
            eprintln!("epochfs: {notice}");
        }
        return Ok(journal);
    }
    // Success has to mean that the files the caller sees are the files that were recorded.
    if let Some(notice) = rolled_back {
        bail!("{notice}. Nothing was recorded; check the files, then run the command again");
    }
    let sync = &report.lower_sync;
    if sync.drifted_paths > 0 && (!sync.triggered || !report.errors.is_empty()) {
        let mut reasons = report.errors;
        reasons.extend(report.warnings);
        bail!(
            "{} path(s) of branch '{branch_id}' differ from committed history and could not be reconciled, so nothing was recorded; run `epochfs fsck`: {}",
            sync.drifted_paths,
            reasons.join("; ")
        );
    }
    Ok(journal)
}

fn rolled_back_notice(branch_id: &BranchId, sync: &LowerSyncReport) -> Option<String> {
    if sync.reverted_paths == 0 {
        return None;
    }
    let copies = sync
        .lost_found_dir
        .as_ref()
        .filter(|_| sync.quarantined_paths > 0)
        .map(|dir| format!("; the replaced files were kept in {dir}"))
        .unwrap_or_default();
    Some(format!(
        "branch '{branch_id}' was not unmounted cleanly: {} path(s) with uncommitted changes were rolled back to the last committed version{copies}",
        sync.reverted_paths
    ))
}

fn explain_offline_lock_conflict(
    state_dir: &Path,
    branch_id: &BranchId,
    err: EpochError,
) -> anyhow::Error {
    let EpochError::Conflict(msg) = err else {
        return err.into();
    };
    #[cfg(target_os = "linux")]
    let sock_hint = format!(
        " at '{}'",
        daemon_socket_for_branch(state_dir, branch_id.as_str()).display()
    );
    #[cfg(not(target_os = "linux"))]
    let sock_hint = {
        let _ = state_dir;
        String::new()
    };
    EpochError::Conflict(format!(
        "branch '{branch_id}' lock is held without a reachable daemon socket{sock_hint}: {msg}"
    ))
    .into()
}

/// Sends `req` to the live branch daemon if reachable, falling back to an offline [`Journal`]
/// (verifying non-`main` branches exist in `meta.db`) when the daemon socket is unreachable.
///
/// The offline path first runs mount recovery on `work_dir`; see [`OfflineUse`] for what happens
/// when that changes files.
pub fn run_branch_daemon_or_offline<T, E, F>(
    state_dir: &Path,
    branch_id: &BranchId,
    req: &DaemonRequest,
    work_dir: &Path,
    offline_use: OfflineUse,
    extract: E,
    offline: F,
) -> Result<T>
where
    E: FnOnce(DaemonResponse) -> Result<T>,
    F: FnOnce(&mut Journal) -> Result<T>,
{
    match try_send_branch_daemon_request(state_dir, branch_id.as_str(), req)? {
        BranchDaemonCall::Responded(DaemonResponse::Error { message }) => bail!("{message}"),
        BranchDaemonCall::Responded(resp) => extract(resp),
        BranchDaemonCall::Unreachable => {
            let missing =
                || anyhow::anyhow!("branch '{branch_id}' does not exist; run `epochfs fork` first");
            if branch_id.as_str() != "main" && !work_dir.is_dir() {
                return Err(missing());
            }
            let mut journal =
                open_settled_branch_journal(state_dir, branch_id, work_dir, offline_use)?;
            if branch_id.as_str() != "main" && journal.db().get_branch(branch_id)?.is_none() {
                return Err(missing());
            }
            offline(&mut journal)
        }
    }
}

/// Atomically writes `bytes` to `out_path` via a sibling `.tmp` file, refusing symlinks and
/// directories and creating missing parent directories if needed.
pub fn write_output_file_atomic(out_path: &Path, bytes: &[u8], mode_0600: bool) -> Result<()> {
    let check_dst = || -> Result<()> {
        match fs::symlink_metadata(out_path) {
            Ok(meta) if meta.file_type().is_symlink() => {
                bail!("refusing to write through symlink '{}'", out_path.display());
            }
            Ok(meta) if meta.is_dir() => {
                bail!("output path '{}' is a directory", out_path.display());
            }
            Ok(_) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err.into()),
        }
    };
    check_dst()?;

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
        .unwrap_or("output");
    let seq = TMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        if mode_0600 {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .with_context(|| format!("failed to create temp file '{}'", tmp_path.display()))?;
        #[cfg(unix)]
        if mode_0600 {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        #[cfg(not(unix))]
        let _ = mode_0600;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);

        check_dst()?;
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

#[cfg(any(target_os = "linux", test))]
fn find_mounts_for_ws_in(mountinfo: &str, ws_id: &str) -> Vec<String> {
    parse_epochfs_mountinfo(mountinfo, Some(ws_id))
        .into_iter()
        .map(|(_, mnt)| mnt)
        .collect()
}

fn find_mounts_for_ws(ws_id: &str) -> Result<Vec<String>> {
    #[cfg(target_os = "linux")]
    {
        let raw = fs::read_to_string("/proc/self/mountinfo")
            .context("failed to read /proc/self/mountinfo")?;
        Ok(find_mounts_for_ws_in(&raw, ws_id))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = ws_id;
        Ok(Vec::new())
    }
}

fn query_active_views(state_dir: &Path) -> Vec<ActiveViewInfo> {
    #[cfg(target_os = "linux")]
    {
        query_daemon_views(state_dir).unwrap_or_default()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = state_dir;
        Vec::new()
    }
}

pub fn is_isolated_view(view: &ActiveViewInfo) -> bool {
    !view.is_primary || view.trust_level == TrustLevel::L3
}

pub fn view_mode_label(view: &ActiveViewInfo) -> &'static str {
    if is_isolated_view(view) {
        "isolated"
    } else {
        "shared"
    }
}

pub fn localized_view_mode_label(view: &ActiveViewInfo) -> &'static str {
    match (crate::i18n::chinese(), is_isolated_view(view)) {
        (true, true) => "隔离",
        (true, false) => "共享",
        (false, true) => "isolated",
        (false, false) => "shared",
    }
}

pub fn view_to_json(view: &ActiveViewInfo) -> Value {
    json!({
        "view_id": view.view_id,
        "is_primary": view.is_primary,
        "mode": view_mode_label(view),
        "actor_id": view.actor_id,
        "session_id": view.session_id,
        "trust_level": view.trust_level,
        "mountpoint": view.mountpoint,
    })
}

#[cfg(unix)]
fn inspect_unix_mode(path: &Path, expect_dir: bool) -> (String, bool) {
    use std::os::unix::fs::PermissionsExt;
    match fs::symlink_metadata(path) {
        Ok(meta)
            if !meta.file_type().is_symlink()
                && if expect_dir {
                    meta.is_dir()
                } else {
                    meta.is_file()
                } =>
        {
            let bits = meta.permissions().mode() & 0o777;
            let expected = if expect_dir { 0o700 } else { 0o600 };
            (format!("{bits:04o}"), bits == expected)
        }
        _ => ("unknown".to_string(), false),
    }
}

#[cfg(not(unix))]
fn inspect_unix_mode(_path: &Path, _expect_dir: bool) -> (String, bool) {
    ("unknown".to_string(), false)
}

pub fn build_security_status_report(state_dir: &Path, lower_dir: &Path) -> SecurityStatusReport {
    let sensitive_rules = active_sensitive_rules_or_default(Some(lower_dir));
    let (state_mode, state_mode_ok) = inspect_unix_mode(state_dir, true);
    let (_db_mode, meta_db_mode_ok) = inspect_unix_mode(&state_dir.join("meta.db"), false);
    SecurityStatusReport {
        sensitive_rules,
        redaction_rules: REDACTION_RULE_NAMES.to_vec(),
        redaction_rule_count: REDACTION_RULE_NAMES.len(),
        state_dir: SecurityStateDirReport {
            path: state_dir.to_string_lossy().into_owned(),
            mode: state_mode,
            mode_ok: state_mode_ok,
        },
        meta_db_mode_ok,
        large_file_threshold_bytes: DEFAULT_LARGE_FILE_THRESHOLD,
        env_capture: "whitelist:EPOCHFS_SESSION_TOKEN",
    }
}

pub fn run_status(locator: WorkspaceLocator, security: bool, json_out: bool) -> Result<()> {
    let ResolvedWorkspace {
        state_dir, meta, ..
    } = resolve_workspace(&locator)?;

    if security {
        let report = build_security_status_report(&state_dir, &meta.lower_dir);
        if json_out {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            print_security_status(&report);
        }
        return Ok(());
    }

    let ws_id = &meta.ws_id;
    let lower_str = meta.lower_dir.to_string_lossy();
    let status: JournalStatus = Journal::inspect(&state_dir)?;
    let mounts = find_mounts_for_ws(ws_id)?;
    let active_views = query_active_views(&state_dir);
    let isolated_views_count = active_views.iter().filter(|v| is_isolated_view(v)).count();

    if json_out {
        let views_json: Vec<Value> = active_views.iter().map(view_to_json).collect();
        let payload = json!({
            "ws_id": ws_id,
            "lower_dir": lower_str,
            "state_dir": state_dir.to_string_lossy(),
            "wal_frames": status.wal_frames,
            "wal_valid_len": status.wal_valid_len,
            "wal_file_len": status.wal_file_len,
            "tail": status.tail,
            "committed_txs": status.committed_txs,
            "incomplete_txs": status.incomplete_txs,
            "invalid_txs": status.invalid_txs,
            "unmaterialized_txs": status.unmaterialized_txs,
            "event_count": status.event_count,
            "max_seq": status.max_seq,
            "schema_version": status.schema_version,
            "locked": status.locked,
            "mounts": mounts,
            "views": views_json,
            "attribution_boundary": {
                "isolated_views_count": isolated_views_count,
                "shared_mount_pid_note": SHARED_MOUNT_PID_NOTE,
            },
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        let none_label = if crate::i18n::chinese() {
            "无"
        } else {
            "(none)"
        };
        localized!(
            println,
            "ws_id: {ws_id}\nlower: {lower_str}\nstate_dir: {}\nlocked: {}\nschema_version: {}\nwal_frames: {} (valid_len={}, file_len={}, tail={})\ntxs: committed={}, unmaterialized={}, incomplete={}, invalid={}\nevents: {} (max_seq={:?})\nmounts: {}",
            "工作区：{ws_id}\n底层目录：{lower_str}\n状态目录：{}\n锁定状态：{}\n数据库版本：{}\nWAL 帧数：{}（有效长度={}，文件长度={}，尾部状态={}）\n事务：已提交={}，未写入数据库={}，未完成={}，无效={}\n事件：{}（最大序号={:?}）\n挂载点：{}",
            state_dir.display(),
            status.locked,
            status.schema_version.as_deref().unwrap_or(none_label),
            status.wal_frames,
            status.wal_valid_len,
            status.wal_file_len,
            status.tail,
            status.committed_txs,
            status.unmaterialized_txs,
            status.incomplete_txs.len(),
            status.invalid_txs.len(),
            status.event_count,
            status.max_seq,
            if mounts.is_empty() {
                none_label.to_string()
            } else {
                mounts.join(", ")
            }
        );
        if active_views.is_empty() {
            localized!(println, "views: (none)", "视图：无");
        } else {
            localized!(
                println,
                "views: {} (isolated={isolated_views_count})",
                "视图：共 {} 个（隔离视图 {isolated_views_count} 个）",
                active_views.len()
            );
            for v in &active_views {
                localized!(
                    println,
                    "  - {} [primary={}, mode={}] actor={} session={} trust={:?} mountpoint={}",
                    "  - {} [主视图={}，模式={}] 操作者={} 会话={} 可信度={:?} 挂载点={}",
                    v.view_id,
                    v.is_primary,
                    localized_view_mode_label(v),
                    v.actor_id,
                    v.session_id,
                    v.trust_level,
                    v.mountpoint.display()
                );
            }
        }
        localized!(
            println,
            "attribution_boundary: isolated_views={isolated_views_count}; {SHARED_MOUNT_PID_NOTE}",
            "归因范围：隔离视图共 {isolated_views_count} 个。使用 `epochfs view create` 可按会话提供 L3 归因。多个会话共用挂载点和守护进程时，仅能归因到进程或工具，无法区分会话。"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::sync::atomic::{AtomicU64, Ordering};

    use epochfs_core::workspace::resolve_state_dir_by_ws_id_in;

    use super::*;

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("epochfs_cli_{name}_{}_{seq}", std::process::id()));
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

    fn write_meta(ws_dir: &Path, ws_id: &str, lower: &Path) {
        write_workspace_json(ws_dir, ws_id, lower).unwrap();
    }

    #[test]
    fn discover_state_dir_in_handles_zero_one_and_many() {
        let dir = TestDir::new("discover");
        let epochfs_root = dir.0.join("epochfs");
        let ws_root = epochfs_root.join("workspaces");
        let lower = dir.0.join("lower");
        fs::create_dir_all(&ws_root).unwrap();
        fs::create_dir_all(&lower).unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();

        let err_none = discover_state_dir_in(&epochfs_root, &canon_lower).unwrap_err();
        assert!(err_none.to_string().contains("epochfs init"));

        let first = ws_root.join("named-a");
        write_meta(&first, "named-a", &canon_lower);
        assert_eq!(
            discover_state_dir_in(&epochfs_root, &canon_lower).unwrap(),
            first
        );

        let second = ws_root.join("named-b");
        write_meta(&second, "named-b", &canon_lower);
        let err_many = discover_state_dir_in(&epochfs_root, &canon_lower).unwrap_err();
        let msg = err_many.to_string();
        assert!(msg.contains("named-a") && msg.contains("named-b"));
    }

    #[test]
    fn resolve_state_dir_by_ws_id_in_supports_direct_and_scanned_entries() {
        let dir = TestDir::new("ws_id_lookup");
        let epochfs_root = dir.0.join("epochfs");
        let ws_root = epochfs_root.join("workspaces");
        let lower_a = dir.0.join("lower_a");
        let lower_b = dir.0.join("lower_b");
        fs::create_dir_all(&ws_root).unwrap();
        fs::create_dir_all(&lower_a).unwrap();
        fs::create_dir_all(&lower_b).unwrap();

        assert!(resolve_state_dir_by_ws_id_in(&epochfs_root, "demo", false).is_err());
        assert!(resolve_state_dir_by_ws_id_in(&epochfs_root, "../escape", false).is_err());

        let direct = ws_root.join("demo");
        write_meta(&direct, "demo", &lower_a);
        assert_eq!(
            resolve_state_dir_by_ws_id_in(&epochfs_root, "demo", false).unwrap(),
            direct
        );

        let custom_folder = ws_root.join("folder-x");
        write_meta(&custom_folder, "custom-ws", &lower_b);
        assert_eq!(
            resolve_state_dir_by_ws_id_in(&epochfs_root, "custom-ws", false).unwrap(),
            custom_folder
        );

        let dup_folder = ws_root.join("folder-y");
        write_meta(&dup_folder, "custom-ws", &lower_b);
        assert!(resolve_state_dir_by_ws_id_in(&epochfs_root, "custom-ws", false).is_err());
    }

    #[test]
    fn validate_ws_name_and_locator_reject_unsafe_workspace_names() {
        let dir = TestDir::new("ws_name_validation");
        let base_dir = dir.0.join("epochfs");
        let lower = dir.0.join("lower");
        let state_dir = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();

        for valid in ["demo", "my-ws_01.v2", "smoke-named-ws"] {
            validate_ws_name(valid).unwrap_or_else(|e| panic!("expected '{valid}' valid: {e}"));
        }

        let overlong = "a".repeat(129);
        for bad in [
            "my,ws",
            "my ws",
            "a\\b",
            "",
            ".",
            "..",
            "a/b",
            "../escape",
            "ws:bad",
            "ws\0bad",
            "ws\tbad",
            overlong.as_str(),
        ] {
            assert!(
                validate_ws_name(bad).is_err(),
                "expected validate_ws_name to reject '{bad:?}'"
            );
            assert!(
                resolve_state_dir_by_ws_id(bad).is_err(),
                "expected resolve_state_dir_by_ws_id to reject '{bad:?}'"
            );
            let locator = WorkspaceLocator {
                workspace: Some(bad.to_string()),
                ..Default::default()
            };
            assert!(
                resolve_workspace_with(&locator, Some(&base_dir), None, None, |_| None).is_err(),
                "expected resolve_workspace(--workspace) to reject '{bad:?}'"
            );
            assert!(
                resolve_init_state_dir_in(&base_dir, &canon_lower, None, Some(bad)).is_err(),
                "expected resolve_init_state_dir_in to reject '{bad:?}'"
            );
            assert!(
                init_workspace_in(&base_dir, &canon_lower, &state_dir, true, Some(bad)).is_err(),
                "expected init_workspace_in to reject '{bad:?}'"
            );
        }
    }

    #[test]
    fn reinit_rejects_conflicting_name_and_allows_matching_or_omitted_name() {
        let dir = TestDir::new("reinit_name_guard");
        let base_dir = dir.0.join("state/epochfs");

        // 1. Explicit `--state-dir` re-initialization checks.
        let lower_explicit = dir.0.join("lower_explicit");
        let explicit_state = dir.0.join("explicit_state");
        fs::create_dir_all(&lower_explicit).unwrap();
        fs::write(lower_explicit.join("a.txt"), b"hello").unwrap();
        let canon_lower_explicit = fs::canonicalize(&lower_explicit).unwrap();

        let (ws_id, seeded) = init_workspace_in(
            &base_dir,
            &canon_lower_explicit,
            &explicit_state,
            true,
            Some("alpha-ws"),
        )
        .unwrap();
        assert_eq!(ws_id, "alpha-ws");
        assert_eq!(seeded, 1);

        // Same `--name` and omitted `--name` both succeed idempotently.
        let (same_ws_id, reseeded) = init_workspace_in(
            &base_dir,
            &canon_lower_explicit,
            &explicit_state,
            true,
            Some("alpha-ws"),
        )
        .unwrap();
        assert_eq!(same_ws_id, "alpha-ws");
        assert_eq!(reseeded, 0);

        let (omitted_ws_id, _) = init_workspace_in(
            &base_dir,
            &canon_lower_explicit,
            &explicit_state,
            true,
            None,
        )
        .unwrap();
        assert_eq!(omitted_ws_id, "alpha-ws");

        // Different `--name` on already-initialized directory fails clearly and preserves metadata.
        let err = init_workspace_in(
            &base_dir,
            &canon_lower_explicit,
            &explicit_state,
            true,
            Some("beta-ws"),
        )
        .unwrap_err();
        let err_msg = err.to_string();
        assert!(err_msg.contains("alpha-ws"), "{err_msg}");
        assert!(err_msg.contains("beta-ws"), "{err_msg}");
        let meta = load_workspace_meta(&explicit_state).unwrap();
        assert_eq!(meta.ws_id, "alpha-ws");

        // 2. Default `--lower` mode (without `--state-dir`) via `resolve_init_state_dir_in`.
        let lower_default = dir.0.join("lower_default");
        fs::create_dir_all(&lower_default).unwrap();
        let canon_lower_default = fs::canonicalize(&lower_default).unwrap();

        let (target_dir, explicit) =
            resolve_init_state_dir_in(&base_dir, &canon_lower_default, None, Some("orig-ws"))
                .unwrap();
        assert!(!explicit);
        assert_eq!(
            init_workspace_in(
                &base_dir,
                &canon_lower_default,
                &target_dir,
                explicit,
                Some("orig-ws")
            )
            .unwrap()
            .0,
            "orig-ws"
        );

        let (re_dir_same, _) =
            resolve_init_state_dir_in(&base_dir, &canon_lower_default, None, Some("orig-ws"))
                .unwrap();
        assert_eq!(
            fs::canonicalize(&re_dir_same).unwrap(),
            fs::canonicalize(&target_dir).unwrap()
        );
        assert_eq!(
            init_workspace_in(
                &base_dir,
                &canon_lower_default,
                &re_dir_same,
                false,
                Some("orig-ws")
            )
            .unwrap()
            .0,
            "orig-ws"
        );

        let (re_dir_none, _) =
            resolve_init_state_dir_in(&base_dir, &canon_lower_default, None, None).unwrap();
        assert_eq!(
            fs::canonicalize(&re_dir_none).unwrap(),
            fs::canonicalize(&target_dir).unwrap()
        );
        assert_eq!(
            init_workspace_in(&base_dir, &canon_lower_default, &re_dir_none, false, None)
                .unwrap()
                .0,
            "orig-ws"
        );

        let conflict_err =
            resolve_init_state_dir_in(&base_dir, &canon_lower_default, None, Some("other-ws"))
                .unwrap_err();
        assert!(conflict_err.to_string().contains("orig-ws"));
        assert!(conflict_err.to_string().contains("other-ws"));
        assert!(!base_dir.join("workspaces/other-ws").exists());

        #[cfg(target_os = "linux")]
        {
            let lower_e2e = dir.0.join("lower_run_init");
            fs::create_dir_all(&lower_e2e).unwrap();
            let (ws1, sd1, _) =
                run_init_in(&base_dir, lower_e2e.clone(), None, Some("cli-ws".into())).unwrap();
            assert_eq!(ws1, "cli-ws");
            let (ws2, sd2, _) =
                run_init_in(&base_dir, lower_e2e.clone(), None, Some("cli-ws".into())).unwrap();
            assert_eq!(ws2, "cli-ws");
            assert_eq!(sd1, sd2);
            assert!(
                run_init_in(&base_dir, lower_e2e, None, Some("mismatch-ws".into())).is_err(),
                "run_init_in must reject conflicting --name on re-init"
            );
        }
    }

    #[test]
    fn custom_state_dir_registry_resolves_by_lower_alias_and_ws_id_without_dup_conflict() {
        let dir = TestDir::new("registry_lookup");
        let epochfs_root = dir.0.join("state/epochfs");
        let lower_custom = dir.0.join("lower_custom");
        let lower_default = dir.0.join("lower_default");
        fs::create_dir_all(&lower_custom).unwrap();
        fs::create_dir_all(&lower_default).unwrap();
        fs::write(lower_custom.join("hello.txt"), b"custom").unwrap();
        fs::write(lower_default.join("hello.txt"), b"default").unwrap();
        let canon_lower_custom = fs::canonicalize(&lower_custom).unwrap();
        let canon_lower_default = fs::canonicalize(&lower_default).unwrap();

        let custom_state = dir.0.join("custom/demo");
        let (custom_ws_id, _) = init_workspace_in(
            &epochfs_root,
            &canon_lower_custom,
            &custom_state,
            true,
            None,
        )
        .unwrap();
        let canon_custom_state = fs::canonicalize(&custom_state).unwrap();

        let (reinit_ws_id, _) = init_workspace_in(
            &epochfs_root,
            &canon_lower_custom,
            &custom_state,
            true,
            None,
        )
        .unwrap();
        assert_eq!(custom_ws_id, reinit_ws_id);

        let mount_auto_aliases = derive_state_dir_aliases(&canon_custom_state, false, None);
        assert!(mount_auto_aliases.is_empty());
        register_workspace_in(
            &epochfs_root,
            &custom_ws_id,
            &canon_lower_custom,
            &canon_custom_state,
            &mount_auto_aliases,
        )
        .unwrap();

        let fresh_root = dir.0.join("fresh_state/epochfs");
        let mount_leaf_state = dir.0.join("ext/mount_leaf");
        let lower_mount_ext = dir.0.join("lower_mount_ext");
        fs::create_dir_all(&lower_mount_ext).unwrap();
        let canon_lower_mount_ext = fs::canonicalize(&lower_mount_ext).unwrap();
        let ext_ws_id = default_ws_id(&canon_lower_mount_ext);
        write_workspace_json(&mount_leaf_state, &ext_ws_id, &canon_lower_mount_ext).unwrap();
        let mount_explicit_aliases = derive_state_dir_aliases(&mount_leaf_state, true, None);
        assert_eq!(mount_explicit_aliases, vec!["mount_leaf".to_string()]);
        register_workspace_in(
            &fresh_root,
            &ext_ws_id,
            &canon_lower_mount_ext,
            &mount_leaf_state,
            &mount_explicit_aliases,
        )
        .unwrap();
        assert_eq!(
            fs::canonicalize(
                resolve_state_dir_by_ws_id_in(&fresh_root, "mount_leaf", false).unwrap()
            )
            .unwrap(),
            fs::canonicalize(&mount_leaf_state).unwrap()
        );

        assert_eq!(
            fs::canonicalize(discover_state_dir_in(&epochfs_root, &canon_lower_custom).unwrap())
                .unwrap(),
            canon_custom_state
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&epochfs_root, "demo", false).unwrap())
                .unwrap(),
            canon_custom_state
        );
        assert_eq!(
            fs::canonicalize(
                resolve_state_dir_by_ws_id_in(&epochfs_root, &custom_ws_id, false).unwrap()
            )
            .unwrap(),
            canon_custom_state
        );
        assert_eq!(
            fs::canonicalize(
                resolve_state_dir_by_ws_id_in(&epochfs_root, &custom_ws_id, true).unwrap()
            )
            .unwrap(),
            canon_custom_state
        );
        assert!(resolve_state_dir_by_ws_id_in(&epochfs_root, "demo", true).is_err());

        let def_ws_id = default_ws_id(&canon_lower_default);
        let def_state = default_state_dir_in(&epochfs_root, &def_ws_id).unwrap();
        init_workspace_in(&epochfs_root, &canon_lower_default, &def_state, false, None).unwrap();
        let canon_def_state = fs::canonicalize(&def_state).unwrap();

        assert_eq!(
            fs::canonicalize(discover_state_dir_in(&epochfs_root, &canon_lower_default).unwrap())
                .unwrap(),
            canon_def_state
        );
        assert_eq!(
            fs::canonicalize(
                resolve_state_dir_by_ws_id_in(&epochfs_root, &def_ws_id, false).unwrap()
            )
            .unwrap(),
            canon_def_state
        );

        let lower_named = dir.0.join("lower_named");
        fs::create_dir_all(&lower_named).unwrap();
        let canon_lower_named = fs::canonicalize(&lower_named).unwrap();
        let explicit_named_state = dir.0.join("custom_named_dir");
        init_workspace_in(
            &epochfs_root,
            &canon_lower_named,
            &explicit_named_state,
            true,
            Some("demo"),
        )
        .unwrap();
        let canon_explicit_named = fs::canonicalize(&explicit_named_state).unwrap();
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&epochfs_root, "demo", false).unwrap())
                .unwrap(),
            canon_explicit_named
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&epochfs_root, "demo", true).unwrap())
                .unwrap(),
            canon_explicit_named
        );

        #[cfg(unix)]
        {
            let root_mode = fs::symlink_metadata(&epochfs_root)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let reg_mode = fs::symlink_metadata(epochfs_root.join("registry.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(root_mode, 0o700);
            assert_eq!(reg_mode, 0o600);

            let sym_state = dir.0.join("sym_state");
            fs::create_dir_all(&sym_state).unwrap();
            let victim = dir.0.join("victim.json");
            fs::write(&victim, b"{\"ws_id\":\"v\",\"lower_dir\":\"/tmp\"}").unwrap();
            symlink(&victim, sym_state.join("workspace.json")).unwrap();
            assert!(
                resolve_workspace_with(
                    &WorkspaceLocator {
                        state_dir: Some(sym_state),
                        ..Default::default()
                    },
                    Some(&epochfs_root),
                    None,
                    None,
                    |_| None
                )
                .is_err()
            );
        }
    }

    #[test]
    fn parse_ws_id_and_ancestor_from_mountinfo_match_escaped_and_nested_mounts() {
        let mountinfo = "\
28 1 8:16 / / rw,relatime - ext4 /dev/sdb rw\n\
91 28 0:55 / /home/titi/ws rw,nosuid,nodev,relatime - fuse.epochfs epochfs:demo rw,user_id=1000,group_id=1000,default_permissions\n\
92 28 0:56 / /home/titi/ws\\040agy\\040a rw,nosuid,nodev,relatime - fuse.epochfs epochfs:demo rw,user_id=1000,group_id=1000,default_permissions\n\
93 28 0:57 / /home/titi/ws/nested rw,nosuid,nodev,relatime - fuse.epochfs epochfs:nested-ws rw,user_id=1000,group_id=1000,default_permissions\n\
94 28 0:58 / /tmp/other rw,nosuid,nodev - fuse.sshfs host:/dir rw\n";

        assert_eq!(
            parse_ws_id_from_mountinfo(mountinfo, Path::new("/home/titi/ws")).as_deref(),
            Some("demo")
        );
        assert_eq!(
            parse_ws_id_from_mountinfo(mountinfo, Path::new("/home/titi/ws agy a")).as_deref(),
            Some("demo")
        );
        assert_eq!(
            parse_ws_id_from_mountinfo(mountinfo, Path::new("/tmp/other")),
            None
        );

        assert_eq!(
            find_mount_ancestor_in_mountinfo(mountinfo, Path::new("/home/titi/ws/src/lib.rs")),
            Some(("demo".to_string(), PathBuf::from("/home/titi/ws")))
        );
        assert_eq!(
            find_mount_ancestor_in_mountinfo(
                mountinfo,
                Path::new("/home/titi/ws/nested/src/main.rs")
            ),
            Some((
                "nested-ws".to_string(),
                PathBuf::from("/home/titi/ws/nested")
            ))
        );
        assert_eq!(
            find_mount_ancestor_in_mountinfo(mountinfo, Path::new("/home/titi/ws_sibling")),
            None
        );

        let mounts = find_mounts_for_ws_in(mountinfo, "demo");
        assert_eq!(mounts, vec!["/home/titi/ws", "/home/titi/ws agy a"]);
    }

    #[test]
    fn resolve_workspace_auto_discovers_env_mount_and_cwd_registry_in_priority_order() {
        let dir = TestDir::new("auto_discover_order");
        let base_dir = dir.0.join("state/epochfs");
        let lower_env = dir.0.join("lower_env");
        let lower_mnt = dir.0.join("lower_mnt");
        let lower_cwd = dir.0.join("lower_cwd");
        let mnt_dir = dir.0.join("mnt_live");
        let mnt_sub = mnt_dir.join("src/deep");
        let cwd_sub = lower_cwd.join("crates/app");
        let outside = dir.0.join("untracked");
        for p in [&lower_env, &lower_mnt, &mnt_sub, &cwd_sub, &outside] {
            fs::create_dir_all(p).unwrap();
        }

        let canon_env = fs::canonicalize(&lower_env).unwrap();
        let canon_mnt_lower = fs::canonicalize(&lower_mnt).unwrap();
        let canon_cwd_lower = fs::canonicalize(&lower_cwd).unwrap();
        let canon_mnt = fs::canonicalize(&mnt_dir).unwrap();

        let state_env = dir.0.join("states/env");
        let state_mnt = dir.0.join("states/mnt");
        let state_cwd = dir.0.join("states/cwd");
        init_workspace_in(&base_dir, &canon_env, &state_env, true, Some("ws-env")).unwrap();
        init_workspace_in(
            &base_dir,
            &canon_mnt_lower,
            &state_mnt,
            true,
            Some("ws-mnt"),
        )
        .unwrap();
        init_workspace_in(
            &base_dir,
            &canon_cwd_lower,
            &state_cwd,
            true,
            Some("ws-cwd"),
        )
        .unwrap();

        let fake_mountinfo = format!(
            "91 28 0:55 / {} rw,nosuid,nodev - fuse.epochfs epochfs:ws-mnt rw\n",
            canon_mnt.display().to_string().replace(' ', r"\040")
        );
        let empty_loc = WorkspaceLocator::default();

        // 1. Env var priority: EPOCHFS_MOUNT > EPOCHFS_STATE_DIR > EPOCHFS_WORKSPACE > EPOCHFS_LOWER.
        #[cfg(target_os = "linux")]
        {
            let resolved_env_mnt = resolve_workspace_with(
                &empty_loc,
                Some(&base_dir),
                Some(&cwd_sub),
                Some(&fake_mountinfo),
                |k| match k {
                    "EPOCHFS_MOUNT" => Some(canon_mnt.clone().into_os_string()),
                    "EPOCHFS_WORKSPACE" => Some(OsString::from("ws-env")),
                    _ => None,
                },
            )
            .unwrap();
            assert_eq!(resolved_env_mnt.meta.ws_id, "ws-mnt");
            assert_eq!(resolved_env_mnt.mount.as_deref(), Some(canon_mnt.as_path()));
        }

        let resolved_env_sd = resolve_workspace_with(
            &empty_loc,
            Some(&base_dir),
            Some(&cwd_sub),
            Some(&fake_mountinfo),
            |k| match k {
                "EPOCHFS_STATE_DIR" => Some(state_env.clone().into_os_string()),
                "EPOCHFS_WORKSPACE" => Some(OsString::from("ws-cwd")),
                _ => None,
            },
        )
        .unwrap();
        assert_eq!(resolved_env_sd.meta.ws_id, "ws-env");
        assert!(resolved_env_sd.mount.is_none());

        let resolved_env_ws = resolve_workspace_with(
            &empty_loc,
            Some(&base_dir),
            Some(&cwd_sub),
            Some(&fake_mountinfo),
            |k| match k {
                "EPOCHFS_WORKSPACE" => Some(OsString::from("ws-env")),
                "EPOCHFS_LOWER" => Some(canon_cwd_lower.clone().into_os_string()),
                _ => None,
            },
        )
        .unwrap();
        assert_eq!(resolved_env_ws.meta.ws_id, "ws-env");

        let resolved_env_lower =
            resolve_workspace_with(&empty_loc, Some(&base_dir), Some(&outside), Some(""), |k| {
                match k {
                    "EPOCHFS_LOWER" => Some(canon_env.clone().into_os_string()),
                    _ => None,
                }
            })
            .unwrap();
        assert_eq!(resolved_env_lower.meta.ws_id, "ws-env");

        // 2. Active mount ancestor of CWD beats registry lower_dir and populates `mount`.
        let resolved_mount_cwd = resolve_workspace_with(
            &empty_loc,
            Some(&base_dir),
            Some(&mnt_sub),
            Some(&fake_mountinfo),
            |_| None,
        )
        .unwrap();
        assert_eq!(resolved_mount_cwd.meta.ws_id, "ws-mnt");
        assert_eq!(
            resolved_mount_cwd.mount.as_deref(),
            Some(canon_mnt.as_path())
        );

        // 3. Registered lower_dir ancestor of CWD in registry.json.
        let resolved_reg_cwd = resolve_workspace_with(
            &empty_loc,
            Some(&base_dir),
            Some(&cwd_sub),
            Some(&fake_mountinfo),
            |_| None,
        )
        .unwrap();
        assert_eq!(resolved_reg_cwd.meta.ws_id, "ws-cwd");
        assert!(resolved_reg_cwd.mount.is_none());

        // 4. Clear actionable error when outside any workspace.
        let err = resolve_workspace_with(
            &empty_loc,
            Some(&base_dir),
            Some(&outside),
            Some(&fake_mountinfo),
            |_| None,
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("no EpochFS workspace found"), "{msg}");
        assert!(msg.contains("epochfs init"), "{msg}");
    }

    #[test]
    fn cli_helpers_validate_paths_identities_env_fallbacks_and_branch_locks() {
        let parsed = parse_rel_paths(&[".".into(), "src/lib.rs".into()]).unwrap();
        assert_eq!(
            parsed,
            vec![RelPath::root(), RelPath::new("src/lib.rs").unwrap()]
        );
        assert!(parse_rel_paths(&["../escape".into()]).is_err());

        assert!(validate_identity_pair(None, None).unwrap().is_none());
        let pair = validate_identity_pair(Some("agent:codex".into()), Some("s1".into()))
            .unwrap()
            .unwrap();
        assert_eq!(pair.0.as_str(), "agent:codex");
        assert_eq!(pair.1.as_str(), "s1");
        assert!(validate_identity_pair(Some("agent:codex".into()), None).is_err());
        assert!(validate_identity_pair(Some("   ".into()), Some("s1".into())).is_err());
        assert!(validate_identity_pair(Some("a\nb".into()), Some("s1".into())).is_err());

        // EPOCHFS_SESSION / EPOCHFS_ACTOR fallback helpers.
        assert_eq!(
            resolve_required_session_with(Some("cli-s".into()), Some("env-s".into()))
                .unwrap()
                .as_str(),
            "cli-s"
        );
        assert_eq!(
            resolve_required_session_with(None, Some("env-s".into()))
                .unwrap()
                .as_str(),
            "env-s"
        );
        assert!(resolve_required_session_with(None, None).is_err());
        assert!(resolve_required_session_with(None, Some(String::new())).is_err());
        assert!(resolve_required_session_with(None, Some("bad\nsess".into())).is_err());
        assert_eq!(
            resolve_optional_actor_with(None, Some("agent:claude-code".into()))
                .unwrap()
                .unwrap()
                .as_str(),
            "agent:claude-code"
        );
        assert!(resolve_optional_actor_with(None, None).unwrap().is_none());

        let dir = TestDir::new("cli_helpers");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        write_workspace_json(&state, "demo", &lower).unwrap();
        let meta = load_workspace_meta(&state).unwrap();

        assert_eq!(branch_work_dir(&state, &meta, "main").unwrap(), lower);
        assert_eq!(
            branch_work_dir(&state, &meta, "branch-a").unwrap(),
            state.join("forks/branch-a")
        );
        assert!(branch_work_dir(&state, &meta, "../bad").is_err());

        fs::create_dir_all(state.join("forks/branch-b")).unwrap();
        fs::create_dir_all(state.join("forks/branch-a")).unwrap();
        assert_eq!(
            list_fork_branches(&state).unwrap(),
            vec!["branch-a".to_string(), "branch-b".to_string()]
        );

        try_flush_branch_daemon(&state, "main").unwrap();
        try_flush_all_reachable_daemons(&state).unwrap();

        let branch = BranchId::new("branch-a");
        let _held = Journal::open_for_branch(&state, &branch).unwrap();
        let work_dir = branch_work_dir(&state, &meta, "branch-a").unwrap();
        let Err(err) =
            open_settled_branch_journal(&state, &branch, &work_dir, OfflineUse::RecordFiles)
        else {
            panic!("expected lock conflict error");
        };
        let msg = err.to_string();
        assert!(msg.contains("branch-a"), "{msg}");
        assert!(
            msg.contains("lock is held without a reachable daemon socket"),
            "{msg}"
        );
    }

    #[test]
    fn security_status_report_checks_modes_rules_and_thresholds() {
        let dir = TestDir::new("cli_sec_status");
        let base_dir = dir.0.join("state_root");
        let lower = dir.0.join("lower");
        let state = dir.0.join("ws_state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(
            lower.join(".epochfsignore"),
            "secret:*.p12\nsecret:secrets/**\n",
        )
        .unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();

        init_workspace_in(&base_dir, &canon_lower, &state, true, Some("sec-ws")).unwrap();
        let report = build_security_status_report(&state, &canon_lower);
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(json["redaction_rule_count"], REDACTION_RULE_NAMES.len());
        assert_eq!(json["env_capture"], "whitelist:EPOCHFS_SESSION_TOKEN");
        assert_eq!(
            json["large_file_threshold_bytes"],
            epochfs_core::cas::DEFAULT_LARGE_FILE_THRESHOLD
        );
        assert!(report.sensitive_rules.iter().any(|r| r == "*.p12"));
        assert!(report.sensitive_rules.iter().any(|r| r == "secrets/**"));
        #[cfg(unix)]
        {
            assert_eq!(report.state_dir.mode, "0700");
            assert!(report.state_dir.mode_ok);
            assert!(report.meta_db_mode_ok);

            fs::set_permissions(&state, fs::Permissions::from_mode(0o755)).unwrap();
            fs::set_permissions(state.join("meta.db"), fs::Permissions::from_mode(0o644)).unwrap();
            let degraded = build_security_status_report(&state, &canon_lower);
            assert_eq!(degraded.state_dir.mode, "0755");
            assert!(!degraded.state_dir.mode_ok);
            assert!(!degraded.meta_db_mode_ok);

            fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
}
