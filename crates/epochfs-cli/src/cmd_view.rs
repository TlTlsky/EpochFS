//! `epochfs view create|list|remove|run|prune` CLI subcommands.

#[cfg(any(target_os = "linux", test))]
use std::fs;
#[cfg(target_os = "linux")]
use std::io;
#[cfg(target_os = "linux")]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
#[cfg(target_os = "linux")]
use std::os::unix::process::ExitStatusExt;
#[cfg(any(target_os = "linux", test))]
use std::path::Path;
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::process::Command;
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicI32, Ordering};
#[cfg(target_os = "linux")]
use std::thread;
#[cfg(target_os = "linux")]
use std::time::{Duration, Instant};

#[cfg(any(target_os = "linux", test))]
use anyhow::Context;
use anyhow::{Result, bail};
use clap::{ArgGroup, Subcommand};
#[cfg(target_os = "linux")]
use epochfs_core::model::{ActorId, EpochError, SessionId};
#[cfg(target_os = "linux")]
use epochfs_core::workspace::{canonicalize_maybe_missing, paths_overlap};
#[cfg(target_os = "linux")]
use epochfs_core::{ensure_private_dir, now_unix_ms, write_private_file_atomic};
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{
    ActiveViewInfo, DaemonRequest, DaemonResponse, daemon_socket_for_branch, query_daemon_views,
    send_branch_daemon_request, validate_lower_dir,
};
#[cfg(target_os = "linux")]
use serde_json::{Value, json};

use crate::cmd_workspace::WorkspaceLocator;
#[cfg(target_os = "linux")]
use crate::cmd_workspace::{
    detect_mounted_branch, localized_view_mode_label, resolve_workspace, validate_identity_flag,
    validate_ws_name, view_to_json,
};

#[cfg(target_os = "linux")]
const VIEW_LEASES_DIR: &str = "view_leases";
#[cfg(target_os = "linux")]
const SIG_HUP: i32 = 1;
#[cfg(target_os = "linux")]
const SIG_INT: i32 = 2;
#[cfg(target_os = "linux")]
const SIG_KILL: i32 = 9;
#[cfg(target_os = "linux")]
const SIG_TERM: i32 = 15;
#[cfg(target_os = "linux")]
const EPERM_ERRNO: i32 = 1;
#[cfg(target_os = "linux")]
const REMOVE_RETRY_ATTEMPTS: usize = 25;
#[cfg(target_os = "linux")]
const REMOVE_RETRY_DELAY: Duration = Duration::from_millis(40);
#[cfg(target_os = "linux")]
const SIGNAL_GRACE_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(target_os = "linux")]
static PENDING_SIGNAL: AtomicI32 = AtomicI32::new(0);

#[cfg(target_os = "linux")]
unsafe extern "C" {
    fn signal(sig: i32, handler: usize) -> usize;
    fn kill(pid: i32, sig: i32) -> i32;
    fn geteuid() -> u32;
}

#[cfg(target_os = "linux")]
extern "C" fn handle_forward_signal(sig: i32) {
    PENDING_SIGNAL.store(sig, Ordering::SeqCst);
}

#[cfg(target_os = "linux")]
struct SignalGuard {
    previous: [(i32, usize); 3],
}

#[cfg(target_os = "linux")]
impl SignalGuard {
    fn install() -> Self {
        PENDING_SIGNAL.store(0, Ordering::SeqCst);
        let handler = handle_forward_signal as *const () as usize;
        // SAFETY: `signal(2)` registers an async-signal-safe handler that only writes an AtomicI32.
        let prev_int = unsafe { signal(SIG_INT, handler) };
        let prev_term = unsafe { signal(SIG_TERM, handler) };
        let prev_hup = unsafe { signal(SIG_HUP, handler) };
        Self {
            previous: [
                (SIG_INT, prev_int),
                (SIG_TERM, prev_term),
                (SIG_HUP, prev_hup),
            ],
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for SignalGuard {
    fn drop(&mut self) {
        for (sig, prev) in self.previous {
            // SAFETY: restores the exact previous signal disposition returned by `signal(2)`.
            unsafe {
                signal(sig, prev);
            }
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum ViewCommand {
    /// Create an isolated L3 per-session mount view attached to the running workspace daemon
    Create {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        actor: String,
        #[arg(long)]
        session: String,
        #[arg(long, visible_alias = "mountpoint")]
        dir: PathBuf,
        #[arg(long)]
        view_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// List active workspace mount views
    List {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Remove an isolated secondary mount view by directory or view ID
    #[command(group(
        ArgGroup::new("remove_target")
            .required(true)
            .multiple(false)
            .args(["dir", "view_id"])
    ))]
    Remove {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long, visible_alias = "mountpoint")]
        dir: Option<PathBuf>,
        #[arg(long)]
        view_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Run a command inside an auto-managed L3 isolated view and tear it down on exit
    Run {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        actor: String,
        #[arg(long)]
        session: String,
        #[arg(long, visible_alias = "mountpoint")]
        dir: Option<PathBuf>,
        #[arg(long)]
        view_id: Option<String>,
        #[arg(
            required = true,
            num_args = 1..,
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        command: Vec<String>,
    },
    /// Safely prune orphaned or idle secondary mount views
    Prune {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        json: bool,
    },
}

#[cfg(target_os = "linux")]
fn fnv1a_hex16(input: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in input.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}")
}

#[cfg(target_os = "linux")]
fn is_safe_segment(raw: &str) -> bool {
    !raw.is_empty()
        && raw != "."
        && raw != ".."
        && raw.len() <= 128
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[cfg(target_os = "linux")]
fn sanitize_path_segment(raw: &str) -> String {
    if is_safe_segment(raw) {
        return raw.to_string();
    }
    let mut out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    out = out.trim_matches(|c| c == '.' || c == '-').to_string();
    if out.is_empty() {
        out = "view".to_string();
    }
    if out.len() > 48 {
        out.truncate(48);
    }
    format!("{out}-{}", fnv1a_hex16(raw))
}

#[cfg(target_os = "linux")]
fn lease_file_path(state_dir: &Path, view_id: &str) -> PathBuf {
    let name = if is_safe_segment(view_id) {
        format!("{view_id}.json")
    } else {
        format!("{}.json", sanitize_path_segment(view_id))
    };
    state_dir.join(VIEW_LEASES_DIR).join(name)
}

#[cfg(target_os = "linux")]
struct ViewLease {
    view_id: String,
    branch: String,
    mountpoint: PathBuf,
    owner_pid: u32,
    child_pid: Option<u32>,
    created_at_ms: i64,
}

#[cfg(target_os = "linux")]
fn write_lease(state_dir: &Path, lease: &ViewLease) -> Result<PathBuf> {
    let leases_dir = state_dir.join(VIEW_LEASES_DIR);
    ensure_private_dir(&leases_dir, 0o700)?;
    let path = lease_file_path(state_dir, &lease.view_id);
    let payload = json!({
        "view_id": lease.view_id,
        "branch": lease.branch,
        "mountpoint": lease.mountpoint,
        "owner_pid": lease.owner_pid,
        "child_pid": lease.child_pid,
        "created_at_ms": lease.created_at_ms,
    });
    let bytes = serde_json::to_vec_pretty(&payload)?;
    write_private_file_atomic(&path, &bytes, 0o600)?;
    Ok(path)
}

#[cfg(target_os = "linux")]
fn load_leases(state_dir: &Path) -> Vec<(PathBuf, ViewLease)> {
    let leases_dir = state_dir.join(VIEW_LEASES_DIR);
    let Ok(rd) = fs::read_dir(&leases_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let (Some(view_id), Some(branch), Some(mnt), Some(owner_pid)) = (
            val.get("view_id").and_then(Value::as_str),
            val.get("branch").and_then(Value::as_str),
            val.get("mountpoint").and_then(Value::as_str),
            val.get("owner_pid")
                .and_then(Value::as_u64)
                .and_then(|p| u32::try_from(p).ok()),
        ) else {
            continue;
        };
        let child_pid = val
            .get("child_pid")
            .and_then(Value::as_u64)
            .and_then(|p| u32::try_from(p).ok());
        let created_at_ms = val
            .get("created_at_ms")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        out.push((
            path,
            ViewLease {
                view_id: view_id.to_string(),
                branch: branch.to_string(),
                mountpoint: PathBuf::from(mnt),
                owner_pid,
                child_pid,
                created_at_ms,
            },
        ));
    }
    out
}

#[cfg(target_os = "linux")]
fn deepest_existing_dir(path: &Path) -> Option<PathBuf> {
    let mut cur = path;
    loop {
        if let Ok(meta) = fs::symlink_metadata(cur) {
            if meta.is_dir() && !meta.file_type().is_symlink() {
                return Some(cur.to_path_buf());
            }
            if meta.file_type().is_symlink()
                && let Ok(canon) = fs::canonicalize(cur)
                && canon.is_dir()
            {
                return Some(canon);
            }
            return None;
        }
        cur = cur.parent()?;
    }
}

#[cfg(target_os = "linux")]
fn validate_view_dir_target(
    candidate: &Path,
    lower_dir: &Path,
    state_dir: &Path,
    active_views: &[ActiveViewInfo],
) -> Result<PathBuf> {
    let abs = absolutize_client_path(candidate.to_path_buf())?;
    let probe_dir = deepest_existing_dir(&abs).ok_or_else(|| {
        anyhow::anyhow!(
            "view mountpoint '{}' has no existing parent directory",
            abs.display()
        )
    })?;
    // Reuse mount.rs native ext4 + non-/mnt/<letter>/ check.
    validate_lower_dir(&probe_dir).map_err(|e| {
        anyhow::anyhow!(
            "view mountpoint '{}' must reside on native ext4: {e}",
            abs.display()
        )
    })?;

    let canon_candidate = canonicalize_maybe_missing(&abs)?;
    let canon_lower = fs::canonicalize(lower_dir).unwrap_or_else(|_| lower_dir.to_path_buf());
    let canon_state =
        canonicalize_maybe_missing(state_dir).unwrap_or_else(|_| state_dir.to_path_buf());

    if paths_overlap(&canon_candidate, &canon_lower) {
        bail!(
            "view mountpoint '{}' must not overlap or nest with lower dir '{}'",
            canon_candidate.display(),
            canon_lower.display()
        );
    }
    if paths_overlap(&canon_candidate, &canon_state) {
        bail!(
            "view mountpoint '{}' must not overlap or nest with state dir '{}'",
            canon_candidate.display(),
            canon_state.display()
        );
    }
    for v in active_views {
        if paths_overlap(&canon_candidate, &v.mountpoint) {
            bail!(
                "view mountpoint '{}' overlaps active view '{}' at '{}'",
                canon_candidate.display(),
                v.view_id,
                v.mountpoint.display()
            );
        }
    }
    if let Ok(meta) = fs::symlink_metadata(&canon_candidate) {
        if !meta.is_dir() || meta.file_type().is_symlink() {
            bail!(
                "view mountpoint '{}' must be an empty directory",
                canon_candidate.display()
            );
        }
        if fs::read_dir(&canon_candidate)?.next().is_some() {
            bail!(
                "view mountpoint '{}' must be an empty directory",
                canon_candidate.display()
            );
        }
    }
    Ok(canon_candidate)
}

#[cfg(target_os = "linux")]
struct AllocatedViewDir {
    dir: PathBuf,
    cleanup_ancestors: Vec<PathBuf>,
}

#[cfg(target_os = "linux")]
fn current_euid() -> u32 {
    // SAFETY: `geteuid(2)` is always safe and infallible on Linux.
    unsafe { geteuid() }
}

#[cfg(target_os = "linux")]
fn ensure_owned_private_root(root: &Path, uid: u32) -> Result<()> {
    if let Some(parent) = root.parent().filter(|p| !p.as_os_str().is_empty()) {
        match fs::symlink_metadata(parent) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    bail!(
                        "runtime root parent '{}' is not a real directory",
                        parent.display()
                    );
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                fs::DirBuilder::new()
                    .mode(0o755)
                    .create(parent)
                    .with_context(|| {
                        format!(
                            "failed to create runtime root parent '{}'",
                            parent.display()
                        )
                    })?;
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to inspect runtime root parent '{}'",
                        parent.display()
                    )
                });
            }
        }
    }
    if let Ok(meta) = fs::symlink_metadata(root) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            bail!("runtime root '{}' is not a real directory", root.display());
        }
        if meta.uid() != uid {
            bail!(
                "runtime root '{}' is not owned by uid {uid}",
                root.display()
            );
        }
        return Ok(());
    }
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root)
        .with_context(|| format!("failed to create runtime root '{}'", root.display()))?;
    let _ = fs::set_permissions(root, fs::Permissions::from_mode(0o700));
    Ok(())
}

#[cfg(target_os = "linux")]
fn allocate_auto_view_dir(
    ws_id: &str,
    session_id: &str,
    lower_dir: &Path,
    state_dir: &Path,
    active_views: &[ActiveViewInfo],
) -> Result<AllocatedViewDir> {
    let uid = current_euid();
    let mut bases: Vec<(PathBuf, Option<PathBuf>)> = Vec::new();

    if let Some(xdg_raw) = std::env::var_os("XDG_RUNTIME_DIR") {
        let xdg = PathBuf::from(xdg_raw);
        if xdg.is_absolute()
            && let Ok(meta) = fs::symlink_metadata(&xdg)
            && meta.is_dir()
            && meta.uid() == uid
            && validate_lower_dir(&xdg).is_ok()
        {
            bases.push((xdg.join("epochfs"), None));
        }
    }

    let tmp_root = PathBuf::from(format!("/tmp/epochfs-{uid}"));
    if validate_lower_dir(Path::new("/tmp")).is_ok() {
        bases.push((tmp_root, None));
    }

    if let Some(state_parent) = state_dir.parent().filter(|p| !p.as_os_str().is_empty())
        && validate_lower_dir(state_parent).is_ok()
    {
        let views_container = state_parent.join(".epochfs-views");
        bases.push((views_container.join(uid.to_string()), Some(views_container)));
    }

    try_allocate_auto_view_in_bases(
        ws_id,
        session_id,
        lower_dir,
        state_dir,
        active_views,
        bases,
        uid,
    )
}

#[cfg(target_os = "linux")]
fn try_allocate_auto_view_in_bases(
    ws_id: &str,
    session_id: &str,
    lower_dir: &Path,
    state_dir: &Path,
    active_views: &[ActiveViewInfo],
    bases: Vec<(PathBuf, Option<PathBuf>)>,
    uid: u32,
) -> Result<AllocatedViewDir> {
    let ws_seg = sanitize_path_segment(ws_id);
    let sess_seg = sanitize_path_segment(session_id);
    let mut last_err: Option<anyhow::Error> = None;
    for (base_root, extra_parent) in bases {
        let views_dir = base_root.join("views");
        let ws_dir = views_dir.join(&ws_seg);
        let mut candidate = ws_dir.join(&sess_seg);
        if fs::symlink_metadata(&candidate).is_ok()
            || active_views
                .iter()
                .any(|v| paths_overlap(&candidate, &v.mountpoint))
        {
            candidate = ws_dir.join(format!("{sess_seg}-{}", std::process::id()));
        }
        let validated =
            match validate_view_dir_target(&candidate, lower_dir, state_dir, active_views) {
                Ok(p) => p,
                Err(err) => {
                    last_err = Some(err);
                    continue;
                }
            };
        if let Err(err) = ensure_owned_private_root(&base_root, uid) {
            last_err = Some(err);
            continue;
        }
        if let Err(err) = fs::create_dir_all(&ws_dir) {
            last_err = Some(err.into());
            continue;
        }
        // Re-check canonical leaf after creating parents to prevent symlink swap races.
        let final_dir =
            match validate_view_dir_target(&validated, lower_dir, state_dir, active_views) {
                Ok(p) => p,
                Err(err) => {
                    last_err = Some(err);
                    continue;
                }
            };
        let mut cleanup_ancestors = vec![ws_dir, views_dir, base_root];
        if let Some(parent_dir) = extra_parent {
            cleanup_ancestors.push(parent_dir);
        }
        return Ok(AllocatedViewDir {
            dir: final_dir,
            cleanup_ancestors,
        });
    }

    match last_err {
        Some(err) => Err(err).context("failed to allocate native-ext4 auto-view directory"),
        None => bail!("no writable native-ext4 directory available for auto-view allocation"),
    }
}

#[cfg(target_os = "linux")]
fn remove_empty_dirs(leaf: &Path, ancestors: &[PathBuf]) {
    let _ = fs::remove_dir(leaf);
    for anc in ancestors {
        if fs::remove_dir(anc).is_err() {
            break;
        }
    }
}

#[cfg(target_os = "linux")]
fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 || pid > i32::MAX as u32 {
        return false;
    }
    let stat_path = format!("/proc/{pid}/stat");
    if let Ok(raw) = fs::read_to_string(&stat_path) {
        if let Some(idx) = raw.rfind(')') {
            let state = raw[idx + 1..].trim_start().chars().next();
            return !matches!(state, Some('Z' | 'X' | 'x'));
        }
        return true;
    }
    // SAFETY: signal 0 only probes PID existence without sending a signal.
    let rc = unsafe { kill(pid as i32, 0) };
    rc == 0 || io::Error::last_os_error().raw_os_error() == Some(EPERM_ERRNO)
}

#[cfg(target_os = "linux")]
fn path_refs_mountpoint(target: &Path, mountpoint: &Path) -> bool {
    target == mountpoint || target.starts_with(mountpoint)
}

#[cfg(target_os = "linux")]
fn mountpoint_has_live_proc_refs(mountpoint: &Path) -> bool {
    let Ok(proc_rd) = fs::read_dir("/proc") else {
        return false;
    };
    for entry in proc_rd.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let pid_dir = entry.path();
        if let Ok(cwd) = fs::read_link(pid_dir.join("cwd"))
            && path_refs_mountpoint(&cwd, mountpoint)
        {
            return true;
        }
        if let Ok(fds) = fs::read_dir(pid_dir.join("fd")) {
            for fd in fds.flatten() {
                if let Ok(link) = fs::read_link(fd.path())
                    && path_refs_mountpoint(&link, mountpoint)
                {
                    return true;
                }
            }
        }
    }
    false
}

#[cfg(target_os = "linux")]
fn send_view_branch_daemon_request(
    state_dir: &Path,
    branch: &str,
    req: &DaemonRequest,
) -> Result<DaemonResponse> {
    validate_ws_name(branch)?;
    let sock = daemon_socket_for_branch(state_dir, branch);
    if fs::symlink_metadata(&sock).is_err() {
        bail!(
            "workspace branch '{branch}' is not currently mounted (missing '{}'); start 'epochfs mount' first",
            sock.display()
        );
    }
    send_branch_daemon_request(state_dir, branch, req).map_err(|err| match err {
        EpochError::Io(ref io_err)
            if matches!(
                io_err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            anyhow::anyhow!(
                "workspace branch '{branch}' is not currently mounted ({io_err}); start 'epochfs mount' first"
            )
        }
        other => anyhow::Error::new(other),
    })
}

#[cfg(target_os = "linux")]
fn fetch_branch_views(state_dir: &Path, branch: &str) -> Result<Vec<ActiveViewInfo>> {
    match send_view_branch_daemon_request(state_dir, branch, &DaemonRequest::ListViews)? {
        DaemonResponse::Views { views } => Ok(views),
        DaemonResponse::Error { message } => bail!("{message}"),
        other => bail!("unexpected daemon response: {other:?}"),
    }
}

#[cfg(target_os = "linux")]
fn remove_view_with_retry(state_dir: &Path, branch: &str, target: &str) -> Result<PathBuf> {
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..REMOVE_RETRY_ATTEMPTS {
        match send_view_branch_daemon_request(
            state_dir,
            branch,
            &DaemonRequest::RemoveView {
                target: target.to_string(),
            },
        ) {
            Ok(DaemonResponse::ViewRemoved { mountpoint, .. }) => return Ok(mountpoint),
            Ok(DaemonResponse::Error { message }) => {
                let lower = message.to_ascii_lowercase();
                let transient = lower.contains("busy") || lower.contains("ebusy");
                last_err = Some(anyhow::anyhow!("{message}"));
                if !transient || attempt + 1 == REMOVE_RETRY_ATTEMPTS {
                    break;
                }
            }
            Ok(other) => {
                last_err = Some(anyhow::anyhow!("unexpected daemon response: {other:?}"));
                break;
            }
            Err(err) => {
                let lower = err.to_string().to_ascii_lowercase();
                let transient = lower.contains("busy") || lower.contains("ebusy");
                last_err = Some(err);
                if !transient || attempt + 1 == REMOVE_RETRY_ATTEMPTS {
                    break;
                }
            }
        }
        thread::sleep(REMOVE_RETRY_DELAY);
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to remove view '{target}'")))
}

#[cfg(target_os = "linux")]
struct ViewRunGuard {
    state_dir: PathBuf,
    branch: String,
    view_id: String,
    mountpoint: PathBuf,
    lease_path: Option<PathBuf>,
    cleanup_ancestors: Vec<PathBuf>,
    cleaned: bool,
}

#[cfg(target_os = "linux")]
impl ViewRunGuard {
    fn teardown(&mut self) -> Result<()> {
        if self.cleaned {
            return Ok(());
        }
        self.cleaned = true;
        let remove_res = remove_view_with_retry(&self.state_dir, &self.branch, &self.view_id);
        match remove_res {
            Ok(mnt) => {
                if let Some(ref lp) = self.lease_path {
                    let _ = fs::remove_file(lp);
                }
                remove_empty_dirs(&mnt, &self.cleanup_ancestors);
                Ok(())
            }
            Err(err) => Err(err),
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for ViewRunGuard {
    fn drop(&mut self) {
        if !self.cleaned
            && let Err(err) = self.teardown()
        {
            eprintln!(
                "warning: failed to tear down view '{}' at '{}': {err} (run `epochfs view prune` once idle)",
                self.view_id,
                self.mountpoint.display()
            );
        }
    }
}

#[cfg(any(target_os = "linux", test))]
fn absolutize_client_path(path: PathBuf) -> Result<PathBuf> {
    if path.is_relative() {
        Ok(std::env::current_dir()
            .context("failed to determine current working directory")?
            .join(path))
    } else {
        Ok(path)
    }
}

#[cfg(any(target_os = "linux", test))]
fn resolve_remove_dir_target(dir: PathBuf) -> Result<String> {
    let d = absolutize_client_path(dir)?;
    match fs::canonicalize(&d) {
        Ok(canon) => Ok(canon.to_string_lossy().into_owned()),
        Err(_) => Ok(d.to_string_lossy().into_owned()),
    }
}

#[cfg(target_os = "linux")]
fn print_views_output(views: &[ActiveViewInfo], json_out: bool) -> Result<()> {
    if json_out {
        let items: Vec<Value> = views.iter().map(view_to_json).collect();
        println!("{}", serde_json::to_string_pretty(&items)?);
    } else if views.is_empty() {
        localized!(println, "no active views", "暂无活动视图");
    } else {
        for v in views {
            localized!(
                println,
                "{} is_primary={} mode={} actor={} session={} trust={:?} mountpoint={}",
                "视图 {} 主视图={} 模式={} 操作者={} 会话={} 可信度={:?} 挂载点={}",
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
    Ok(())
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn execute_view_run(
    locator: WorkspaceLocator,
    branch: Option<String>,
    actor: String,
    session: String,
    dir: Option<PathBuf>,
    view_id: Option<String>,
    command: Vec<String>,
) -> Result<u8> {
    validate_identity_flag("--actor", &actor)?;
    validate_identity_flag("--session", &session)?;
    if let Some(ref id) = view_id {
        validate_identity_flag("--view-id", id)?;
    }
    if command.is_empty() {
        bail!("command must not be empty");
    }

    let ws = resolve_workspace(&locator)?;
    let target_branch = ws.target_branch(branch)?;
    let active_views = fetch_branch_views(&ws.state_dir, &target_branch)?;

    let allocated = match dir {
        Some(explicit) => {
            let validated = validate_view_dir_target(
                &explicit,
                &ws.meta.lower_dir,
                &ws.state_dir,
                &active_views,
            )?;
            AllocatedViewDir {
                dir: validated,
                cleanup_ancestors: Vec::new(),
            }
        }
        None => allocate_auto_view_dir(
            &ws.meta.ws_id,
            &session,
            &ws.meta.lower_dir,
            &ws.state_dir,
            &active_views,
        )?,
    };

    let req = DaemonRequest::CreateView {
        view_id,
        mountpoint: allocated.dir.clone(),
        actor_id: ActorId::new(actor),
        session_id: SessionId::new(session),
    };
    let view = match send_view_branch_daemon_request(&ws.state_dir, &target_branch, &req)? {
        DaemonResponse::ViewCreated { view } => view,
        DaemonResponse::Error { message } => {
            remove_empty_dirs(&allocated.dir, &allocated.cleanup_ancestors);
            bail!("{message}");
        }
        other => {
            remove_empty_dirs(&allocated.dir, &allocated.cleanup_ancestors);
            bail!("unexpected daemon response: {other:?}");
        }
    };

    let mut lease = ViewLease {
        view_id: view.view_id.clone(),
        branch: target_branch.clone(),
        mountpoint: view.mountpoint.clone(),
        owner_pid: std::process::id(),
        child_pid: None,
        created_at_ms: now_unix_ms(),
    };
    let lease_path = write_lease(&ws.state_dir, &lease).ok();

    let mut guard = ViewRunGuard {
        state_dir: ws.state_dir.clone(),
        branch: target_branch.clone(),
        view_id: view.view_id.clone(),
        mountpoint: view.mountpoint.clone(),
        lease_path,
        cleanup_ancestors: allocated.cleanup_ancestors,
        cleaned: false,
    };

    let _sig_guard = SignalGuard::install();
    let mut cmd = Command::new(&command[0]);
    cmd.args(&command[1..])
        .current_dir(&view.mountpoint)
        .env("EPOCHFS_WORKSPACE", &ws.meta.ws_id)
        .env("EPOCHFS_MOUNT", &view.mountpoint)
        .env("EPOCHFS_ACTOR", view.actor_id.as_str())
        .env("EPOCHFS_SESSION", view.session_id.as_str())
        .env("EPOCHFS_VIEW_ID", &view.view_id);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn command '{}'", command[0]))?;
    let child_pid = child.id();
    lease.child_pid = Some(child_pid);
    if let Ok(lp) = write_lease(&ws.state_dir, &lease) {
        guard.lease_path = Some(lp);
    }

    let mut forwarded_deadline: Option<Instant> = None;
    let mut killed = false;
    let status = loop {
        if let Some(st) = child.try_wait()? {
            break st;
        }
        let sig = PENDING_SIGNAL.swap(0, Ordering::SeqCst);
        if sig != 0 && child_pid > 0 && child_pid <= i32::MAX as u32 {
            // SAFETY: forwarding the caught signal strictly to our own live child process PID.
            unsafe {
                kill(child_pid as i32, sig);
            }
            if forwarded_deadline.is_none() {
                forwarded_deadline = Some(Instant::now() + SIGNAL_GRACE_TIMEOUT);
            }
        }
        if !killed
            && let Some(deadline) = forwarded_deadline
            && Instant::now() >= deadline
            && child_pid > 0
            && child_pid <= i32::MAX as u32
        {
            // SAFETY: child ignored termination signal past grace timeout; force kill child.
            unsafe {
                kill(child_pid as i32, SIG_KILL);
            }
            killed = true;
        }
        thread::sleep(Duration::from_millis(15));
    };

    if let Err(err) = guard.teardown() {
        eprintln!(
            "warning: failed to tear down view '{}' at '{}': {err} (run `epochfs view prune` once idle)",
            view.view_id,
            view.mountpoint.display()
        );
    }

    let code = if let Some(c) = status.code() {
        c.clamp(0, 255) as u8
    } else if let Some(sig) = status.signal() {
        (128 + sig).clamp(0, 255) as u8
    } else {
        1
    };
    Ok(code)
}

#[cfg(target_os = "linux")]
fn execute_view_prune(
    locator: WorkspaceLocator,
    branch: Option<String>,
    dry_run: bool,
    json_out: bool,
) -> Result<()> {
    let ws = resolve_workspace(&locator)?;
    let target_branch = ws.target_branch(branch)?;
    let active_views = fetch_branch_views(&ws.state_dir, &target_branch)?;
    let leases = load_leases(&ws.state_dir);

    let mut pruned: Vec<Value> = Vec::new();
    let mut kept: Vec<Value> = Vec::new();
    let mut stale_leases_removed: Vec<String> = Vec::new();
    let mut errors: Vec<Value> = Vec::new();
    let mut matched_lease_paths: Vec<PathBuf> = Vec::new();

    for v in &active_views {
        if v.is_primary {
            kept.push(json!({
                "view_id": v.view_id,
                "mountpoint": v.mountpoint,
                "reason": "primary",
            }));
            continue;
        }

        let matched_lease = leases.iter().find(|(_, l)| {
            l.branch == target_branch && (l.view_id == v.view_id || l.mountpoint == v.mountpoint)
        });
        if let Some((lp, lease)) = matched_lease {
            matched_lease_paths.push(lp.clone());
            let owner_alive = is_pid_alive(lease.owner_pid);
            let child_alive = lease.child_pid.is_some_and(is_pid_alive);
            if owner_alive || child_alive {
                kept.push(json!({
                    "view_id": v.view_id,
                    "mountpoint": v.mountpoint,
                    "reason": "active_lease",
                }));
                continue;
            }
        }
        if mountpoint_has_live_proc_refs(&v.mountpoint) {
            kept.push(json!({
                "view_id": v.view_id,
                "mountpoint": v.mountpoint,
                "reason": "live_proc_ref",
            }));
            continue;
        }

        let reason = if matched_lease.is_some() {
            "dead_lease"
        } else {
            "unleased_idle"
        };
        if dry_run {
            pruned.push(json!({
                "view_id": v.view_id,
                "mountpoint": v.mountpoint,
                "reason": reason,
            }));
            continue;
        }

        match remove_view_with_retry(&ws.state_dir, &target_branch, &v.view_id) {
            Ok(mnt) => {
                if let Some((lp, _)) = matched_lease {
                    let _ = fs::remove_file(lp);
                }
                remove_empty_dirs(&mnt, &[]);
                pruned.push(json!({
                    "view_id": v.view_id,
                    "mountpoint": mnt,
                    "reason": reason,
                }));
            }
            Err(err) => {
                errors.push(json!({
                    "view_id": v.view_id,
                    "mountpoint": v.mountpoint,
                    "error": err.to_string(),
                }));
            }
        }
    }

    for (lp, lease) in &leases {
        if lease.branch != target_branch || matched_lease_paths.contains(lp) {
            continue;
        }
        let owner_alive = is_pid_alive(lease.owner_pid);
        let child_alive = lease.child_pid.is_some_and(is_pid_alive);
        if owner_alive || child_alive || mountpoint_has_live_proc_refs(&lease.mountpoint) {
            continue;
        }
        if !dry_run {
            let _ = fs::remove_file(lp);
            let _ = fs::remove_dir(&lease.mountpoint);
        }
        stale_leases_removed.push(lease.view_id.clone());
    }

    if json_out {
        let payload = json!({
            "branch": target_branch,
            "dry_run": dry_run,
            "pruned": pruned,
            "kept": kept,
            "stale_leases_removed": stale_leases_removed,
            "errors": errors,
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        let mode = if dry_run { "dry-run " } else { "" };
        println!(
            "{mode}view prune (branch={target_branch}): pruned={}, kept={}, stale_leases_removed={}, errors={}",
            pruned.len(),
            kept.len(),
            stale_leases_removed.len(),
            errors.len()
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub fn run_view(cmd: ViewCommand) -> Result<Option<u8>> {
    match cmd {
        ViewCommand::Create {
            locator,
            branch,
            actor,
            session,
            dir,
            view_id,
            json: json_out,
        } => {
            validate_identity_flag("--actor", &actor)?;
            validate_identity_flag("--session", &session)?;
            if let Some(ref id) = view_id {
                validate_identity_flag("--view-id", id)?;
            }

            let ws = resolve_workspace(&locator)?;
            let target_branch = ws.target_branch(branch)?;
            let mountpoint = absolutize_client_path(dir)?;
            let req = DaemonRequest::CreateView {
                view_id,
                mountpoint,
                actor_id: ActorId::new(actor),
                session_id: SessionId::new(session),
            };

            match send_view_branch_daemon_request(&ws.state_dir, &target_branch, &req)? {
                DaemonResponse::ViewCreated { view } => {
                    if json_out {
                        println!("{}", serde_json::to_string_pretty(&view_to_json(&view))?);
                    } else {
                        localized!(
                            println,
                            "branch: {}\nview_id: {}\nis_primary: {}\nmode: {}\nactor_id: {}\nsession_id: {}\ntrust_level: {:?}\nmountpoint: {}",
                            "已创建视图，分支：{}\n视图编号：{}\n主视图：{}\n模式：{}\n操作者：{}\n会话：{}\n可信度：{:?}\n挂载点：{}",
                            target_branch,
                            view.view_id,
                            view.is_primary,
                            localized_view_mode_label(&view),
                            view.actor_id,
                            view.session_id,
                            view.trust_level,
                            view.mountpoint.display()
                        );
                    }
                    Ok(None)
                }
                DaemonResponse::Error { message } => bail!("{message}"),
                other => bail!("unexpected daemon response: {other:?}"),
            }
        }
        ViewCommand::List {
            locator,
            branch,
            json: json_out,
        } => {
            let ws = resolve_workspace(&locator)?;
            if branch.is_none() && ws.mount.is_none() {
                if let Some(views) = query_daemon_views(&ws.state_dir) {
                    print_views_output(&views, json_out)?;
                    return Ok(None);
                }
                let views = fetch_branch_views(&ws.state_dir, "main")?;
                print_views_output(&views, json_out)?;
                return Ok(None);
            }

            let target_branch = ws.target_branch(branch)?;
            let views = fetch_branch_views(&ws.state_dir, &target_branch)?;
            print_views_output(&views, json_out)?;
            Ok(None)
        }
        ViewCommand::Remove {
            locator,
            branch,
            dir,
            view_id,
            json: json_out,
        } => {
            let ws = resolve_workspace(&locator)?;
            let target_branch = match branch {
                Some(b) => {
                    validate_ws_name(&b)?;
                    b
                }
                None => {
                    if let Some(ref mnt) = ws.mount {
                        detect_mounted_branch(&ws.state_dir, mnt)
                            .unwrap_or_else(|| "main".to_string())
                    } else if let Some(ref d) = dir {
                        detect_mounted_branch(&ws.state_dir, d)
                            .unwrap_or_else(|| "main".to_string())
                    } else {
                        "main".to_string()
                    }
                }
            };

            let target = match (dir, view_id) {
                (Some(d), None) => resolve_remove_dir_target(d)?,
                (None, Some(id)) => {
                    validate_identity_flag("--view-id", &id)?;
                    id
                }
                _ => bail!("specify exactly one of --dir or --view-id"),
            };

            match send_view_branch_daemon_request(
                &ws.state_dir,
                &target_branch,
                &DaemonRequest::RemoveView { target },
            )? {
                DaemonResponse::ViewRemoved {
                    view_id,
                    mountpoint,
                } => {
                    if json_out {
                        let payload = json!({
                            "view_id": view_id,
                            "mountpoint": mountpoint,
                            "removed": true,
                        });
                        println!("{}", serde_json::to_string_pretty(&payload)?);
                    } else {
                        localized!(
                            println,
                            "removed view '{}' (mountpoint={})",
                            "已移除视图“{}”（挂载点={}）",
                            view_id,
                            mountpoint.display()
                        );
                    }
                    Ok(None)
                }
                DaemonResponse::Error { message } => bail!("{message}"),
                other => bail!("unexpected daemon response: {other:?}"),
            }
        }
        ViewCommand::Run {
            locator,
            branch,
            actor,
            session,
            dir,
            view_id,
            command,
        } => execute_view_run(locator, branch, actor, session, dir, view_id, command).map(Some),
        ViewCommand::Prune {
            locator,
            branch,
            dry_run,
            json: json_out,
        } => {
            execute_view_prune(locator, branch, dry_run, json_out)?;
            Ok(None)
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn run_view(cmd: ViewCommand) -> Result<Option<u8>> {
    let _ = cmd;
    bail!("per-session mount views (`epochfs view`) are only supported on Linux")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn send_view_daemon_request_reports_unmounted_workspace_clearly() {
        let dir =
            std::env::temp_dir().join(format!("epochfs_view_unmounted_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let err =
            send_view_branch_daemon_request(&dir, "main", &DaemonRequest::ListViews).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("not currently mounted"), "{msg}");
        assert!(msg.contains("epochfs mount"), "{msg}");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_remove_dir_target_absolutizes_relative_unmounted_path() {
        let cwd = std::env::current_dir().unwrap();
        let rel = PathBuf::from(format!("./nonexistent_view_{}", std::process::id()));
        let resolved = resolve_remove_dir_target(rel.clone()).unwrap();
        assert!(Path::new(&resolved).is_absolute(), "{resolved}");
        assert_eq!(PathBuf::from(resolved), cwd.join(rel));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn fallback_state_parent_creates_missing_epochfs_views_and_uid_dir() {
        let root = std::env::temp_dir().join(format!(
            "epochfs_view_fb3_{}_{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = fs::remove_dir_all(&root);
        let lower = root.join("lower");
        let state_parent = root.join("state_parent");
        let state_dir = state_parent.join("ws_state");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&state_dir).unwrap();

        let uid = current_euid();
        let views_container = state_parent.join(".epochfs-views");
        let base_root = views_container.join(uid.to_string());
        assert!(!views_container.exists());

        // Exercise the exact fallback-3 base layout from scratch including empty ancestor cleanup.
        let alloc = try_allocate_auto_view_in_bases(
            "demo-ws",
            "sess-fb3",
            &lower,
            &state_dir,
            &[],
            vec![(base_root.clone(), Some(views_container.clone()))],
            uid,
        )
        .expect("fallback 3 allocation must succeed from scratch");
        assert!(base_root.is_dir());
        assert_eq!(
            fs::symlink_metadata(&base_root)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert!(alloc.cleanup_ancestors.contains(&views_container));
        fs::create_dir(&alloc.dir).unwrap();
        remove_empty_dirs(&alloc.dir, &alloc.cleanup_ancestors);
        assert!(
            !views_container.exists(),
            ".epochfs-views should be cleaned up when empty"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ensure_owned_private_root_rejects_symlink_parent() {
        use std::os::unix::fs::symlink;

        let root = std::env::temp_dir().join(format!(
            "epochfs_view_sym_{}_{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = fs::remove_dir_all(&root);
        let decoy = root.join("decoy");
        let fake_parent = root.join(".epochfs-views");
        fs::create_dir_all(&decoy).unwrap();
        symlink(&decoy, &fake_parent).unwrap();

        let base_root = fake_parent.join(current_euid().to_string());
        assert!(ensure_owned_private_root(&base_root, current_euid()).is_err());

        let _ = fs::remove_dir_all(&root);
    }
}
