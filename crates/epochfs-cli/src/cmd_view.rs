//! `epochfs view create|list|remove|run|prune` CLI subcommands.

use std::ffi::OsString;
#[cfg(any(target_os = "linux", test))]
use std::fs;
#[cfg(target_os = "linux")]
use std::io::{self, IsTerminal};
#[cfg(target_os = "linux")]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
#[cfg(target_os = "linux")]
use std::os::unix::process::{CommandExt, ExitStatusExt};
#[cfg(any(target_os = "linux", test))]
use std::path::Path;
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::process::{Child, Command};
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
use epochfs_core::model::{ActorId, ContentHash, EpochError, SessionId};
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
    previous: Vec<(i32, usize)>,
}

#[cfg(target_os = "linux")]
impl SignalGuard {
    fn install() -> Result<Self> {
        PENDING_SIGNAL.store(0, Ordering::SeqCst);
        let handler = handle_forward_signal as *const () as usize;
        let mut guard = Self {
            previous: Vec::new(),
        };
        for sig in [SIG_INT, SIG_TERM, SIG_HUP] {
            // SAFETY: the handler only stores to an atomic integer.
            let previous = unsafe { signal(sig, handler) };
            if previous == usize::MAX {
                return Err(io::Error::last_os_error().into());
            }
            guard.previous.push((sig, previous));
        }
        Ok(guard)
    }
}

#[cfg(target_os = "linux")]
impl Drop for SignalGuard {
    fn drop(&mut self) {
        for &(sig, prev) in &self.previous {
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
        command: Vec<OsString>,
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
fn sanitize_path_segment(raw: &str) -> String {
    if validate_ws_name(raw).is_ok() {
        return raw.to_string();
    }
    // '@' is outside the workspace-name alphabet, so a literal ID can never
    // collide with the encoded name of an invalid or excessively long one.
    format!("@{}", ContentHash::of(raw.as_bytes()).to_hex())
}

#[cfg(target_os = "linux")]
fn lease_file_path(state_dir: &Path, branch: &str, view_id: &str) -> PathBuf {
    let id = sanitize_path_segment(view_id);
    // Preserve the main-branch layout. Daemons for distinct branches can
    // legitimately issue the same view ID at the same time.
    let name = if branch == "main" {
        format!("{id}.json")
    } else {
        format!("{}+{id}.json", ContentHash::of(branch.as_bytes()).to_hex())
    };
    state_dir.join(VIEW_LEASES_DIR).join(name)
}

#[cfg(target_os = "linux")]
#[derive(serde::Serialize, serde::Deserialize)]
struct ViewLease {
    view_id: String,
    branch: String,
    mountpoint: PathBuf,
    owner_pid: u32,
    child_pid: Option<u32>,
    #[serde(default)]
    created_at_ms: i64,
    // Only directories created by view run can be reclaimed after unmount.
    #[serde(default)]
    created_dir: Option<DirectoryId>,
}

#[cfg(target_os = "linux")]
impl ViewLease {
    fn write(&self, path: &Path) -> Result<()> {
        write_private_file_atomic(path, &serde_json::to_vec(self)?, 0o600)?;
        Ok(())
    }

    fn is_live(&self) -> bool {
        is_pid_alive(self.owner_pid) || self.child_pid.is_some_and(is_pid_alive)
    }
}

#[cfg(target_os = "linux")]
fn load_leases(state_dir: &Path) -> Result<Vec<(PathBuf, ViewLease)>> {
    let leases_dir = state_dir.join(VIEW_LEASES_DIR);
    match fs::symlink_metadata(&leases_dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => bail!("invalid lease directory '{}'", leases_dir.display()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    }
    let mut out = Vec::new();
    for entry in fs::read_dir(&leases_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        // An unreadable lease is not proof that a mountpoint is idle.
        if !entry.file_type()?.is_file() {
            bail!("invalid view lease '{}'", path.display());
        }
        let lease = serde_json::from_slice(&fs::read(&path)?)
            .with_context(|| format!("invalid view lease '{}'", path.display()))?;
        out.push((path, lease));
    }
    Ok(out)
}

// Called under lock_view_changes. A child can change cwd or temporarily close
// every fd in its view; a successful unmount would not mean its lease expired.
#[cfg(target_os = "linux")]
fn live_leases(state_dir: &Path, branch: &str) -> Result<Vec<ViewLease>> {
    Ok(load_leases(state_dir)?
        .into_iter()
        .map(|(_, lease)| lease)
        .filter(|lease| lease.branch == branch && lease.is_live())
        .collect())
}

#[cfg(target_os = "linux")]
fn check_view_reservation(
    state_dir: &Path,
    branch: &str,
    id: &str,
    dir: Option<&Path>,
) -> Result<()> {
    let leases = live_leases(state_dir, branch)?;
    if leases.is_empty() {
        return Ok(());
    }
    let mountpoint = dir.map(canonicalize_maybe_missing).transpose()?;
    for lease in leases {
        // RemoveView accepts both IDs and paths. An ID equal to a leased
        // mountpoint would make the wrapper's eventual teardown ambiguous.
        if lease.view_id == id
            || lease.mountpoint == Path::new(id)
            || mountpoint.as_deref() == Some(lease.mountpoint.as_path())
        {
            bail!("view '{}' has an active lease", lease.view_id);
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn lock_view_changes(state_dir: &Path) -> Result<fs::File> {
    // This CLI-only lock serializes creation/lease publication with pruning
    // and teardown, never the command itself. The daemon never takes it.
    // Lock the existing directory so --dry-run creates no files.
    let dir = fs::File::open(state_dir)?;
    dir.lock().context("cannot lock workspace view changes")?;
    Ok(dir)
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
    if fs::symlink_metadata(&abs).is_ok_and(|meta| meta.is_symlink()) {
        bail!("view mountpoint '{}' must not be a symlink", abs.display());
    }
    let canon_candidate = canonicalize_maybe_missing(&abs)?;
    // Reject names the daemon cannot remove unambiguously before creating or mounting them.
    checked_remove_path(&canon_candidate, active_views)?;
    let probe_dir = deepest_existing_dir(&canon_candidate).ok_or_else(|| {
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

    let canon_lower = canonicalize_maybe_missing(lower_dir)?;
    let canon_state = canonicalize_maybe_missing(state_dir)?;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct DirectoryId {
    dev: u64,
    ino: u64,
}

#[cfg(target_os = "linux")]
impl DirectoryId {
    fn read(path: &Path) -> Result<Self> {
        let meta = fs::symlink_metadata(path)?;
        if !meta.is_dir() {
            bail!("expected a real directory at '{}'", path.display());
        }
        Ok(Self {
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }

    fn remove_if_unchanged(self, path: &Path) {
        if Self::read(path).is_ok_and(|id| id == self) {
            let _ = fs::remove_dir(path);
        }
    }
}

#[cfg(target_os = "linux")]
struct AllocatedViewDir {
    dir: PathBuf,
    created: Option<DirectoryId>,
    cleanup_ancestors: Vec<PathBuf>,
}

#[cfg(target_os = "linux")]
impl AllocatedViewDir {
    fn reserve(dir: PathBuf, allow_existing: bool) -> Result<Self> {
        let created = match fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => Some(DirectoryId::read(&dir)?),
            Err(err) if allow_existing && err.kind() == io::ErrorKind::AlreadyExists => None,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("cannot reserve view directory '{}'", dir.display()));
            }
        };
        Ok(Self {
            dir,
            created,
            cleanup_ancestors: Vec::new(),
        })
    }

    fn cleanup(&self) {
        if let Some(created) = self.created {
            created.remove_if_unchanged(&self.dir);
        }
        for ancestor in &self.cleanup_ancestors {
            if fs::remove_dir(ancestor).is_err() {
                break;
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn current_euid() -> u32 {
    // SAFETY: `geteuid(2)` is always safe and infallible on Linux.
    unsafe { geteuid() }
}

#[cfg(target_os = "linux")]
fn ensure_owned_private_root(root: &Path, uid: u32) -> Result<bool> {
    if let Some(parent) = root.parent()
        && !fs::symlink_metadata(parent)?.is_dir()
    {
        bail!(
            "runtime root parent '{}' is not a real directory",
            parent.display()
        );
    }
    let created = match fs::DirBuilder::new().mode(0o700).create(root) {
        Ok(()) => true,
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => false,
        Err(err) => return Err(err.into()),
    };
    let meta = fs::symlink_metadata(root)?;
    if !meta.is_dir() || meta.uid() != uid || meta.permissions().mode() & 0o077 != 0 {
        bail!(
            "runtime root '{}' must be a private directory owned by uid {uid}",
            root.display()
        );
    }
    Ok(created)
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
    let mut last_err = None;
    for (base_root, extra_parent) in bases {
        let views_dir = base_root.join("views");
        let ws_dir = views_dir.join(&ws_seg);
        let mut created = Vec::new();
        let attempt = (|| -> Result<AllocatedViewDir> {
            let mut candidate = ws_dir.join(&sess_seg);
            if fs::symlink_metadata(&candidate).is_ok()
                || active_views
                    .iter()
                    .any(|v| paths_overlap(&candidate, &v.mountpoint))
            {
                candidate = ws_dir.join(format!("{sess_seg}-{}", std::process::id()));
            }
            // Reject overlap before creating any intermediate directories.
            let validated =
                validate_view_dir_target(&candidate, lower_dir, state_dir, active_views)?;
            for root in extra_parent.iter().chain([&base_root, &views_dir, &ws_dir]) {
                if ensure_owned_private_root(root, uid)? {
                    created.push(root.clone());
                }
            }
            let final_dir =
                validate_view_dir_target(&candidate, lower_dir, state_dir, active_views)?;
            if final_dir != validated {
                bail!(
                    "view mountpoint changed while reserving '{}'",
                    candidate.display()
                );
            }
            AllocatedViewDir::reserve(final_dir, false)
        })();
        created.reverse();
        match attempt {
            Ok(mut dir) => {
                dir.cleanup_ancestors = created;
                return Ok(dir);
            }
            Err(err) => {
                for path in created {
                    let _ = fs::remove_dir(path);
                }
                last_err = Some(err);
            }
        }
    }

    match last_err {
        Some(err) => Err(err).context("failed to allocate native-ext4 auto-view directory"),
        None => bail!("no writable native-ext4 directory available for auto-view allocation"),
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
fn live_mountpoints(views: &[ActiveViewInfo]) -> Result<std::collections::HashSet<&Path>> {
    // Scan /proc once for all candidates. The daemon still uses a normal
    // unmount, which fails if a reference was missed or appeared later.
    let mut busy = std::collections::HashSet::new();
    let mut check = |link: PathBuf| {
        if let Ok(target) = fs::read_link(link) {
            for view in views {
                if target.starts_with(&view.mountpoint) {
                    busy.insert(view.mountpoint.as_path());
                }
            }
        }
    };
    for entry in fs::read_dir("/proc")? {
        let entry = entry?;
        if !entry
            .file_name()
            .as_encoded_bytes()
            .iter()
            .all(u8::is_ascii_digit)
        {
            continue;
        }
        let dir = entry.path();
        check(dir.join("cwd"));
        check(dir.join("root"));
        check(dir.join("exe"));
        if let Ok(fds) = fs::read_dir(dir.join("fd")) {
            for fd in fds.flatten() {
                check(fd.path());
            }
        }
    }
    Ok(busy)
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
fn checked_remove_path<'a>(path: &'a Path, views: &[ActiveViewInfo]) -> Result<&'a str> {
    let target = path.to_str().context("non-UTF-8 mountpoint")?;
    if target.trim() != target
        || views
            .iter()
            .any(|other| other.view_id == target && other.mountpoint != path)
    {
        bail!("ambiguous mountpoint '{target}', refusing to unmount");
    }
    Ok(target)
}

#[cfg(target_os = "linux")]
fn manual_remove_target(
    state_dir: &Path,
    branch: &str,
    target: String,
    by_id: bool,
) -> Result<String> {
    let leases = live_leases(state_dir, branch)?;
    if leases.is_empty() {
        return Ok(target);
    }
    // Resolve the intended view before passing a dual-purpose ID/path to
    // the daemon. In particular, never let a relative ID resolve as a path
    // relative to the daemon's working directory.
    let views = fetch_branch_views(state_dir, branch)?;
    let view = views
        .iter()
        .find(|view| {
            if by_id {
                view.view_id == target
            } else {
                view.mountpoint == Path::new(&target)
            }
        })
        .with_context(|| format!("view '{target}' not found"))?;
    if leases
        .iter()
        .any(|lease| lease.view_id == view.view_id || lease.mountpoint == view.mountpoint)
    {
        bail!("view '{}' has an active lease", view.view_id);
    }
    Ok(checked_remove_path(&view.mountpoint, &views)?.to_owned())
}

#[cfg(target_os = "linux")]
fn remove_view_with_retry(
    state_dir: &Path,
    branch: &str,
    view: &ActiveViewInfo,
    views: &[ActiveViewInfo],
) -> Result<()> {
    let target = checked_remove_path(&view.mountpoint, views)?;
    let req = DaemonRequest::RemoveView {
        target: target.to_string(),
    };
    for attempt in 1..=REMOVE_RETRY_ATTEMPTS {
        match send_view_branch_daemon_request(state_dir, branch, &req)? {
            DaemonResponse::ViewRemoved {
                view_id,
                mountpoint,
            } if view_id == view.view_id && mountpoint == view.mountpoint => return Ok(()),
            DaemonResponse::Error { message }
                if attempt < REMOVE_RETRY_ATTEMPTS
                    && message.to_ascii_lowercase().contains("busy") =>
            {
                thread::sleep(REMOVE_RETRY_DELAY);
            }
            DaemonResponse::Error { message } => bail!("{message}"),
            other => bail!("unexpected daemon response: {other:?}"),
        }
    }
    unreachable!("last retry always returns")
}

#[cfg(target_os = "linux")]
struct ViewRunGuard<'a> {
    state_dir: &'a Path,
    branch: &'a str,
    view: &'a ActiveViewInfo,
    allocated: AllocatedViewDir,
    lease_path: Option<PathBuf>,
    creation_lock: Option<fs::File>,
}

#[cfg(target_os = "linux")]
impl ViewRunGuard<'_> {
    fn teardown(&mut self) -> Result<()> {
        // An early error may still hold the creation lock.
        let _lock = match self.creation_lock.take() {
            Some(lock) => lock,
            None => lock_view_changes(self.state_dir)?,
        };
        let views = fetch_branch_views(self.state_dir, self.branch)?;
        if !views
            .iter()
            .any(|v| v.view_id == self.view.view_id && v.mountpoint == self.view.mountpoint)
        {
            bail!("view has already been removed or replaced");
        }
        remove_view_with_retry(self.state_dir, self.branch, self.view, &views)?;
        self.allocated.cleanup();
        if let Some(path) = &self.lease_path {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
impl Drop for ViewRunGuard<'_> {
    fn drop(&mut self) {
        if let Err(err) = self.teardown() {
            localized!(
                eprintln,
                "warning: failed to tear down view '{}' at '{}': {} (run 'epochfs view prune' once idle)",
                "警告：清理视图“{}”（{}）失败，原因是 {}。请在空闲后运行 epochfs view prune。",
                self.view.view_id,
                self.view.mountpoint.display(),
                err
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
fn signal_command(child: &Child, isolated_group: bool, sig: i32) -> bool {
    let Ok(pid) = i32::try_from(child.id()) else {
        return false;
    };
    // Never allow kill(0, ...) or kill(-1, ...). Only address the group
    // created by process_group(0), and only before the child is reaped:
    // the group leader's PID cannot have been reused yet.
    if pid <= 1 {
        return false;
    }
    let target = if isolated_group { -pid } else { pid };
    // SAFETY: target is our unreaped child or its dedicated process group.
    unsafe { kill(target, sig) == 0 }
}

/// The leader stays unreaped until its group has stopped or we send the final KILL.
/// A signal-zero probe of the group would also count the zombie leader itself.
#[cfg(target_os = "linux")]
fn command_group_is_busy(leader: u32) -> bool {
    // Do not scan while the shell can still spawn children.
    if is_pid_alive(leader) {
        return true;
    }
    let Ok(entries) = fs::read_dir("/proc") else {
        // Without procfs, keep the group pinned for the full grace period.
        return true;
    };
    let group = leader.to_string();
    for entry in entries.flatten() {
        if !entry
            .file_name()
            .as_encoded_bytes()
            .iter()
            .all(u8::is_ascii_digit)
        {
            continue;
        }
        let Ok(stat) = fs::read(entry.path().join("stat")) else {
            continue;
        };
        // comm may contain spaces, ')' or non-UTF-8 bytes. The fields after the
        // last ')' start with state, ppid, pgrp.
        let Some(end) = stat.iter().rposition(|&byte| byte == b')') else {
            continue;
        };
        let Ok(tail) = std::str::from_utf8(&stat[end + 1..]) else {
            continue;
        };
        let mut fields = tail.split_ascii_whitespace();
        if !matches!(fields.next(), Some("Z" | "X" | "x")) && fields.nth(1) == Some(group.as_str())
        {
            return true;
        }
    }
    false
}

#[cfg(target_os = "linux")]
fn execute_view_run(
    locator: WorkspaceLocator,
    branch: Option<String>,
    actor: String,
    session: String,
    dir: Option<PathBuf>,
    view_id: Option<String>,
    command: Vec<OsString>,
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
    let _signals = SignalGuard::install()?;
    let lock = lock_view_changes(&ws.state_dir)?;
    let active_views = fetch_branch_views(&ws.state_dir, &target_branch)?;
    ensure_private_dir(&ws.state_dir.join(VIEW_LEASES_DIR), 0o700)?;
    let id = view_id.as_deref().unwrap_or(&session);
    check_view_reservation(&ws.state_dir, &target_branch, id, dir.as_deref())?;

    let allocated = match dir {
        Some(explicit) => {
            let validated = validate_view_dir_target(
                &explicit,
                &ws.meta.lower_dir,
                &ws.state_dir,
                &active_views,
            )?;
            AllocatedViewDir::reserve(validated, true)?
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
    let view = match send_view_branch_daemon_request(&ws.state_dir, &target_branch, &req) {
        Ok(DaemonResponse::ViewCreated { view }) => view,
        other => {
            allocated.cleanup();
            match other? {
                DaemonResponse::Error { message } => bail!("{message}"),
                response => bail!("unexpected daemon response: {response:?}"),
            }
        }
    };

    let mut guard = ViewRunGuard {
        state_dir: &ws.state_dir,
        branch: &target_branch,
        view: &view,
        allocated,
        lease_path: None,
        creation_lock: Some(lock),
    };
    let mut lease = ViewLease {
        view_id: view.view_id.clone(),
        branch: target_branch.clone(),
        mountpoint: view.mountpoint.clone(),
        owner_pid: std::process::id(),
        child_pid: None,
        created_at_ms: now_unix_ms(),
        created_dir: guard.allocated.created,
    };
    let lease_path = lease_file_path(&ws.state_dir, &target_branch, &view.view_id);
    lease.write(&lease_path)?;
    guard.lease_path = Some(lease_path.clone());
    let pending = PENDING_SIGNAL.swap(0, Ordering::SeqCst);
    if pending != 0 {
        return Ok((128 + pending) as u8);
    }

    let mut cmd = Command::new(&command[0]);
    cmd.args(&command[1..])
        .current_dir(&view.mountpoint)
        .env("PWD", &view.mountpoint)
        .env("EPOCHFS_WORKSPACE", &ws.meta.ws_id)
        .env("EPOCHFS_MOUNT", &view.mountpoint)
        .env("EPOCHFS_ACTOR", view.actor_id.as_str())
        .env("EPOCHFS_SESSION", view.session_id.as_str())
        .env("EPOCHFS_VIEW_ID", &view.view_id);

    // A shell can leave descendants holding the mount as their cwd.
    // Keep terminal jobs in the foreground group for normal job control.
    let isolated_group =
        !io::stdin().is_terminal() && !io::stdout().is_terminal() && !io::stderr().is_terminal();
    if isolated_group {
        cmd.process_group(0);
    }
    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn command {:?}", command[0]))?;
    let child_pid = child.id();
    lease.child_pid = Some(child_pid);
    if let Err(err) = lease.write(&lease_path) {
        if !signal_command(&child, isolated_group, SIG_KILL) {
            let _ = child.kill();
        }
        let _ = child.wait();
        return Err(err).context("failed to record child in view lease");
    }
    drop(guard.creation_lock.take());

    let mut forwarded_deadline: Option<Instant> = None;
    let status = loop {
        let sig = PENDING_SIGNAL.swap(0, Ordering::SeqCst);
        if sig != 0 && signal_command(&child, isolated_group, sig) {
            forwarded_deadline.get_or_insert_with(|| Instant::now() + SIGNAL_GRACE_TIMEOUT);
        }
        if forwarded_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            if !signal_command(&child, isolated_group, SIG_KILL) {
                child.kill()?;
            }
            break child.wait()?;
        }
        // try_wait reaps the shell. A surviving descendant may still need KILL,
        // and the group ID is safe to signal only while we own the unreaped child.
        if isolated_group && forwarded_deadline.is_some() && command_group_is_busy(child_pid) {
            thread::sleep(Duration::from_millis(50));
            continue;
        }
        if let Some(st) = child.try_wait()? {
            break st;
        }
        thread::sleep(Duration::from_millis(15));
    };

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
) -> Result<u8> {
    let ws = resolve_workspace(&locator)?;
    let target_branch = ws.target_branch(branch)?;
    let lock = lock_view_changes(&ws.state_dir)?;
    let active_views = fetch_branch_views(&ws.state_dir, &target_branch)?;
    let mut leases = load_leases(&ws.state_dir)?;
    leases.retain(|(_, lease)| lease.branch == target_branch);
    let busy = live_mountpoints(&active_views)?;
    let mut pruned = Vec::new();
    let mut kept = Vec::new();
    let mut stale_leases_removed = Vec::new();
    let mut errors = Vec::new();

    for v in &active_views {
        let matches =
            |lease: &ViewLease| lease.view_id == v.view_id && lease.mountpoint == v.mountpoint;
        let reason = if v.is_primary {
            Some("primary")
        } else if leases
            .iter()
            .any(|(_, lease)| matches(lease) && lease.is_live())
        {
            Some("active_lease")
        } else if busy.contains(v.mountpoint.as_path()) {
            Some("live_proc_ref")
        } else {
            None
        };
        if let Some(reason) = reason {
            kept.push(json!({
                "view_id": v.view_id,
                "mountpoint": v.mountpoint,
                "reason": reason,
            }));
            continue;
        }

        let matched = leases.iter().any(|(_, lease)| matches(lease));
        if !dry_run {
            if let Err(err) =
                remove_view_with_retry(&ws.state_dir, &target_branch, v, &active_views)
            {
                errors.push(json!({"view_id": v.view_id, "mountpoint": v.mountpoint, "error": err.to_string()}));
                continue;
            }
            for (path, lease) in leases.iter().filter(|(_, lease)| matches(lease)) {
                if let Some(created) = lease.created_dir {
                    created.remove_if_unchanged(&v.mountpoint);
                }
                if let Err(err) = fs::remove_file(path) {
                    errors.push(json!({"view_id": lease.view_id, "error": err.to_string()}));
                }
            }
        }
        pruned.push(json!({
            "view_id": v.view_id,
            "mountpoint": v.mountpoint,
            "reason": if matched { "dead_lease" } else { "unleased_idle" },
        }));
    }

    for (path, lease) in &leases {
        if active_views
            .iter()
            .any(|v| v.view_id == lease.view_id && v.mountpoint == lease.mountpoint)
            || lease.is_live()
        {
            continue;
        }
        // Stale lease paths are untrusted and may have been repurposed.
        // Only remove the lease itself, never its recorded mountpoint.
        if !dry_run && let Err(err) = fs::remove_file(path) {
            errors.push(json!({"view_id": lease.view_id, "error": err.to_string()}));
            continue;
        }
        stale_leases_removed.push(lease.view_id.clone());
    }

    drop(lock);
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
        localized!(
            println,
            "{}view prune (branch={}): pruned={}, kept={}, stale_leases_removed={}, errors={}",
            "{}视图清理（分支={}）：清理={}，保留={}，过期租约={}，错误={}",
            mode,
            target_branch,
            pruned.len(),
            kept.len(),
            stale_leases_removed.len(),
            errors.len()
        );
    }
    Ok(u8::from(!errors.is_empty()))
}

#[cfg(target_os = "linux")]
pub fn run_view(cmd: ViewCommand) -> Result<u8> {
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
            let _lock = lock_view_changes(&ws.state_dir)?;
            let mountpoint = absolutize_client_path(dir)?;
            check_view_reservation(
                &ws.state_dir,
                &target_branch,
                view_id.as_deref().unwrap_or(&session),
                Some(&mountpoint),
            )?;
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
                    Ok(0)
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
                    return Ok(0);
                }
                let views = fetch_branch_views(&ws.state_dir, "main")?;
                print_views_output(&views, json_out)?;
                return Ok(0);
            }

            let target_branch = ws.target_branch(branch)?;
            let views = fetch_branch_views(&ws.state_dir, &target_branch)?;
            print_views_output(&views, json_out)?;
            Ok(0)
        }
        ViewCommand::Remove {
            locator,
            branch,
            dir,
            view_id,
            json: json_out,
        } => {
            let ws = resolve_workspace(&locator)?;
            let _lock = lock_view_changes(&ws.state_dir)?;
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

            let by_id = view_id.is_some();
            let target = match (dir, view_id) {
                (Some(d), None) => resolve_remove_dir_target(d)?,
                (None, Some(id)) => {
                    validate_identity_flag("--view-id", &id)?;
                    id
                }
                _ => bail!("specify exactly one of --dir or --view-id"),
            };

            let target = manual_remove_target(&ws.state_dir, &target_branch, target, by_id)?;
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
                    Ok(0)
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
        } => execute_view_run(locator, branch, actor, session, dir, view_id, command),
        ViewCommand::Prune {
            locator,
            branch,
            dry_run,
            json: json_out,
        } => execute_view_prune(locator, branch, dry_run, json_out),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn run_view(cmd: ViewCommand) -> Result<u8> {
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
        assert!(alloc.dir.is_dir());
        alloc.cleanup();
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
    #[cfg(target_os = "linux")]
    #[test]
    fn leases_are_branch_scoped_and_safe_for_arbitrary_ids() {
        let state = Path::new("/state");
        let main = lease_file_path(state, "main", "demo");
        let fork = lease_file_path(state, "fork", "demo");
        assert_ne!(main, fork);
        assert_eq!(main, state.join("view_leases/demo.json"));
        for id in ["/absolute", "../s", "..", "foo/bar", "测试"] {
            let path = lease_file_path(state, "main", id);
            assert_eq!(path.parent().unwrap(), state.join(VIEW_LEASES_DIR));
            assert_ne!(
                path,
                lease_file_path(state, "main", &sanitize_path_segment(id))
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn view_run_keeps_non_utf8_arguments_and_child_options() {
        use clap::Parser;
        use std::os::unix::ffi::OsStringExt;
        let raw = OsString::from_vec(vec![0xff]);
        let mut args: Vec<OsString> = [
            "epochfs",
            "view",
            "run",
            "--actor",
            "actor",
            "--session",
            "s",
            "--",
            "tool",
            "--lang",
            "child",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        args.push(raw.clone());
        let parsed = crate::Cli::try_parse_from(args).unwrap();
        let crate::Command::View {
            action: ViewCommand::Run { command, .. },
        } = parsed.command
        else {
            panic!("expected view run")
        };
        assert_eq!(
            command,
            vec!["tool".into(), "--lang".into(), "child".into(), raw]
        );
    }
}
