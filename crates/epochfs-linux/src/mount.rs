//! Mount path validation, stale-mount cleanup, foreground FUSE session lifecycle,
//! and multi-view `<state_dir>/daemon.sock` control protocol.

use std::collections::HashSet;
use std::ffi::CString;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use epochfs_core::cas::CasStore;
use epochfs_core::ensure_private_dir;
use epochfs_core::merge::commit::PreparedMerge;
pub use epochfs_core::model::ConflictMode;
use epochfs_core::model::{
    ActorId, ConflictKeepStrategy, EpochError, RelPath, Result, SessionId, TrustLevel,
};
use epochfs_core::platform::{AttributionProbe, VfsSessionHost, ViewMountSpec};
use epochfs_core::runtime::validate_ws_id;
pub use epochfs_core::runtime::{
    ActiveViewInfo, DaemonRequest, DaemonResponse, parse_epochfs_mountinfo, unescape_mountinfo_path,
};
use epochfs_core::version::RestoreOptions;
use epochfs_core::wal_meta::Journal;
use epochfs_core::workspace::{
    paths_overlap, validate_lower_dir_basic,
    validate_state_dir_placement_for_branch as core_validate_state_dir_placement_for_branch,
};
use fuser::{Session, SessionUnmounter};
use nix::sys::signal::{SigSet, SigmaskHow, Signal, pthread_sigmask};
use nix::sys::statfs::{EXT4_SUPER_MAGIC, statfs};

pub use crate::LinuxBackingIo;
use crate::cache::LinuxFuseCacheInvalidator;
pub use crate::fuse_fs::TtlPolicy;
use crate::fuse_fs::{EpochFuseFs, InterceptConfig, SharedInterceptRuntime, mount_options};
use crate::proc_probe::{LinuxAttributionProbe, ViewKind, ViewRegistration};

const DAEMON_SOCK_NAME: &str = "daemon.sock";
const DAEMON_SERVER_IO_TIMEOUT: Duration = Duration::from_secs(5);
const DAEMON_CLIENT_IO_TIMEOUT: Duration = Duration::from_secs(15);
/// A merge reads and writes every changed file before it answers.
const MERGE_CLIENT_IO_TIMEOUT: Duration = Duration::from_secs(10 * 60);
/// Keeps the answer to `SettleForMerge` within one frame.
const MAX_LISTED_UNSAVED: usize = 100;
const DAEMON_ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(200);
const RELEASE_FENCE_TIMEOUT: Duration = Duration::from_secs(5);

/// Opens the root of each FUSE mount in a forked child and waits until the child is done, at most
/// `timeout`.
///
/// The daemon must not make such a request itself. If it is killed after reading its own request,
/// the requesting thread waits for an answer uninterruptibly, keeps the process and thereby
/// `/dev/fuse` open, and the kernel never aborts the connection: the daemon cannot die and keeps
/// the workspace locked. The child holds none of the daemon's descriptors, so the connection is
/// aborted as soon as the daemon dies, which ends the child's request too.
fn open_roots_in_child(mountpoints: &[PathBuf], timeout: Duration) {
    let roots: Vec<CString> = mountpoints
        .iter()
        .filter_map(|m| CString::new(m.as_os_str().as_bytes()).ok())
        .collect();
    if roots.is_empty() {
        return;
    }
    // SAFETY: `sysconf` has no preconditions.
    let max_fd = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) }.clamp(1024, 1 << 20) as libc::c_int;
    // SAFETY: this process has several threads, so until `_exit` the child makes only
    // async-signal-safe calls and does not allocate; `roots` was built before the fork.
    let pid = unsafe { libc::fork() };
    if pid == 0 {
        unsafe {
            if libc::syscall(libc::SYS_close_range, 0, libc::c_uint::MAX, 0) != 0 {
                for fd in 0..max_fd {
                    libc::close(fd);
                }
            }
            for root in &roots {
                let fd = libc::open(root.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY);
                if fd >= 0 {
                    libc::close(fd);
                }
            }
            libc::_exit(0);
        }
    }
    if pid < 0 {
        return;
    }
    let deadline = Instant::now() + timeout;
    loop {
        // SAFETY: `pid` is our own child and has not been reaped yet; a null status is allowed.
        match unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) } {
            0 if Instant::now() < deadline => thread::sleep(Duration::from_micros(200)),
            0 => break,
            _ => return,
        }
    }
    // The view does not answer. Reap the child in the background, whenever its request ends.
    let _ = thread::Builder::new()
        .name("epochfs-fence-reap".to_string())
        .spawn(move || {
            // SAFETY: as above; nothing else waits for this child.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
                libc::waitpid(pid, std::ptr::null_mut(), 0);
            }
        });
}
const MAX_DAEMON_FRAME_BYTES: u64 = 64 * 1024;
const UNIX_PATH_DIRECT_MAX: usize = 96;

/// Lifecycle hooks invoked when secondary views are registered or unregistered.
pub struct MultiViewCallbacks {
    pub on_register_view: Box<dyn Fn(&ActiveViewInfo) + Send + Sync>,
    pub on_unregister_view: Box<dyn Fn(&str) + Send + Sync>,
}

impl Default for MultiViewCallbacks {
    fn default() -> Self {
        Self {
            on_register_view: Box::new(|_| {}),
            on_unregister_view: Box::new(|_| {}),
        }
    }
}

impl std::fmt::Debug for MultiViewCallbacks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiViewCallbacks").finish_non_exhaustive()
    }
}

/// Returns the control socket path `<state_dir>/daemon.sock`.
#[must_use]
pub fn daemon_socket_path(state_dir: &Path) -> PathBuf {
    state_dir.join(DAEMON_SOCK_NAME)
}

/// Returns the control socket path for `branch`: `<state_dir>/daemon.sock` for `"main"`,
/// or `<state_dir>/sockets/<branch>.sock` for forked branches.
#[must_use]
pub fn daemon_socket_for_branch(state_dir: &Path, branch: &str) -> PathBuf {
    if branch == "main" {
        daemon_socket_path(state_dir)
    } else {
        state_dir.join("sockets").join(format!("{branch}.sock"))
    }
}

fn send_daemon_request_at(
    sock_dir: &Path,
    sock_name: &str,
    req: &DaemonRequest,
) -> Result<DaemonResponse> {
    let mut stream = connect_unix_socket(sock_dir, sock_name)?;
    verify_peer_uid(&stream)?;
    let timeout = match req {
        DaemonRequest::Merge { .. } => MERGE_CLIENT_IO_TIMEOUT,
        _ => DAEMON_CLIENT_IO_TIMEOUT,
    };
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(DAEMON_CLIENT_IO_TIMEOUT));

    let mut payload = serde_json::to_string(req)?;
    payload.push('\n');
    stream.write_all(payload.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream.take(MAX_DAEMON_FRAME_BYTES));
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Err(EpochError::Platform(
            "daemon closed control socket without sending a response".to_string(),
        ));
    }
    let resp: DaemonResponse = serde_json::from_str(line.trim_end())?;
    Ok(resp)
}

/// Sends a single-line JSON [`DaemonRequest`] to `<state_dir>/daemon.sock` and awaits a [`DaemonResponse`].
pub fn send_daemon_request(state_dir: &Path, req: &DaemonRequest) -> Result<DaemonResponse> {
    send_branch_daemon_request(state_dir, "main", req)
}

/// Sends a single-line JSON [`DaemonRequest`] to the control socket for `branch` and awaits a [`DaemonResponse`].
pub fn send_branch_daemon_request(
    state_dir: &Path,
    branch: &str,
    req: &DaemonRequest,
) -> Result<DaemonResponse> {
    validate_ws_id(branch)?;
    let sock_path = daemon_socket_for_branch(state_dir, branch);
    let sock_dir = sock_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(state_dir);
    let sock_name = sock_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(DAEMON_SOCK_NAME);
    send_daemon_request_at(sock_dir, sock_name, req)
}

fn collect_branch_sockets(state_dir: &Path) -> Vec<(String, PathBuf, String)> {
    let mut sockets = Vec::new();
    if fs::symlink_metadata(daemon_socket_path(state_dir)).is_ok() {
        sockets.push((
            "main".to_string(),
            state_dir.to_path_buf(),
            DAEMON_SOCK_NAME.to_string(),
        ));
    }

    let sockets_dir = state_dir.join("sockets");
    if let Ok(meta) = fs::symlink_metadata(&sockets_dir)
        && !meta.file_type().is_symlink()
        && meta.is_dir()
        && let Ok(entries) = fs::read_dir(&sockets_dir)
    {
        let mut forked = Vec::new();
        for entry in entries.flatten() {
            let entry_path = entry.path();
            let Ok(entry_meta) = fs::symlink_metadata(&entry_path) else {
                continue;
            };
            if entry_meta.file_type().is_symlink() || entry_meta.is_dir() {
                continue;
            }
            let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(branch_name) = file_name.strip_suffix(".sock") else {
                continue;
            };
            if branch_name == "main" || validate_ws_id(branch_name).is_err() {
                continue;
            }
            forked.push((branch_name.to_string(), sockets_dir.clone(), file_name));
        }
        forked.sort_by(|a, b| a.0.cmp(&b.0));
        sockets.extend(forked);
    }

    sockets
}

/// Queries active workspace views across `"main"` (`<state_dir>/daemon.sock`) and any active
/// `<state_dir>/sockets/<branch>.sock` daemons, skipping unreachable/stale sockets cleanly.
/// Returns `None` if no daemon is reachable.
#[must_use]
pub fn query_daemon_views(state_dir: &Path) -> Option<Vec<ActiveViewInfo>> {
    let mut all_views = Vec::new();
    let mut any_reachable = false;
    for (_branch, sock_dir, sock_name) in collect_branch_sockets(state_dir) {
        if let Ok(DaemonResponse::Views { views }) =
            send_daemon_request_at(&sock_dir, &sock_name, &DaemonRequest::ListViews)
        {
            any_reachable = true;
            all_views.extend(views);
        }
    }
    any_reachable.then_some(all_views)
}

/// Discovers which mounted branch daemon serves `canon_mnt` by checking `"main"`'s `daemon.sock`
/// and `<state_dir>/sockets/<branch>.sock` via `ListViews` and `Ping`.
#[must_use]
pub fn discover_mounted_branch_for_mountpoint(
    state_dir: &Path,
    canon_mnt: &Path,
) -> Option<String> {
    let target_mnt = fs::canonicalize(canon_mnt).unwrap_or_else(|_| canon_mnt.to_path_buf());
    for (_branch, sock_dir, sock_name) in collect_branch_sockets(state_dir) {
        let Ok(DaemonResponse::Views { views }) =
            send_daemon_request_at(&sock_dir, &sock_name, &DaemonRequest::ListViews)
        else {
            continue;
        };
        if !views
            .iter()
            .any(|v| v.mountpoint == target_mnt || v.mountpoint == canon_mnt)
        {
            continue;
        }
        if let Ok(DaemonResponse::Pong { branch, .. }) =
            send_daemon_request_at(&sock_dir, &sock_name, &DaemonRequest::Ping)
        {
            return Some(branch);
        }
    }
    None
}

fn reject_control_chars(label: &str, value: &str) -> Result<()> {
    if value.chars().any(char::is_control) {
        return Err(EpochError::InvalidArgument(format!(
            "{label} must not contain control characters"
        )));
    }
    if value.trim().is_empty() {
        return Err(EpochError::InvalidArgument(format!(
            "{label} must not be empty"
        )));
    }
    Ok(())
}

/// Linux [`VfsSessionHost`] adapter managing per-session workspace mount views over
/// per-branch control sockets (`<state_dir>/daemon.sock` or `<state_dir>/sockets/<branch>.sock`)
/// with direct `fusermount3 -u` fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinuxVfsHost {
    state_dir: PathBuf,
    branch: String,
}

impl LinuxVfsHost {
    /// Creates a [`LinuxVfsHost`] bound to `state_dir` on the `"main"` branch.
    #[must_use]
    pub fn new(state_dir: impl Into<PathBuf>) -> Self {
        Self {
            state_dir: state_dir.into(),
            branch: "main".to_string(),
        }
    }

    /// Creates a [`LinuxVfsHost`] bound to `state_dir` and a specific `branch`.
    pub fn for_branch(state_dir: impl Into<PathBuf>, branch: &str) -> Result<Self> {
        validate_ws_id(branch)?;
        Ok(Self {
            state_dir: state_dir.into(),
            branch: branch.to_string(),
        })
    }

    /// Returns the workspace `state_dir` managed by this host.
    #[must_use]
    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    /// Returns the branch name targeted by this host.
    #[must_use]
    pub fn branch(&self) -> &str {
        &self.branch
    }
}

impl VfsSessionHost for LinuxVfsHost {
    fn mount(&self, spec: &ViewMountSpec) -> Result<()> {
        reject_control_chars("view_id", &spec.view_id)?;
        reject_control_chars("actor_id", spec.default_actor.as_str())?;
        reject_control_chars("session_id", spec.default_session.as_str())?;
        if spec.mount_point.as_os_str().is_empty() {
            return Err(EpochError::InvalidArgument(
                "mount_point must not be empty".to_string(),
            ));
        }
        let mountpoint = if spec.mount_point.is_relative() {
            std::env::current_dir()
                .map_err(|e| EpochError::InvalidArgument(format!("cannot read current dir: {e}")))?
                .join(&spec.mount_point)
        } else {
            spec.mount_point.clone()
        };
        let req = DaemonRequest::CreateView {
            view_id: Some(spec.view_id.clone()),
            mountpoint,
            actor_id: spec.default_actor.clone(),
            session_id: spec.default_session.clone(),
        };
        match send_branch_daemon_request(&self.state_dir, &self.branch, &req)? {
            DaemonResponse::ViewCreated { .. } => Ok(()),
            DaemonResponse::Error { message } => Err(EpochError::InvalidArgument(message)),
            other => Err(EpochError::Platform(format!(
                "unexpected daemon response to CreateView: {other:?}"
            ))),
        }
    }

    fn unmount(&self, mount_point: &Path) -> Result<()> {
        if mount_point.as_os_str().is_empty() {
            return Err(EpochError::InvalidArgument(
                "mount_point must not be empty".to_string(),
            ));
        }
        let abs = if mount_point.is_relative() {
            std::env::current_dir()
                .map(|cwd| cwd.join(mount_point))
                .unwrap_or_else(|_| mount_point.to_path_buf())
        } else {
            mount_point.to_path_buf()
        };
        let canon_or_abs = fs::canonicalize(&abs).unwrap_or(abs);
        let target_branch = if self.branch != "main" {
            fs::symlink_metadata(daemon_socket_for_branch(&self.state_dir, &self.branch))
                .ok()
                .map(|_| self.branch.clone())
        } else {
            discover_mounted_branch_for_mountpoint(&self.state_dir, &canon_or_abs).or_else(|| {
                fs::symlink_metadata(daemon_socket_path(&self.state_dir))
                    .ok()
                    .map(|_| "main".to_string())
            })
        };

        if let Some(branch) = target_branch {
            let target = canon_or_abs.to_string_lossy().into_owned();
            match send_branch_daemon_request(
                &self.state_dir,
                &branch,
                &DaemonRequest::RemoveView { target },
            ) {
                Ok(DaemonResponse::ViewRemoved { .. }) => return Ok(()),
                Ok(DaemonResponse::Error { message }) => {
                    if message.contains("cannot remove primary view")
                        || message.ends_with("not found")
                    {
                        return unmount(mount_point);
                    }
                    return Err(EpochError::Platform(message));
                }
                Ok(other) => {
                    return Err(EpochError::Platform(format!(
                        "unexpected daemon response to RemoveView: {other:?}"
                    )));
                }
                Err(EpochError::Io(ref io_err))
                    if matches!(
                        io_err.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    return unmount(mount_point);
                }
                Err(err) => return Err(err),
            }
        }
        unmount(mount_point)
    }
}

/// Validates that `lower` is an existing directory on native Linux `ext4` (not under `/mnt/<letter>/`).
pub fn validate_lower_dir(lower: &Path) -> Result<PathBuf> {
    let canon = validate_lower_dir_basic(lower)?;
    if is_wsl_drvfs_path(&canon) {
        return Err(EpochError::InvalidArgument(format!(
            "lower dir '{}' must not be under /mnt/<letter>/ (must use native ext4)",
            canon.display()
        )));
    }
    let st = statfs(&canon)
        .map_err(|e| EpochError::Platform(format!("statfs '{}': {e}", canon.display())))?;
    if st.filesystem_type() != EXT4_SUPER_MAGIC {
        return Err(EpochError::InvalidArgument(format!(
            "lower dir '{}' must reside on native ext4",
            canon.display()
        )));
    }
    Ok(canon)
}

/// Validates `lower` and `mnt` for mounting, cleaning up a stale `ENOTCONN` mount once if found.
pub fn validate_mount_paths(lower: &Path, mnt: &Path) -> Result<(PathBuf, PathBuf)> {
    let canon_lower = validate_lower_dir(lower)?;
    let canon_mnt = with_stale_recovery(mnt, || fs::canonicalize(mnt))?;
    if !canon_mnt.is_dir() {
        return Err(EpochError::InvalidArgument(format!(
            "mountpoint is not a directory: {}",
            canon_mnt.display()
        )));
    }
    if canon_lower.starts_with(&canon_mnt) || canon_mnt.starts_with(&canon_lower) {
        return Err(EpochError::InvalidArgument(format!(
            "lower '{}' and mountpoint '{}' must not be nested",
            canon_lower.display(),
            canon_mnt.display()
        )));
    }
    if with_stale_recovery(&canon_mnt, || fs::read_dir(&canon_mnt))?
        .next()
        .is_some()
    {
        return Err(EpochError::InvalidArgument(format!(
            "mountpoint '{}' must be an empty directory",
            canon_mnt.display()
        )));
    }
    Ok((canon_lower, canon_mnt))
}

/// Canonicalizes `state_dir` (even if missing) and rejects overlap with `lower` or `mnt`.
pub fn validate_state_dir_placement(
    state_dir: &Path,
    lower: &Path,
    mnt: Option<&Path>,
) -> Result<PathBuf> {
    validate_state_dir_placement_for_branch(state_dir, lower, mnt, "main")
}

/// Branch-aware variant of [`validate_state_dir_placement`].
///
/// For `"main"`, rejects any overlap between `state_dir` and `lower` or `mnt`.
/// For a forked branch (`branch != "main"`), permits `lower` to be the branch's own
/// materialized fork directory `<state_dir>/forks/<branch>` while still rejecting any
/// other overlap with `lower` or any overlap with `mnt`.
pub fn validate_state_dir_placement_for_branch(
    state_dir: &Path,
    lower: &Path,
    mnt: Option<&Path>,
    branch: &str,
) -> Result<PathBuf> {
    let canon_mnt = match mnt {
        Some(m) => Some(with_stale_recovery(m, || fs::canonicalize(m))?),
        None => None,
    };
    core_validate_state_dir_placement_for_branch(state_dir, lower, canon_mnt.as_deref(), branch)
}

/// Mounts pass-through `EpochFuseFs` at `mnt`, handles `SIGINT`/`SIGTERM`, writes `ready_file`, and runs until unmounted.
pub fn run_mount(lower: &Path, mnt: &Path, ws_id: &str, ready_file: Option<&Path>) -> Result<()> {
    validate_ws_id(ws_id)?;
    run_session(
        || Ok(EpochFuseFs::new(lower.to_path_buf())),
        mnt,
        ws_id,
        ready_file,
    )
}

/// Builds a [`LinuxAttributionProbe`] pre-registered with the `"primary"` mount view and
/// matching [`MultiViewCallbacks`] for dynamic secondary view registration/unregistration.
pub fn build_multiview_probe(
    primary_mnt: &Path,
    runtime_dir: Option<PathBuf>,
    primary_isolated: Option<(ActorId, SessionId)>,
) -> Result<(Arc<LinuxAttributionProbe>, MultiViewCallbacks)> {
    let probe = match runtime_dir {
        Some(dir) => Arc::new(LinuxAttributionProbe::new(dir)),
        None => Arc::new(LinuxAttributionProbe::with_default_runtime()?),
    };

    let primary_is_isolated = primary_isolated.is_some();
    let (primary_kind, default_actor, default_session) = match primary_isolated {
        Some((actor, session)) => {
            reject_control_chars("primary isolated actor_id", actor.as_str())?;
            reject_control_chars("primary isolated session_id", session.as_str())?;
            (ViewKind::IsolatedSession, actor, session)
        }
        None => (
            ViewKind::PrimaryShared,
            ActorId::new("user:local"),
            SessionId::new("local"),
        ),
    };

    let mount_point = fs::canonicalize(primary_mnt).unwrap_or_else(|_| primary_mnt.to_path_buf());
    probe.register_view(ViewRegistration {
        view_id: "primary".to_string(),
        mount_point,
        kind: primary_kind,
        default_actor,
        default_session,
    });

    let probe_reg = Arc::clone(&probe);
    let probe_unreg = Arc::clone(&probe);
    let callbacks = MultiViewCallbacks {
        on_register_view: Box::new(move |info| {
            if reject_control_chars("view_id", &info.view_id).is_err()
                || reject_control_chars("actor_id", info.actor_id.as_str()).is_err()
                || reject_control_chars("session_id", info.session_id.as_str()).is_err()
            {
                return;
            }
            let kind = if info.is_primary {
                if primary_is_isolated
                    || probe_reg
                        .get_view(&info.view_id)
                        .is_some_and(|existing| existing.kind == ViewKind::IsolatedSession)
                {
                    ViewKind::IsolatedSession
                } else {
                    ViewKind::PrimaryShared
                }
            } else {
                ViewKind::IsolatedSession
            };
            probe_reg.register_view(ViewRegistration {
                view_id: info.view_id.clone(),
                mount_point: info.mountpoint.clone(),
                kind,
                default_actor: info.actor_id.clone(),
                default_session: info.session_id.clone(),
            });
        }),
        on_unregister_view: Box::new(move |view_id| {
            probe_unreg.unregister_view(view_id);
        }),
    };

    Ok((probe, callbacks))
}

/// Mounts write-intercepted `EpochFuseFs` at `mnt`, exposes `<state_dir>/daemon.sock`,
/// handles `SIGINT`/`SIGTERM`, writes `ready_file`, and runs until unmounted.
pub fn run_mount_intercepted(
    lower: &Path,
    mnt: &Path,
    ws_id: &str,
    ready_file: Option<&Path>,
    journal: Journal,
    cas: CasStore,
    cfg: InterceptConfig,
) -> Result<()> {
    validate_ws_id(ws_id)?;
    let (probe, callbacks) = build_multiview_probe(mnt, None, None)?;
    run_mount_multiview(
        lower, mnt, ws_id, ready_file, journal, cas, cfg, probe, callbacks,
    )
}

struct SecondaryViewSession {
    unmounter: SessionUnmounter,
    join_handle: std::thread::JoinHandle<io::Result<()>>,
}

struct ManagedView {
    info: ActiveViewInfo,
    session: Option<SecondaryViewSession>,
}

struct DaemonControlState {
    cache: Option<Arc<LinuxFuseCacheInvalidator>>,
    ws_id: String,
    canon_lower: PathBuf,
    state_dir: PathBuf,
    branch: String,
    shared: Arc<SharedInterceptRuntime>,
    callbacks: MultiViewCallbacks,
    views: Mutex<Vec<ManagedView>>,
}

impl DaemonControlState {
    fn active_fuse_mountpoints_from_mountinfo(&self) -> Option<HashSet<PathBuf>> {
        active_fuse_mountpoints_from_mountinfo(Some(&self.ws_id))
    }

    fn is_mountpoint_currently_mounted(&self, mountpoint: &Path) -> bool {
        is_mountpoint_currently_mounted(mountpoint, Some(&self.ws_id))
    }

    fn wait_briefly_for_unmounted_exit(&self, target_view_id: Option<&str>) {
        for _ in 0..125 {
            let Some(mounted_set) = self.active_fuse_mountpoints_from_mountinfo() else {
                break;
            };
            let any_stopping = {
                let guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
                guard.iter().any(|v| {
                    !v.info.is_primary
                        && target_view_id.is_none_or(|id| v.info.view_id == id)
                        && !mounted_set.contains(&v.info.mountpoint)
                        && v.session
                            .as_ref()
                            .is_some_and(|s| !s.join_handle.is_finished())
                })
            };
            if !any_stopping {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn prune_externally_unmounted_views(&self) {
        self.wait_briefly_for_unmounted_exit(None);
        let Some(mounted_set) = self.active_fuse_mountpoints_from_mountinfo() else {
            return;
        };
        let mut stale_entries = Vec::new();
        {
            let mut guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
            let mut idx = 0;
            while idx < guard.len() {
                let can_reclaim = !guard[idx].info.is_primary
                    && !mounted_set.contains(&guard[idx].info.mountpoint)
                    && guard[idx]
                        .session
                        .as_ref()
                        .is_none_or(|s| s.join_handle.is_finished());
                if can_reclaim {
                    stale_entries.push(guard.remove(idx));
                } else {
                    idx += 1;
                }
            }
        }
        for entry in stale_entries {
            if let Some(sec) = entry.session {
                let _ = sec.join_handle.join();
            }
            (self.callbacks.on_unregister_view)(&entry.info.view_id);
        }
    }

    fn handle_request(&self, req: DaemonRequest) -> DaemonResponse {
        let res = match req {
            DaemonRequest::Ping => Ok(DaemonResponse::Pong {
                pid: std::process::id(),
                ws_id: self.ws_id.clone(),
                lower_dir: self.canon_lower.clone(),
                branch: self.branch.clone(),
            }),
            DaemonRequest::ListViews => {
                self.prune_externally_unmounted_views();
                let guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
                let views = guard.iter().map(|v| v.info.clone()).collect();
                Ok(DaemonResponse::Views { views })
            }
            DaemonRequest::LockMetrics => Ok(DaemonResponse::LockMetrics {
                metrics: self.shared.engine().lock_stats(),
            }),
            DaemonRequest::CreateView {
                view_id,
                mountpoint,
                actor_id,
                session_id,
            } => self.handle_create_view(view_id, mountpoint, actor_id, session_id),
            DaemonRequest::RemoveView { target } => self.handle_remove_view(&target),
            DaemonRequest::Flush => self
                .shared
                .flush_coalescer()
                .map(|()| DaemonResponse::Flushed)
                .map_err(|e| e.to_string()),
            DaemonRequest::FlushReadSets => self
                .shared
                .flush_pending_readsets_sync()
                .map(|()| DaemonResponse::Flushed)
                .map_err(|e| e.to_string()),
            DaemonRequest::CheckpointCreate {
                name,
                note,
                actor_id,
                session_id,
            } => self.handle_checkpoint_create(name, note, actor_id, session_id),
            DaemonRequest::Restore {
                rev,
                paths,
                force,
                is_rollback,
                actor_id,
                session_id,
            } => self.handle_restore(rev, paths, force, is_rollback, actor_id, session_id),
            DaemonRequest::ResolveConflict {
                conflict,
                strategy,
                force,
                actor_id,
                session_id,
            } => self.handle_resolve_conflict(conflict, strategy, force, actor_id, session_id),
            DaemonRequest::SettleForMerge => self.handle_settle_for_merge(),
            DaemonRequest::Merge { merge_id } => self.handle_merge(&merge_id),
        };
        res.unwrap_or_else(|message| DaemonResponse::Error { message })
    }

    fn validate_optional_actor_session(
        actor_id: Option<ActorId>,
        session_id: Option<SessionId>,
    ) -> std::result::Result<(Option<ActorId>, Option<SessionId>), String> {
        if let Some(ref actor) = actor_id {
            reject_control_chars("actor_id", actor.as_str()).map_err(|e| e.to_string())?;
        }
        if let Some(ref session) = session_id {
            reject_control_chars("session_id", session.as_str()).map_err(|e| e.to_string())?;
        }
        Ok((actor_id, session_id))
    }

    fn resolve_optional_actor(
        actor_id: Option<ActorId>,
        session_id: Option<SessionId>,
        default_session: &str,
    ) -> std::result::Result<Option<(ActorId, SessionId)>, String> {
        let (actor_id, session_id) = Self::validate_optional_actor_session(actor_id, session_id)?;
        Ok(match (actor_id, session_id) {
            (Some(a), Some(s)) => Some((a, s)),
            (Some(a), None) => Some((a, SessionId::new(default_session))),
            (None, Some(s)) => Some((ActorId::new("system:epochfs"), s)),
            (None, None) => None,
        })
    }

    fn check_view_conflicts(
        &self,
        resolved_view_id: &str,
        candidate_mnt: Option<&Path>,
    ) -> std::result::Result<(), String> {
        let guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
        if guard.iter().any(|v| v.info.view_id == resolved_view_id) {
            return Err(format!("view_id '{resolved_view_id}' already exists"));
        }
        if let Some(mnt) = candidate_mnt
            && let Some(existing) = guard
                .iter()
                .find(|v| paths_overlap(mnt, &v.info.mountpoint))
        {
            return Err(format!(
                "view mountpoint '{}' overlaps with active view '{}' at '{}'",
                mnt.display(),
                existing.info.view_id,
                existing.info.mountpoint.display()
            ));
        }
        Ok(())
    }

    fn handle_checkpoint_create(
        &self,
        name: String,
        note: Option<String>,
        actor_id: Option<ActorId>,
        session_id: Option<SessionId>,
    ) -> std::result::Result<DaemonResponse, String> {
        let actor = Self::resolve_optional_actor(actor_id, session_id, "checkpoint")?;
        let checkpoint = self
            .shared
            .create_checkpoint_live(&name, note, actor)
            .map_err(|e| e.to_string())?;
        Ok(DaemonResponse::CheckpointCreated { checkpoint })
    }

    /// Waits until every live view has processed the file closes that already returned.
    ///
    /// The kernel sends `FUSE_RELEASE` asynchronously: `close()` returns once the request is
    /// queued, not once the handle is dropped here. A request on `daemon.sock` could overtake it
    /// and be refused for a file nobody has open. Each view serves its queue in order on a single
    /// thread, so when a synchronous request (`FUSE_OPENDIR` on the root) sent now is answered, the
    /// releases queued before it are done. Handles that are really open still block the restore.
    ///
    /// Must be called without core locks, because the views need them to answer. The wait is
    /// bounded, so a view that no longer answers cannot hang the control thread; the handle check
    /// under the restore barrier stays authoritative either way.
    fn wait_for_queued_releases(&self) {
        let mountpoints: Vec<PathBuf> = {
            let guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
            guard.iter().map(|v| v.info.mountpoint.clone()).collect()
        };
        open_roots_in_child(&mountpoints, RELEASE_FENCE_TIMEOUT);
    }

    fn handle_restore(
        &self,
        rev: String,
        paths: Vec<RelPath>,
        force: bool,
        is_rollback: bool,
        actor_id: Option<ActorId>,
        session_id: Option<SessionId>,
    ) -> std::result::Result<DaemonResponse, String> {
        let (actor_id, session_id) = Self::validate_optional_actor_session(actor_id, session_id)?;
        self.wait_for_queued_releases();
        let report = self
            .shared
            .restore_live(RestoreOptions {
                rev,
                paths,
                force,
                is_rollback,
                actor_id,
                session_id,
                ..Default::default()
            })
            .map_err(|e| e.to_string())?;
        if let Some(cache) = &self.cache {
            cache.sync_barrier();
        }
        Ok(DaemonResponse::Restored { report })
    }

    fn handle_resolve_conflict(
        &self,
        conflict: String,
        strategy: ConflictKeepStrategy,
        force: bool,
        actor_id: Option<ActorId>,
        session_id: Option<SessionId>,
    ) -> std::result::Result<DaemonResponse, String> {
        let actor = Self::resolve_optional_actor(actor_id, session_id, "conflict-resolve")?;
        self.wait_for_queued_releases();
        let report = self
            .shared
            .resolve_conflict_live(&conflict, strategy, force, actor)
            .map_err(|e| e.to_string())?;
        if let Some(cache) = &self.cache {
            cache.sync_barrier();
        }
        Ok(DaemonResponse::ConflictResolved { report })
    }

    fn handle_settle_for_merge(&self) -> std::result::Result<DaemonResponse, String> {
        self.wait_for_queued_releases();
        let mut unsaved = self.shared.settle_for_merge().map_err(|e| e.to_string())?;
        unsaved.truncate(MAX_LISTED_UNSAVED);
        Ok(DaemonResponse::SettledForMerge {
            unsaved,
            bypass_enabled: self.shared.bypass_enabled(),
        })
    }

    fn handle_merge(&self, merge_id: &str) -> std::result::Result<DaemonResponse, String> {
        let merge = PreparedMerge::load(&self.state_dir, merge_id).map_err(|e| e.to_string())?;
        reject_control_chars("actor_id", merge.actor_id.as_str()).map_err(|e| e.to_string())?;
        reject_control_chars("session_id", merge.session_id.as_str()).map_err(|e| e.to_string())?;
        self.wait_for_queued_releases();
        let outcome = self.shared.merge_live(&merge).map_err(|e| e.to_string())?;
        if let Some(cache) = &self.cache {
            cache.sync_barrier();
        }
        Ok(DaemonResponse::Merged { outcome })
    }

    fn handle_create_view(
        &self,
        view_id: Option<String>,
        mountpoint: PathBuf,
        actor_id: ActorId,
        session_id: SessionId,
    ) -> std::result::Result<DaemonResponse, String> {
        reject_control_chars("actor_id", actor_id.as_str()).map_err(|e| e.to_string())?;
        reject_control_chars("session_id", session_id.as_str()).map_err(|e| e.to_string())?;
        let resolved_view_id = view_id.unwrap_or_else(|| session_id.as_str().to_string());
        reject_control_chars("view_id", &resolved_view_id).map_err(|e| e.to_string())?;
        if resolved_view_id == "primary" {
            return Err("view_id 'primary' is reserved for the primary mount".to_string());
        }

        self.prune_externally_unmounted_views();
        self.check_view_conflicts(&resolved_view_id, None)?;

        let mut created_dir = false;
        if fs::symlink_metadata(&mountpoint).is_err()
            && let (Some(parent_dir), Some(leaf_name)) = (
                mountpoint.parent().filter(|p| !p.as_os_str().is_empty()),
                mountpoint.file_name(),
            )
            && parent_dir.is_dir()
        {
            let canon_parent = fs::canonicalize(parent_dir)
                .map_err(|e| format!("invalid parent directory '{}': {e}", parent_dir.display()))?;
            let candidate = canon_parent.join(leaf_name);
            if paths_overlap(&candidate, &self.canon_lower) {
                return Err(format!(
                    "lower '{}' and mountpoint '{}' must not be nested",
                    self.canon_lower.display(),
                    candidate.display()
                ));
            }
            if paths_overlap(&candidate, &self.state_dir) {
                return Err(format!(
                    "state dir '{}' must not overlap with mountpoint '{}'",
                    self.state_dir.display(),
                    candidate.display()
                ));
            }
            self.check_view_conflicts(&resolved_view_id, Some(&candidate))?;
            DirBuilder::new()
                .mode(0o755)
                .create(&mountpoint)
                .map_err(|e| {
                    format!(
                        "failed to create view mountpoint '{}': {e}",
                        mountpoint.display()
                    )
                })?;
            let _ = fs::set_permissions(&mountpoint, fs::Permissions::from_mode(0o755));
            created_dir = true;
        }

        let mut cleanup_target = mountpoint.clone();
        let mount_res = (|| -> std::result::Result<ActiveViewInfo, String> {
            let (_, canon_view_mnt) =
                validate_mount_paths(&self.canon_lower, &mountpoint).map_err(|e| e.to_string())?;
            cleanup_target.clone_from(&canon_view_mnt);
            validate_state_dir_placement_for_branch(
                &self.state_dir,
                &self.canon_lower,
                Some(&canon_view_mnt),
                &self.branch,
            )
            .map_err(|e| e.to_string())?;
            self.check_view_conflicts(&resolved_view_id, Some(&canon_view_mnt))?;

            let view_info = ActiveViewInfo {
                view_id: resolved_view_id.clone(),
                mountpoint: canon_view_mnt.clone(),
                is_primary: false,
                actor_id,
                session_id,
                trust_level: TrustLevel::L3,
            };

            // Register view attribution BEFORE spawning FUSE background session so early VFS requests resolve L3.
            (self.callbacks.on_register_view)(&view_info);

            let fs_view =
                EpochFuseFs::with_shared_runtime(Arc::clone(&self.shared), &resolved_view_id)
                    .with_cache(self.cache.clone());
            let mut session = Session::new(fs_view, &canon_view_mnt, &mount_options(&self.ws_id))
                .map_err(|e| {
                (self.callbacks.on_unregister_view)(&resolved_view_id);
                format!(
                    "failed to mount view '{}' at '{}': {e}",
                    resolved_view_id,
                    canon_view_mnt.display()
                )
            })?;
            let registration = self
                .cache
                .as_ref()
                .map(|c| c.register(&resolved_view_id, session.notifier()));
            let mut unmounter = session.unmount_callable();
            #[cfg(test)]
            let exited_mnt = canon_view_mnt;
            let join_handle = std::thread::Builder::new()
                .name(format!("epochfs-view-{resolved_view_id}"))
                .spawn(move || {
                    let res = session.run();
                    drop(registration);
                    drop(session);
                    #[cfg(test)]
                    record_test_secondary_exit(&exited_mnt);
                    res
                })
                .map_err(|e| {
                    let _ = unmounter.unmount();
                    (self.callbacks.on_unregister_view)(&resolved_view_id);
                    format!("failed to spawn view thread for '{resolved_view_id}': {e}")
                })?;

            let mut guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
            guard.push(ManagedView {
                info: view_info.clone(),
                session: Some(SecondaryViewSession {
                    unmounter,
                    join_handle,
                }),
            });
            Ok(view_info)
        })();

        if mount_res.is_err() && created_dir {
            let _ = fs::remove_dir(&cleanup_target);
        }
        mount_res.map(|view| DaemonResponse::ViewCreated { view })
    }

    fn handle_remove_view(&self, target: &str) -> std::result::Result<DaemonResponse, String> {
        let trimmed = target.trim();
        if trimmed.is_empty() {
            return Err("target view_id or mountpoint must not be empty".to_string());
        }
        let target_path = Path::new(trimmed);
        let norm_target = normalize_mountpoint_lookup_path(target_path);

        let candidate = {
            let guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
            let pos = guard.iter().position(|v| {
                v.info.view_id == trimmed
                    || v.info.mountpoint == target_path
                    || norm_target.as_deref() == Some(v.info.mountpoint.as_path())
            });
            match pos {
                None => None,
                Some(idx) if guard[idx].info.is_primary => {
                    return Err(format!(
                        "cannot remove primary view '{}'; use `epochfs unmount --mountpoint {}` instead",
                        guard[idx].info.view_id,
                        guard[idx].info.mountpoint.display()
                    ));
                }
                Some(idx) => {
                    let v = &guard[idx];
                    let is_finished = v
                        .session
                        .as_ref()
                        .is_none_or(|s| s.join_handle.is_finished());
                    Some((
                        v.info.view_id.clone(),
                        v.info.mountpoint.clone(),
                        is_finished,
                    ))
                }
            }
        };

        let Some((view_id, mountpoint, mut is_finished)) = candidate else {
            self.prune_externally_unmounted_views();
            return Err(format!("view '{trimmed}' not found"));
        };

        if !is_finished && self.is_mountpoint_currently_mounted(&mountpoint) {
            if let Err(err) = run_fusermount("-u", &mountpoint) {
                return Err(format!(
                    "cannot remove busy view '{}' at '{}': {err}",
                    view_id,
                    mountpoint.display()
                ));
            }
        } else if !is_finished {
            self.wait_briefly_for_unmounted_exit(Some(&view_id));
            is_finished = {
                let guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .iter()
                    .find(|v| v.info.view_id == view_id)
                    .and_then(|v| v.session.as_ref())
                    .is_none_or(|s| s.join_handle.is_finished())
            };
            if !is_finished {
                return Err(format!(
                    "cannot remove view '{}' at '{}': mount was detached externally while open file handles remain active",
                    view_id,
                    mountpoint.display()
                ));
            }
        }

        let removed = {
            let mut guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .iter()
                .position(|v| v.info.view_id == view_id)
                .map(|idx| guard.remove(idx))
        };

        if let Some(entry) = removed {
            if let Some(sec) = entry.session {
                let _ = sec.join_handle.join();
            }
            (self.callbacks.on_unregister_view)(&entry.info.view_id);
        }
        self.prune_externally_unmounted_views();

        Ok(DaemonResponse::ViewRemoved {
            view_id,
            mountpoint,
        })
    }

    fn teardown_all_secondary_views(&self) {
        let remaining: Vec<ManagedView> = {
            let mut guard = self.views.lock().unwrap_or_else(|e| e.into_inner());
            let mut sec = Vec::new();
            let mut idx = 0;
            while idx < guard.len() {
                if !guard[idx].info.is_primary {
                    sec.push(guard.remove(idx));
                } else {
                    idx += 1;
                }
            }
            sec
        };

        for entry in remaining.into_iter().rev() {
            let view_id = entry.info.view_id;
            let mountpoint = entry.info.mountpoint;

            match entry.session {
                Some(mut sec) => {
                    if sec.join_handle.is_finished() {
                        let _ = sec.join_handle.join();
                        (self.callbacks.on_unregister_view)(&view_id);
                    } else if self.is_mountpoint_currently_mounted(&mountpoint) {
                        if run_fusermount("-u", &mountpoint).is_ok() {
                            let _ = sec.join_handle.join();
                            (self.callbacks.on_unregister_view)(&view_id);
                        } else {
                            let _ = run_fusermount("-uz", &mountpoint);
                            let _ = sec.unmounter.unmount();
                            for _ in 0..500 {
                                if sec.join_handle.is_finished() {
                                    break;
                                }
                                thread::sleep(Duration::from_millis(10));
                            }
                            if sec.join_handle.is_finished() {
                                let _ = sec.join_handle.join();
                                (self.callbacks.on_unregister_view)(&view_id);
                            }
                        }
                    } else {
                        for _ in 0..500 {
                            if sec.join_handle.is_finished() {
                                break;
                            }
                            thread::sleep(Duration::from_millis(10));
                        }
                        if sec.join_handle.is_finished() {
                            let _ = sec.join_handle.join();
                            (self.callbacks.on_unregister_view)(&view_id);
                        }
                    }
                }
                None => {
                    (self.callbacks.on_unregister_view)(&view_id);
                }
            }
        }

        let _ = self.shared.flush_coalescer();
    }
}

fn spawn_unmount_signal_waiter(
    sigset: SigSet,
    stop: Arc<AtomicBool>,
    mnt: PathBuf,
) -> thread::JoinHandle<()> {
    thread::Builder::new()
        .name("epochfs-sigwait".to_string())
        .spawn(move || {
            let timeout = libc::timespec {
                tv_sec: 0,
                tv_nsec: 100_000_000,
            };
            while !stop.load(Ordering::Acquire) {
                // SAFETY: `sigset` is an initialized `libc::sigset_t`, `info` may be null per
                // `sigtimedwait(2)`, and `timeout` is a valid 100ms `timespec`.
                let sig =
                    unsafe { libc::sigtimedwait(sigset.as_ref(), std::ptr::null_mut(), &timeout) };
                if sig == libc::SIGINT || sig == libc::SIGTERM {
                    let _ = unmount(&mnt);
                    break;
                }
                if sig < 0 {
                    let errno = io::Error::last_os_error().raw_os_error().unwrap_or(0);
                    if errno == libc::EAGAIN || errno == libc::EINTR {
                        continue;
                    }
                    break;
                }
            }
        })
        .expect("failed to spawn unmount signal waiter thread")
}

/// Mounts the primary write-intercepted view at `mnt` and serves multi-view lifecycle requests
/// over the branch's control socket (`<state_dir>/daemon.sock` for `"main"`,
/// `<state_dir>/sockets/<branch>.sock` otherwise) until the primary mount exits.
#[allow(clippy::too_many_arguments)]
pub fn run_mount_multiview(
    lower: &Path,
    mnt: &Path,
    ws_id: &str,
    ready_file: Option<&Path>,
    journal: Journal,
    cas: CasStore,
    cfg: InterceptConfig,
    probe: Arc<dyn AttributionProbe>,
    callbacks: MultiViewCallbacks,
) -> Result<()> {
    run_mount_multiview_with_conflict_mode(
        lower,
        mnt,
        ws_id,
        ready_file,
        journal,
        cas,
        cfg,
        probe,
        callbacks,
        ConflictMode::Sidecar,
    )
}

/// Mounts the primary write-intercepted view at `mnt` with an explicit [`ConflictMode`] policy.
#[allow(clippy::too_many_arguments)]
pub fn run_mount_multiview_with_conflict_mode(
    lower: &Path,
    mnt: &Path,
    ws_id: &str,
    ready_file: Option<&Path>,
    journal: Journal,
    cas: CasStore,
    cfg: InterceptConfig,
    probe: Arc<dyn AttributionProbe>,
    callbacks: MultiViewCallbacks,
    conflict_mode: ConflictMode,
) -> Result<()> {
    run_mount_multiview_with_options(
        lower,
        mnt,
        ws_id,
        ready_file,
        journal,
        cas,
        cfg,
        probe,
        callbacks,
        conflict_mode,
        true,
    )
}

/// Mounts the primary write-intercepted view at `mnt` with explicit [`ConflictMode`] and bypass policy.
#[allow(clippy::too_many_arguments)]
pub fn run_mount_multiview_with_options(
    lower: &Path,
    mnt: &Path,
    ws_id: &str,
    ready_file: Option<&Path>,
    journal: Journal,
    cas: CasStore,
    cfg: InterceptConfig,
    probe: Arc<dyn AttributionProbe>,
    callbacks: MultiViewCallbacks,
    conflict_mode: ConflictMode,
    bypass_enabled: bool,
) -> Result<()> {
    run_mount_multiview_with_cache(
        lower,
        mnt,
        ws_id,
        ready_file,
        journal,
        cas,
        cfg,
        probe,
        callbacks,
        conflict_mode,
        bypass_enabled,
        Duration::ZERO,
    )
}

/// Enables branch-local metadata caching with [`TtlPolicy::Fixed`] (`attr_ttl` for every reply).
#[allow(clippy::too_many_arguments)]
pub fn run_mount_multiview_with_cache(
    lower: &Path,
    mnt: &Path,
    ws_id: &str,
    ready_file: Option<&Path>,
    journal: Journal,
    cas: CasStore,
    cfg: InterceptConfig,
    probe: Arc<dyn AttributionProbe>,
    callbacks: MultiViewCallbacks,
    conflict_mode: ConflictMode,
    bypass_enabled: bool,
    attr_ttl: Duration,
) -> Result<()> {
    run_mount_multiview_with_ttl_policy(
        lower,
        mnt,
        ws_id,
        ready_file,
        journal,
        cas,
        cfg,
        probe,
        callbacks,
        conflict_mode,
        bypass_enabled,
        attr_ttl,
        TtlPolicy::Fixed,
    )
}

/// Mounts the primary intercepted view with an explicit kernel cache [`TtlPolicy`].
///
/// Returns an error after unmounting if `lower_dir` may disagree with committed history (a commit
/// failed while mounted or during the final flush). The caller must then leave the branch's
/// `mounted` marker in place, so that the next mount realigns `lower_dir`.
#[allow(clippy::too_many_arguments)]
pub fn run_mount_multiview_with_ttl_policy(
    lower: &Path,
    mnt: &Path,
    ws_id: &str,
    ready_file: Option<&Path>,
    journal: Journal,
    cas: CasStore,
    mut cfg: InterceptConfig,
    probe: Arc<dyn AttributionProbe>,
    callbacks: MultiViewCallbacks,
    conflict_mode: ConflictMode,
    bypass_enabled: bool,
    attr_ttl: Duration,
    ttl_policy: TtlPolicy,
) -> Result<()> {
    validate_ws_id(ws_id)?;
    let branch_name = cfg.branch_id.as_str().to_string();
    validate_ws_id(&branch_name)?;
    let (canon_lower, canon_mnt) = validate_mount_paths(lower, mnt)?;
    let state_dir = validate_state_dir_placement_for_branch(
        &cfg.state_dir,
        &canon_lower,
        Some(&canon_mnt),
        &branch_name,
    )?;
    ensure_private_dir(&state_dir, 0o700)?;
    cfg.state_dir = state_dir.clone();

    let sock_path = daemon_socket_for_branch(&state_dir, &branch_name);
    let sock_parent_dir = sock_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(&state_dir)
        .to_path_buf();
    let sock_name = sock_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(DAEMON_SOCK_NAME)
        .to_string();
    if branch_name != "main" {
        ensure_private_dir(&sock_parent_dir, 0o700)?;
    }

    let mut sigset = SigSet::empty();
    sigset.add(Signal::SIGINT);
    sigset.add(Signal::SIGTERM);
    let mut old_mask = SigSet::empty();
    pthread_sigmask(SigmaskHow::SIG_BLOCK, Some(&sigset), Some(&mut old_mask))
        .map_err(|e| EpochError::Platform(format!("failed to block signals: {e}")))?;

    let shared = match SharedInterceptRuntime::new(canon_lower.clone(), journal, cas, cfg, probe) {
        Ok(s) => s,
        Err(err) => {
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(err);
        }
    };
    if let Err(err) = shared.set_bypass_enabled(bypass_enabled) {
        shared.shutdown();
        let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
        return Err(err);
    }
    shared.set_conflict_mode(conflict_mode);

    // Resolve view-level static registration (`pid = 0`) so a shared primary view always
    // advertises its configured default `(actor_id, session_id, TrustLevel::L1)` rather than
    // inheriting the mount daemon's own parent process lineage or cgroup scope.
    let primary_ident = shared.resolve_caller("primary", 0, nix::unistd::geteuid().as_raw());
    let primary_info = ActiveViewInfo {
        view_id: "primary".to_string(),
        mountpoint: canon_mnt.clone(),
        is_primary: true,
        actor_id: primary_ident.actor_id,
        session_id: primary_ident.session_id,
        trust_level: primary_ident.trust_level,
    };

    let cache = match LinuxFuseCacheInvalidator::start(attr_ttl, ttl_policy) {
        Ok(cache) => Some(cache),
        Err(err) => {
            shared.shutdown();
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(err.into());
        }
    };
    if let Some(ref c) = cache {
        shared.set_cache_invalidator(
            Arc::clone(c) as Arc<dyn epochfs_core::platform::KernelCacheInvalidator>
        );
    }
    let primary_fs =
        EpochFuseFs::with_shared_runtime(Arc::clone(&shared), "primary").with_cache(cache.clone());
    let mut session = match Session::new(primary_fs, &canon_mnt, &mount_options(ws_id)) {
        Ok(s) => s,
        Err(e) => {
            shared.shutdown();
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(EpochError::Platform(format!(
                "failed to mount '{}': {e}",
                canon_mnt.display()
            )));
        }
    };

    let _registration = cache
        .as_ref()
        .map(|c| c.register("primary", session.notifier()));
    if let Err(err) = remove_stale_socket_if_exists(&sock_path) {
        session.unmount();
        shared.shutdown();
        let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
        return Err(err);
    }

    let listener = match bind_unix_socket(&sock_parent_dir, &sock_name, &sock_path) {
        Ok(l) => l,
        Err(err) => {
            session.unmount();
            shared.shutdown();
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(err);
        }
    };
    set_listener_accept_timeout(&listener, DAEMON_ACCEPT_POLL_INTERVAL);

    let daemon_state = Arc::new(DaemonControlState {
        cache,
        ws_id: ws_id.to_string(),
        canon_lower,
        state_dir: state_dir.clone(),
        branch: branch_name,
        shared: Arc::clone(&shared),
        callbacks,
        views: Mutex::new(vec![ManagedView {
            info: primary_info,
            session: None,
        }]),
    });

    let daemon_stop = Arc::new(AtomicBool::new(false));
    let bg_stop = Arc::clone(&daemon_stop);
    let bg_state = Arc::clone(&daemon_state);
    let listener_handle = match std::thread::Builder::new()
        .name("epochfs-daemon-sock".to_string())
        .spawn(move || daemon_accept_loop(listener, bg_state, bg_stop))
    {
        Ok(h) => h,
        Err(e) => {
            let _ = fs::remove_file(&sock_path);
            session.unmount();
            shared.shutdown();
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(EpochError::Platform(format!(
                "failed to spawn daemon control thread: {e}"
            )));
        }
    };

    let sig_stop = Arc::new(AtomicBool::new(false));
    let sig_handle = spawn_unmount_signal_waiter(sigset, Arc::clone(&sig_stop), canon_mnt.clone());

    if let Some(rf) = ready_file
        && let Err(err) = write_ready_file(rf, &canon_mnt)
    {
        sig_stop.store(true, Ordering::Release);
        let _ = sig_handle.join();
        daemon_stop.store(true, Ordering::Release);
        let _ = connect_unix_socket(&sock_parent_dir, &sock_name);
        let _ = listener_handle.join();
        let _ = fs::remove_file(&sock_path);
        daemon_state.teardown_all_secondary_views();
        session.unmount();
        drop(session);
        shared.shutdown();
        let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
        return Err(err);
    }

    let run_res = session.run();
    drop(_registration);

    sig_stop.store(true, Ordering::Release);
    let _ = sig_handle.join();

    // 1. Stop daemon control listener and delete the branch control socket.
    daemon_stop.store(true, Ordering::Release);
    let _ = connect_unix_socket(&sock_parent_dir, &sock_name);
    let _ = listener_handle.join();
    let _ = fs::remove_file(&sock_path);

    if let Some(rf) = ready_file {
        let _ = fs::remove_file(rf);
    }

    // 2. Unmount and join all remaining secondary BackgroundSessions cleanly.
    daemon_state.teardown_all_secondary_views();

    // 3. Drop primary FUSE session and flush 100% of buffered coalescer events to WAL & SQLite.
    drop(session);
    shared.shutdown();

    let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
    run_res.map_err(|e| EpochError::Platform(format!("FUSE session error: {e}")))?;
    match shared.engine().lower_realign_reason() {
        None => Ok(()),
        Some(reason) => Err(EpochError::Storage(format!(
            "unmounted with changes that were never committed ({reason}); the next mount restores \
             the lower dir to the committed history and moves other file contents to lost+found"
        ))),
    }
}

fn daemon_accept_loop(
    listener: UnixListener,
    state: Arc<DaemonControlState>,
    stop: Arc<AtomicBool>,
) {
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                handle_daemon_client(stream, &state);
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => {
                if stop.load(Ordering::Acquire) {
                    break;
                }
            }
        }
    }
}

fn handle_daemon_client(mut stream: UnixStream, state: &DaemonControlState) {
    if verify_peer_uid(&stream).is_err() {
        return;
    }
    let _ = stream.set_read_timeout(Some(DAEMON_SERVER_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(DAEMON_SERVER_IO_TIMEOUT));

    let resp = {
        let mut reader = BufReader::new((&mut stream).take(MAX_DAEMON_FRAME_BYTES));
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => return,
            Ok(_) => match serde_json::from_str::<DaemonRequest>(line.trim_end()) {
                Ok(req) => state.handle_request(req),
                Err(e) => DaemonResponse::Error {
                    message: format!("invalid daemon request JSON: {e}"),
                },
            },
            Err(e) => DaemonResponse::Error {
                message: format!("failed to read daemon request: {e}"),
            },
        }
    };

    if let Ok(mut encoded) = serde_json::to_string(&resp) {
        encoded.push('\n');
        let _ = stream.write_all(encoded.as_bytes());
        let _ = stream.flush();
    }
}

fn verify_peer_uid(stream: &UnixStream) -> Result<()> {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast::<libc::c_void>(),
            &raw mut len,
        )
    };
    if rc != 0 || (len as usize) < std::mem::size_of::<libc::ucred>() {
        let err = io::Error::last_os_error();
        return Err(EpochError::Platform(format!(
            "getsockopt(SO_PEERCRED) failed: {err}"
        )));
    }
    let expected_uid = nix::unistd::geteuid().as_raw();
    if cred.uid != expected_uid {
        return Err(EpochError::Platform(format!(
            "unauthorized daemon peer uid {} (expected {})",
            cred.uid, expected_uid
        )));
    }
    Ok(())
}

fn set_listener_accept_timeout(listener: &UnixListener, timeout: Duration) {
    let tv = libc::timeval {
        tv_sec: timeout.as_secs() as libc::time_t,
        tv_usec: timeout.subsec_micros() as libc::suseconds_t,
    };
    unsafe {
        let _ = libc::setsockopt(
            listener.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            (&raw const tv).cast::<libc::c_void>(),
            std::mem::size_of::<libc::timeval>() as libc::socklen_t,
        );
    }
}

fn remove_stale_socket_if_exists(sock_path: &Path) -> Result<()> {
    match fs::symlink_metadata(sock_path) {
        Ok(meta) => {
            if meta.file_type().is_dir() {
                return Err(EpochError::Storage(format!(
                    "daemon socket path '{}' is unexpectedly a directory",
                    sock_path.display()
                )));
            }
            fs::remove_file(sock_path)?;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(EpochError::Io(e)),
    }
}

static BIND_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn open_dir_nofollow(dir: &Path) -> io::Result<fs::File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW)
        .open(dir)
}

fn open_sock_opath(dir_file: &fs::File, sock_name: &str) -> io::Result<OwnedFd> {
    let c_name = std::ffi::CString::new(sock_name)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "interior NUL in socket name"))?;
    // SAFETY: `dir_file` is a valid open directory descriptor and `c_name` is NUL-terminated.
    let fd = unsafe {
        libc::openat(
            dir_file.as_raw_fd(),
            c_name.as_ptr(),
            libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd >= 0` was just returned by `openat` and is owned solely by this `OwnedFd`.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn bind_unix_socket(sock_dir: &Path, sock_name: &str, sock_path: &Path) -> Result<UnixListener> {
    if sock_path.as_os_str().as_bytes().len() <= UNIX_PATH_DIRECT_MAX {
        let listener = UnixListener::bind(sock_path)?;
        fs::set_permissions(sock_path, fs::Permissions::from_mode(0o600))?;
        return Ok(listener);
    }

    let dir_file = open_dir_nofollow(sock_dir)?;
    let proc_sock = format!("/proc/self/fd/{}/{sock_name}", dir_file.as_raw_fd());
    if proc_sock.len() <= UNIX_PATH_DIRECT_MAX {
        let listener = UnixListener::bind(proc_sock)?;
        fs::set_permissions(sock_path, fs::Permissions::from_mode(0o600))?;
        return Ok(listener);
    }

    // Even `/proc/self/fd/<fd>/<sock_name>` exceeds `SUN_LEN` when `<branch>.sock` is up to 133
    // bytes: bind a short temp socket in `sock_dir`, set `0o600`, then atomically rename.
    let seq = BIND_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".bind.{}.{seq}.sock", std::process::id());
    let tmp_path = sock_dir.join(&tmp_name);
    let _ = remove_stale_socket_if_exists(&tmp_path);
    let tmp_proc = format!("/proc/self/fd/{}/{tmp_name}", dir_file.as_raw_fd());
    let listener = UnixListener::bind(tmp_proc)?;
    if let Err(err) = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600)) {
        drop(listener);
        let _ = fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    if let Err(err) = fs::rename(&tmp_path, sock_path) {
        drop(listener);
        let _ = fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    Ok(listener)
}

fn connect_unix_socket(sock_dir: &Path, sock_name: &str) -> Result<UnixStream> {
    let sock_path = sock_dir.join(sock_name);
    let stream = if sock_path.as_os_str().as_bytes().len() <= UNIX_PATH_DIRECT_MAX {
        UnixStream::connect(&sock_path)?
    } else {
        let dir_file = open_dir_nofollow(sock_dir)?;
        let proc_sock = format!("/proc/self/fd/{}/{sock_name}", dir_file.as_raw_fd());
        if proc_sock.len() <= UNIX_PATH_DIRECT_MAX {
            UnixStream::connect(proc_sock)?
        } else {
            let sock_fd = open_sock_opath(&dir_file, sock_name)?;
            UnixStream::connect(format!("/proc/self/fd/{}", sock_fd.as_raw_fd()))?
        }
    };
    Ok(stream)
}

fn active_fuse_mountpoints_from_mountinfo(filter_ws_id: Option<&str>) -> Option<HashSet<PathBuf>> {
    let raw = fs::read_to_string("/proc/self/mountinfo").ok()?;
    Some(
        parse_epochfs_mountinfo(&raw, filter_ws_id)
            .into_iter()
            .map(|(_, mp)| PathBuf::from(mp))
            .collect(),
    )
}

fn is_mountpoint_currently_mounted(mountpoint: &Path, filter_ws_id: Option<&str>) -> bool {
    active_fuse_mountpoints_from_mountinfo(filter_ws_id).is_some_and(|set| set.contains(mountpoint))
}

#[cfg(test)]
static TEST_SECONDARY_EXITS: std::sync::LazyLock<Mutex<std::collections::HashMap<PathBuf, usize>>> =
    std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

#[cfg(test)]
fn record_test_secondary_exit(mountpoint: &Path) {
    let mut guard = TEST_SECONDARY_EXITS
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    *guard.entry(mountpoint.to_path_buf()).or_insert(0) += 1;
}

#[cfg(test)]
fn test_secondary_exit_count(mountpoint: &Path) -> usize {
    TEST_SECONDARY_EXITS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(mountpoint)
        .copied()
        .unwrap_or(0)
}

#[cfg(test)]
fn is_mountpoint_mounted(mountpoint: &Path) -> bool {
    is_mountpoint_currently_mounted(mountpoint, None)
}

fn normalize_mountpoint_lookup_path(raw: &Path) -> Option<PathBuf> {
    let parent = raw.parent()?;
    let leaf = raw.file_name()?;
    let base = if parent.as_os_str().is_empty() {
        std::env::current_dir().ok()?
    } else {
        fs::canonicalize(parent).ok()?
    };
    Some(base.join(leaf))
}

fn run_session<F>(build_fs: F, mnt: &Path, ws_id: &str, ready_file: Option<&Path>) -> Result<()>
where
    F: FnOnce() -> Result<EpochFuseFs>,
{
    let mut sigset = SigSet::empty();
    sigset.add(Signal::SIGINT);
    sigset.add(Signal::SIGTERM);
    let mut old_mask = SigSet::empty();
    pthread_sigmask(SigmaskHow::SIG_BLOCK, Some(&sigset), Some(&mut old_mask))
        .map_err(|e| EpochError::Platform(format!("failed to block signals: {e}")))?;

    let fs_impl = match build_fs() {
        Ok(fs) => fs,
        Err(err) => {
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(err);
        }
    };

    let mut session = match Session::new(fs_impl, mnt, &mount_options(ws_id)) {
        Ok(s) => s,
        Err(e) => {
            let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
            return Err(EpochError::Platform(format!(
                "failed to mount '{}': {e}",
                mnt.display()
            )));
        }
    };

    let sig_mnt = fs::canonicalize(mnt).unwrap_or_else(|_| mnt.to_path_buf());
    let sig_stop = Arc::new(AtomicBool::new(false));
    let sig_handle = spawn_unmount_signal_waiter(sigset, Arc::clone(&sig_stop), sig_mnt);

    if let Some(rf) = ready_file
        && let Err(err) = write_ready_file(rf, mnt)
    {
        sig_stop.store(true, Ordering::Release);
        let _ = sig_handle.join();
        session.unmount();
        let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
        return Err(err);
    }

    let run_res = session.run();
    sig_stop.store(true, Ordering::Release);
    let _ = sig_handle.join();
    if let Some(rf) = ready_file {
        let _ = fs::remove_file(rf);
    }
    let _ = pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None);
    run_res.map_err(|e| EpochError::Platform(format!("FUSE session error: {e}")))
}

/// Unmounts the FUSE mountpoint at `mnt` via `fusermount3 -u`.
pub fn unmount(mnt: &Path) -> Result<()> {
    run_fusermount("-u", mnt)
}

fn run_fusermount(flag: &str, mnt: &Path) -> Result<()> {
    let output = Command::new("fusermount3")
        .arg(flag)
        .arg(mnt)
        .output()
        .map_err(|e| EpochError::Platform(format!("failed to invoke fusermount3 {flag}: {e}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(EpochError::Platform(format!(
            "fusermount3 {flag} '{}' failed: {stderr}",
            mnt.display()
        )));
    }
    Ok(())
}

fn with_stale_recovery<T>(mnt: &Path, mut op: impl FnMut() -> io::Result<T>) -> Result<T> {
    let cleanup_target =
        || normalize_mountpoint_lookup_path(mnt).unwrap_or_else(|| mnt.to_path_buf());
    for attempt in 0..2 {
        match op() {
            Ok(val) => return Ok(val),
            Err(e) if attempt == 0 && e.raw_os_error() == Some(libc::ENOTCONN) => {
                run_fusermount("-uz", &cleanup_target())?;
            }
            Err(e) if attempt > 0 => {
                return Err(EpochError::InvalidArgument(format!(
                    "mountpoint '{}' inaccessible after stale cleanup: {e}",
                    mnt.display()
                )));
            }
            Err(e) => {
                return Err(EpochError::InvalidArgument(format!(
                    "invalid mountpoint '{}': {e}",
                    mnt.display()
                )));
            }
        }
    }
    unreachable!()
}

fn is_wsl_drvfs_path(path: &Path) -> bool {
    let mut comps = path.components();
    matches!(
        (comps.next(), comps.next(), comps.next()),
        (
            Some(Component::RootDir),
            Some(Component::Normal(mnt_seg)),
            Some(Component::Normal(drive_seg)),
        ) if mnt_seg == "mnt"
            && drive_seg.len() == 1
            && drive_seg.as_encoded_bytes()[0].is_ascii_alphabetic()
    )
}

fn write_ready_file(ready_file: &Path, mnt: &Path) -> Result<()> {
    let parent = ready_file
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(
        ".{}.tmp.{}",
        ready_file
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("ready"),
        std::process::id()
    ));
    let body = format!("{}\n{}\n", std::process::id(), mnt.display());
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, ready_file)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A daemon that waits on its own mount cannot be killed, so the request must come from another
    /// process, and that process must not keep the daemon's `/dev/fuse` or lock files open.
    #[test]
    fn release_fence_request_comes_from_a_child_without_inherited_descriptors() {
        struct Recorder(std::sync::mpsc::Sender<(u32, usize)>, Duration);
        impl fuser::Filesystem for Recorder {
            fn getattr(
                &mut self,
                req: &fuser::Request<'_>,
                ino: u64,
                _fh: Option<u64>,
                reply: fuser::ReplyAttr,
            ) {
                let epoch = std::time::UNIX_EPOCH;
                let attr = fuser::FileAttr {
                    ino,
                    size: 0,
                    blocks: 0,
                    atime: epoch,
                    mtime: epoch,
                    ctime: epoch,
                    crtime: epoch,
                    kind: fuser::FileType::Directory,
                    perm: 0o755,
                    nlink: 2,
                    uid: req.uid(),
                    gid: req.gid(),
                    rdev: 0,
                    blksize: 4096,
                    flags: 0,
                };
                reply.attr(&Duration::ZERO, &attr);
            }

            fn opendir(
                &mut self,
                req: &fuser::Request<'_>,
                _ino: u64,
                _flags: i32,
                reply: fuser::ReplyOpen,
            ) {
                let fds = fs::read_dir(format!("/proc/{}/fd", req.pid())).map_or(0, |d| d.count());
                let _ = self.0.send((req.pid(), fds));
                thread::sleep(self.1);
                reply.opened(1, 0);
            }
        }
        let fuse_ok = Path::new("/dev/fuse").exists()
            && Command::new("fusermount3")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !fuse_ok {
            eprintln!("skipping release fence test: FUSE unavailable");
            return;
        }
        let dir = tempfile::TempDir::new().unwrap();
        for (name, delay, timeout) in [
            ("prompt", Duration::ZERO, Duration::from_secs(20)),
            (
                "stalled",
                Duration::from_secs(2),
                Duration::from_millis(100),
            ),
        ] {
            let mnt = dir.path().join(name);
            fs::create_dir(&mnt).unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            let session =
                fuser::spawn_mount2(Recorder(tx, delay), &mnt, &mount_options("fence")).unwrap();
            let started = Instant::now();
            open_roots_in_child(std::slice::from_ref(&mnt), timeout);
            if delay.is_zero() {
                assert!(started.elapsed() < timeout, "the answer was not noticed");
            } else {
                assert!(started.elapsed() < delay, "the wait is not bounded");
            }
            let (pid, fds) = rx.recv_timeout(Duration::from_secs(20)).unwrap();
            assert_ne!(pid, std::process::id());
            assert!(
                !Path::new(&format!("/proc/self/task/{pid}")).exists(),
                "requested by a thread of the serving process"
            );
            assert_eq!(fds, 0, "inherited descriptors");
            session.join();
        }
    }

    #[test]
    fn is_wsl_drvfs_path_matches_drive_mounts() {
        assert!(is_wsl_drvfs_path(Path::new("/mnt/c")));
        assert!(is_wsl_drvfs_path(Path::new("/mnt/D/repo")));
        assert!(!is_wsl_drvfs_path(Path::new("/mnt/wsl/dir")));
        assert!(!is_wsl_drvfs_path(Path::new("/home/titi/ws")));
    }

    #[test]
    fn validate_mount_paths_rejects_nesting_and_nonempty_mountpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        let lower = dir.path().join("lower");
        let nested_mnt = lower.join("mnt");
        let non_empty_mnt = dir.path().join("non_empty");
        let empty_mnt = dir.path().join("empty");
        fs::create_dir_all(&nested_mnt).unwrap();
        fs::create_dir_all(&non_empty_mnt).unwrap();
        fs::create_dir_all(&empty_mnt).unwrap();
        fs::write(non_empty_mnt.join("file.txt"), b"x").unwrap();

        assert!(validate_mount_paths(&lower, &nested_mnt).is_err());
        assert!(validate_mount_paths(&lower, &lower).is_err());
        assert!(validate_mount_paths(&lower, &non_empty_mnt).is_err());
        assert!(validate_mount_paths(&lower, &empty_mnt).is_ok());
    }

    #[test]
    fn validate_state_dir_placement_checks_overlap_and_nonexistent_paths() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let lower = root.join("ws/lower");
        let mnt = root.join("ws/mnt");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&mnt).unwrap();

        assert!(validate_state_dir_placement(&lower, &lower, None).is_err());
        assert!(validate_state_dir_placement(&lower.join("new/nested"), &lower, None).is_err());
        assert!(validate_state_dir_placement(&root.join("ws"), &lower, None).is_err());
        assert!(validate_state_dir_placement(&mnt, &lower, Some(&mnt)).is_err());
        assert!(validate_state_dir_placement(&mnt.join("sub"), &lower, Some(&mnt)).is_err());
        assert!(validate_state_dir_placement(&root.join("ws"), &lower, Some(&mnt)).is_err());
        assert!(
            validate_state_dir_placement(&root.join("state/missing/../inside"), &lower, Some(&mnt))
                .is_ok()
        );
        let sibling =
            validate_state_dir_placement(&root.join("state/new_ws/sub"), &lower, Some(&mnt))
                .unwrap();
        assert_eq!(sibling, root.join("state/new_ws/sub"));
    }

    #[test]
    fn build_multiview_probe_wires_primary_modes_and_dynamic_callbacks() {
        let dir = tempfile::TempDir::new().unwrap();
        let primary_mnt = dir.path().join("mnt_primary");
        let rt_dir = dir.path().join("runtime");
        fs::create_dir_all(&primary_mnt).unwrap();

        assert!(
            build_multiview_probe(
                &primary_mnt,
                Some(rt_dir.clone()),
                Some((ActorId::new(""), SessionId::new("s1"))),
            )
            .is_err()
        );
        assert!(
            build_multiview_probe(
                &primary_mnt,
                Some(rt_dir.clone()),
                Some((ActorId::new("agent:antigravity"), SessionId::new("  "))),
            )
            .is_err()
        );

        let (probe, callbacks) =
            build_multiview_probe(&primary_mnt, Some(rt_dir.clone()), None).unwrap();
        let primary_reg = probe.get_view("primary").expect("primary registered");
        assert_eq!(primary_reg.kind, ViewKind::PrimaryShared);
        assert_eq!(primary_reg.default_actor.as_str(), "user:local");
        assert_eq!(primary_reg.default_session.as_str(), "local");
        assert_eq!(
            primary_reg.mount_point,
            fs::canonicalize(&primary_mnt).unwrap()
        );

        let sec_mnt = dir.path().join("mnt_sec");
        (callbacks.on_register_view)(&ActiveViewInfo {
            view_id: "agy-s1".to_string(),
            mountpoint: sec_mnt.clone(),
            is_primary: false,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s1"),
            trust_level: TrustLevel::L3,
        });
        let sec_reg = probe.get_view("agy-s1").expect("secondary registered");
        assert_eq!(sec_reg.kind, ViewKind::IsolatedSession);
        assert_eq!(sec_reg.default_actor.as_str(), "agent:antigravity");
        assert_eq!(sec_reg.default_session.as_str(), "agy-s1");

        // Re-registering primary on a PrimaryShared probe keeps PrimaryShared.
        (callbacks.on_register_view)(&ActiveViewInfo {
            view_id: "primary".to_string(),
            mountpoint: primary_reg.mount_point.clone(),
            is_primary: true,
            actor_id: ActorId::new("user:local"),
            session_id: SessionId::new("local"),
            trust_level: TrustLevel::L1,
        });
        assert_eq!(
            probe.get_view("primary").unwrap().kind,
            ViewKind::PrimaryShared
        );

        (callbacks.on_unregister_view)("agy-s1");
        assert!(probe.get_view("agy-s1").is_none());

        // Isolated primary mode registers primary as IsolatedSession.
        let (iso_probe, iso_cb) = build_multiview_probe(
            &primary_mnt,
            Some(dir.path().join("runtime_iso")),
            Some((ActorId::new("agent:antigravity"), SessionId::new("agy-iso"))),
        )
        .unwrap();
        let iso_primary = iso_probe.get_view("primary").unwrap();
        assert_eq!(iso_primary.kind, ViewKind::IsolatedSession);
        assert_eq!(iso_primary.default_actor.as_str(), "agent:antigravity");
        assert_eq!(iso_primary.default_session.as_str(), "agy-iso");

        (iso_cb.on_register_view)(&ActiveViewInfo {
            view_id: "primary".to_string(),
            mountpoint: iso_primary.mount_point,
            is_primary: true,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-iso"),
            trust_level: TrustLevel::L3,
        });
        assert_eq!(
            iso_probe.get_view("primary").unwrap().kind,
            ViewKind::IsolatedSession
        );
    }

    #[test]
    fn daemon_multiview_control_lifecycle_and_primary_exit_cleanup() {
        use std::collections::HashMap;
        use std::sync::RwLock;
        use std::thread;
        use std::time::Instant;

        use epochfs_core::cas::CasConfig;
        use epochfs_core::coalesce::PathRouter;
        use epochfs_core::model::{BranchId, EvidenceSource, ToolContext};
        use epochfs_core::platform::AttributedIdentity;
        use epochfs_core::version::HistoryFilter;
        use epochfs_core::wal_meta::MetaDb;

        let fuse_ok = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_ok()
            && Command::new("fusermount3")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !fuse_ok {
            eprintln!("skipping daemon multiview test: FUSE unavailable");
            return;
        }

        struct DynamicProbe {
            table: RwLock<HashMap<String, (ActorId, SessionId, TrustLevel)>>,
        }

        impl AttributionProbe for DynamicProbe {
            fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> Result<AttributedIdentity> {
                let guard = self.table.read().unwrap();
                if let Some((actor, session, trust)) = guard.get(view_id) {
                    return Ok(AttributedIdentity {
                        actor_id: actor.clone(),
                        session_id: session.clone(),
                        tool: ToolContext {
                            tool_name: "test-agent".into(),
                            pid,
                            ppid: 1,
                            exe_basename: "test-agent".into(),
                        },
                        trust_level: *trust,
                        evidence: EvidenceSource::MountView,
                    });
                }
                Ok(AttributedIdentity {
                    actor_id: ActorId::new("user:local"),
                    session_id: SessionId::new("human-main"),
                    tool: ToolContext {
                        tool_name: "shell".into(),
                        pid,
                        ppid: 1,
                        exe_basename: "shell".into(),
                    },
                    trust_level: TrustLevel::L1,
                    evidence: EvidenceSource::UntrackedUid,
                })
            }
        }

        let root = tempfile::TempDir::new().unwrap();
        let lower = root.path().join("lower");
        let primary_mnt = root.path().join("mnt_primary");
        // Use a deeply nested state_dir (>108 bytes) to also exercise long UDS socket path handling.
        let state_dir = root
            .path()
            .join("deep_state_dir_segment_for_exceeding_unix_domain_socket_sun_len_limit_0123456789abcdef")
            .join("workspaces/mv-ws-long-path");
        let ready_file = root.path().join("ready");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&primary_mnt).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(lower.join("seed.txt"), b"seed\n").unwrap();

        // Leave a stale daemon.sock file to ensure startup cleans it up cleanly.
        fs::write(daemon_socket_path(&state_dir), b"stale").unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();

        let probe = Arc::new(DynamicProbe {
            table: RwLock::new(HashMap::new()),
        });
        let registered_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let unregistered_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

        let cb_probe_reg = Arc::clone(&probe);
        let cb_reg_log = Arc::clone(&registered_log);
        let cb_probe_unreg = Arc::clone(&probe);
        let cb_unreg_log = Arc::clone(&unregistered_log);

        let callbacks = MultiViewCallbacks {
            on_register_view: Box::new(move |info| {
                cb_probe_reg.table.write().unwrap().insert(
                    info.view_id.clone(),
                    (
                        info.actor_id.clone(),
                        info.session_id.clone(),
                        info.trust_level,
                    ),
                );
                cb_reg_log.lock().unwrap().push(info.view_id.clone());
            }),
            on_unregister_view: Box::new(move |view_id| {
                cb_probe_unreg.table.write().unwrap().remove(view_id);
                cb_unreg_log.lock().unwrap().push(view_id.to_string());
            }),
        };

        let lower_bg = lower.clone();
        let mnt_bg = primary_mnt.clone();
        let state_bg = state_dir.clone();
        let ready_bg = ready_file.clone();
        let probe_dyn: Arc<dyn AttributionProbe> = probe;
        let daemon_thread = thread::spawn(move || {
            run_mount_multiview(
                &lower_bg,
                &mnt_bg,
                "mv-ws",
                Some(&ready_bg),
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_bg,
                    branch_id: BranchId::new("main"),
                    // Long coalesce window so buffered writes rely on shutdown() to flush!
                    coalesce_window: Duration::from_secs(10),
                },
                probe_dyn,
                callbacks,
            )
        });

        let start = Instant::now();
        while !ready_file.exists() {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "timed out waiting for multiview daemon ready_file"
            );
            thread::sleep(Duration::from_millis(20));
        }

        // Verify daemon.sock exists with 0600 permissions.
        let sock_meta = fs::symlink_metadata(daemon_socket_path(&state_dir)).unwrap();
        assert_eq!(sock_meta.permissions().mode() & 0o777, 0o600);

        // Ping -> Pong
        let pong = send_daemon_request(&state_dir, &DaemonRequest::Ping).unwrap();
        match pong {
            DaemonResponse::Pong {
                pid,
                ws_id,
                lower_dir,
                branch,
            } => {
                assert_eq!(pid, std::process::id());
                assert_eq!(ws_id, "mv-ws");
                assert_eq!(lower_dir, fs::canonicalize(&lower).unwrap());
                assert_eq!(branch, "main");
            }
            other => panic!("unexpected Ping response: {other:?}"),
        }

        // Initial ListViews has primary view only.
        let initial_views = query_daemon_views(&state_dir).expect("daemon reachable");
        assert_eq!(initial_views.len(), 1);
        assert_eq!(initial_views[0].view_id, "primary");
        assert!(initial_views[0].is_primary);

        // Reject overriding "primary", removing "primary", or nesting inside lower_dir.
        assert!(matches!(
            send_daemon_request(
                &state_dir,
                &DaemonRequest::CreateView {
                    view_id: Some("primary".into()),
                    mountpoint: root.path().join("bad_primary"),
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("s-bad"),
                },
            )
            .unwrap(),
            DaemonResponse::Error { .. }
        ));
        let nested_in_lower = lower.join("nested_bad_view");
        assert!(matches!(
            send_daemon_request(
                &state_dir,
                &DaemonRequest::CreateView {
                    view_id: Some("bad-nested".into()),
                    mountpoint: nested_in_lower.clone(),
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("s-nested"),
                },
            )
            .unwrap(),
            DaemonResponse::Error { .. }
        ));
        assert!(
            !nested_in_lower.exists(),
            "failed nested CreateView must not pollute lower_dir"
        );
        assert!(matches!(
            send_daemon_request(
                &state_dir,
                &DaemonRequest::RemoveView {
                    target: "primary".into(),
                },
            )
            .unwrap(),
            DaemonResponse::Error { .. }
        ));

        // CreateView A (auto-creates missing directory with 0755, default view_id = session_id).
        let view_a_mnt = root.path().join("ws_agy_a");
        assert!(!view_a_mnt.exists());
        let resp_a = send_daemon_request(
            &state_dir,
            &DaemonRequest::CreateView {
                view_id: None,
                mountpoint: view_a_mnt.clone(),
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("agy-s1"),
            },
        )
        .unwrap();
        match resp_a {
            DaemonResponse::ViewCreated { view } => {
                assert_eq!(view.view_id, "agy-s1");
                assert!(!view.is_primary);
                assert_eq!(view.trust_level, TrustLevel::L3);
            }
            other => panic!("expected ViewCreated for agy-s1, got {other:?}"),
        }
        assert!(is_mountpoint_mounted(
            &fs::canonicalize(&view_a_mnt).unwrap()
        ));

        // Duplicate view_id or overlapping mountpoint must fail cleanly.
        assert!(matches!(
            send_daemon_request(
                &state_dir,
                &DaemonRequest::CreateView {
                    view_id: Some("agy-s1".into()),
                    mountpoint: root.path().join("ws_dup"),
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("agy-s1"),
                },
            )
            .unwrap(),
            DaemonResponse::Error { .. }
        ));

        // CreateView B (remains active until primary unmount to verify cascade cleanup) & View C (externally unmounted).
        let view_b_mnt = root.path().join("ws_agy_b");
        assert!(matches!(
            send_daemon_request(
                &state_dir,
                &DaemonRequest::CreateView {
                    view_id: Some("view-b".into()),
                    mountpoint: view_b_mnt.clone(),
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("agy-s2"),
                },
            )
            .unwrap(),
            DaemonResponse::ViewCreated { .. }
        ));
        let view_c_mnt = root.path().join("ws_agy_c");
        assert!(matches!(
            send_daemon_request(
                &state_dir,
                &DaemonRequest::CreateView {
                    view_id: Some("view-c".into()),
                    mountpoint: view_c_mnt.clone(),
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("agy-s3"),
                },
            )
            .unwrap(),
            DaemonResponse::ViewCreated { .. }
        ));

        assert_eq!(query_daemon_views(&state_dir).unwrap().len(), 4);

        // Write through primary, view A, view B, and view C concurrently without fsync.
        fs::write(primary_mnt.join("p.txt"), b"primary").unwrap();
        fs::write(view_a_mnt.join("a.txt"), b"view-a").unwrap();
        fs::write(view_b_mnt.join("b.txt"), b"view-b").unwrap();
        fs::write(view_c_mnt.join("c.txt"), b"view-c").unwrap();
        assert_eq!(fs::read(primary_mnt.join("b.txt")).unwrap(), b"view-b");

        // Externally unmount view C via fusermount3 -u; ListViews must prune it and invoke on_unregister_view.
        unmount(&view_c_mnt).unwrap();
        let after_ext_unmount = query_daemon_views(&state_dir).unwrap();
        assert_eq!(after_ext_unmount.len(), 3);
        assert!(!after_ext_unmount.iter().any(|v| v.view_id == "view-c"));
        assert!(
            unregistered_log
                .lock()
                .unwrap()
                .contains(&"view-c".to_string())
        );

        // RemoveView A by mountpoint path (with trailing slash) -> clean unmount + callback.
        let remove_a = send_daemon_request(
            &state_dir,
            &DaemonRequest::RemoveView {
                target: format!("{}/", view_a_mnt.display()),
            },
        )
        .unwrap();
        match remove_a {
            DaemonResponse::ViewRemoved { view_id, .. } => assert_eq!(view_id, "agy-s1"),
            other => panic!("expected ViewRemoved for agy-s1, got {other:?}"),
        }
        assert!(!is_mountpoint_mounted(&view_a_mnt));

        // Now unmount primary while view-b is still active -> must stop daemon.sock, unmount view-b, and flush 10s coalescer!
        let canon_view_b = fs::canonicalize(&view_b_mnt).unwrap();
        assert!(is_mountpoint_mounted(&canon_view_b));
        unmount(&primary_mnt).unwrap();
        daemon_thread.join().unwrap().unwrap();

        assert!(
            fs::symlink_metadata(daemon_socket_path(&state_dir)).is_err(),
            "daemon.sock must be removed on primary exit"
        );
        assert!(query_daemon_views(&state_dir).is_none());
        assert!(
            !is_mountpoint_mounted(&primary_mnt),
            "primary mount must not remain mounted"
        );
        assert!(
            !is_mountpoint_mounted(&canon_view_b),
            "secondary view-b must be cleanly unmounted on primary exit"
        );
        assert_eq!(registered_log.lock().unwrap().len(), 3);
        assert!(
            unregistered_log
                .lock()
                .unwrap()
                .contains(&"view-b".to_string())
        );

        // Check all 4 buffered writes were flushed to MetaDb by shared.shutdown() with exact attribution.
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 50,
                ..HistoryFilter::default()
            })
            .unwrap();
        for (rel, expected_actor, expected_session, expected_trust) in [
            ("p.txt", "user:local", "human-main", TrustLevel::L1),
            ("a.txt", "agent:antigravity", "agy-s1", TrustLevel::L3),
            ("b.txt", "agent:antigravity", "agy-s2", TrustLevel::L3),
            ("c.txt", "agent:antigravity", "agy-s3", TrustLevel::L3),
        ] {
            let ev = events
                .iter()
                .find(|e| e.rel_path.as_str() == rel)
                .unwrap_or_else(|| panic!("missing flushed event for {rel}"));
            assert_eq!(ev.actor_id.as_str(), expected_actor);
            assert_eq!(ev.session_id.as_str(), expected_session);
            assert_eq!(ev.trust_level, expected_trust);
        }
    }

    #[test]
    fn run_mount_and_run_mount_multiview_reject_invalid_ws_id() {
        use crate::fuse_fs::DefaultProcProbe;
        use epochfs_core::cas::CasConfig;
        use epochfs_core::model::BranchId;

        let root = tempfile::TempDir::new().unwrap();
        let lower = root.path().join("lower");
        let mnt = root.path().join("mnt");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&mnt).unwrap();

        for (idx, bad_ws) in [
            "", ".", "..", "bad,ws", "bad ws", r"bad\ws", "bad:ws", "bad\nws",
        ]
        .into_iter()
        .enumerate()
        {
            let err_pass = run_mount(&lower, &mnt, bad_ws, None)
                .expect_err("run_mount must reject invalid ws_id");
            assert!(
                matches!(err_pass, EpochError::InvalidArgument(_)),
                "expected InvalidArgument for '{bad_ws}', got {err_pass:?}"
            );

            // Use a fresh per-iteration state directory so concurrent `fork() -> execve()` calls
            // in sibling FUSE tests never hold a transient inherited `flock` on a reused lockfile.
            let state_int = root.path().join(format!("state_int_{idx}"));
            let (journal_int, _) = Journal::open(&state_int).unwrap();
            let cas_int = CasStore::open(&state_int, CasConfig::default()).unwrap();
            let err_int = run_mount_intercepted(
                &lower,
                &mnt,
                bad_ws,
                None,
                journal_int,
                cas_int,
                InterceptConfig {
                    state_dir: state_int,
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::from_millis(50),
                },
            )
            .expect_err("run_mount_intercepted must reject invalid ws_id");
            assert!(
                matches!(err_int, EpochError::InvalidArgument(_)),
                "expected InvalidArgument for '{bad_ws}', got {err_int:?}"
            );

            let state_mv = root.path().join(format!("state_mv_{idx}"));
            let (journal, _) = Journal::open(&state_mv).unwrap();
            let cas = CasStore::open(&state_mv, CasConfig::default()).unwrap();
            let err_mv = run_mount_multiview(
                &lower,
                &mnt,
                bad_ws,
                None,
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_mv,
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::from_millis(50),
                },
                Arc::new(DefaultProcProbe),
                MultiViewCallbacks::default(),
            )
            .expect_err("run_mount_multiview must reject invalid ws_id");
            assert!(
                matches!(err_mv, EpochError::InvalidArgument(_)),
                "expected InvalidArgument for '{bad_ws}', got {err_mv:?}"
            );
        }
    }

    #[test]
    fn multiview_ws_id_mountinfo_filter_never_unmounts_foreign_workspace_mount() {
        use crate::fuse_fs::DefaultProcProbe;
        use epochfs_core::cas::CasConfig;
        use epochfs_core::model::BranchId;
        use std::thread;
        use std::time::Instant;

        let fuse_ok = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_ok()
            && Command::new("fusermount3")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !fuse_ok {
            eprintln!("skipping foreign ws_id mountinfo isolation test: FUSE unavailable");
            return;
        }

        let root = tempfile::TempDir::new().unwrap();
        let lower_a = root.path().join("lower_a");
        let lower_b = root.path().join("lower_b");
        let mnt_a = root.path().join("mnt_a");
        let shared_sec_mnt = root.path().join("reused_sec");
        let state_a = root.path().join("state_a");
        let ready_a = root.path().join("ready_a");
        let ready_b = root.path().join("ready_b");
        fs::create_dir_all(&lower_a).unwrap();
        fs::create_dir_all(&lower_b).unwrap();
        fs::create_dir_all(&mnt_a).unwrap();
        fs::create_dir_all(&shared_sec_mnt).unwrap();
        fs::write(lower_b.join("foreign.txt"), b"from-ws-b").unwrap();

        let (journal_a, _) = Journal::open(&state_a).unwrap();
        let cas_a = CasStore::open(&state_a, CasConfig::default()).unwrap();
        let lower_a_bg = lower_a.clone();
        let mnt_a_bg = mnt_a.clone();
        let state_a_bg = state_a.clone();
        let ready_a_bg = ready_a.clone();
        let daemon_a = thread::spawn(move || {
            run_mount_multiview(
                &lower_a_bg,
                &mnt_a_bg,
                "ws-alpha",
                Some(&ready_a_bg),
                journal_a,
                cas_a,
                InterceptConfig {
                    state_dir: state_a_bg,
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::from_millis(50),
                },
                Arc::new(DefaultProcProbe),
                MultiViewCallbacks::default(),
            )
        });

        let start = Instant::now();
        while !ready_a.exists() {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(15));
        }

        assert!(matches!(
            send_daemon_request(
                &state_a,
                &DaemonRequest::CreateView {
                    view_id: Some("sec-a".into()),
                    mountpoint: shared_sec_mnt.clone(),
                    actor_id: ActorId::new("agent:antigravity"),
                    session_id: SessionId::new("s-a"),
                },
            )
            .unwrap(),
            DaemonResponse::ViewCreated { .. }
        ));

        struct CleanupMountGuard {
            mounts: Vec<PathBuf>,
        }
        impl Drop for CleanupMountGuard {
            fn drop(&mut self) {
                for m in self.mounts.iter().rev() {
                    if is_mountpoint_mounted(m) {
                        let _ = run_fusermount("-uz", m);
                    }
                }
            }
        }
        let canon_sec = fs::canonicalize(&shared_sec_mnt).unwrap();
        let canon_mnt_a = fs::canonicalize(&mnt_a).unwrap();
        let _cleanup_guard = CleanupMountGuard {
            mounts: vec![canon_mnt_a, canon_sec.clone()],
        };

        let sec_exits_before = test_secondary_exit_count(&canon_sec);
        // Externally unmount ws-alpha's secondary view, then wait for `sec-a`'s session thread to
        // finish `fuser::Mount::drop` (which in fuser 0.15.1 calls `fusermount3 -u` by path due to
        // an inverted POLLERR check) before mounting `ws-beta` on the exact same directory.
        unmount(&shared_sec_mnt).unwrap();
        let wait_sec = Instant::now();
        while test_secondary_exit_count(&canon_sec) == sec_exits_before {
            assert!(
                wait_sec.elapsed() < Duration::from_secs(5),
                "timed out waiting for externally unmounted secondary view thread to exit"
            );
            thread::sleep(Duration::from_millis(5));
        }

        let lower_b_bg = lower_b.clone();
        let sec_b_bg = shared_sec_mnt.clone();
        let ready_b_bg = ready_b.clone();
        let daemon_b =
            thread::spawn(move || run_mount(&lower_b_bg, &sec_b_bg, "ws-beta", Some(&ready_b_bg)));
        let start_b = Instant::now();
        while !ready_b.exists() {
            assert!(start_b.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(15));
        }
        assert!(is_mountpoint_currently_mounted(&canon_sec, Some("ws-beta")));
        assert!(!is_mountpoint_currently_mounted(
            &canon_sec,
            Some("ws-alpha")
        ));

        // Shutting down ws-alpha MUST prune its exited secondary view WITHOUT unmounting ws-beta!
        unmount(&mnt_a).unwrap();
        daemon_a.join().unwrap().unwrap();

        assert!(
            is_mountpoint_currently_mounted(&canon_sec, Some("ws-beta")),
            "ws-alpha teardown must NEVER unmount ws-beta mounted at the reused directory"
        );
        assert_eq!(
            fs::read(shared_sec_mnt.join("foreign.txt")).unwrap(),
            b"from-ws-b"
        );

        unmount(&shared_sec_mnt).unwrap();
        daemon_b.join().unwrap().unwrap();
    }

    #[test]
    fn reject_control_chars_enforced_in_build_multiview_probe_and_create_view() {
        use crate::fuse_fs::DefaultProcProbe;
        use epochfs_core::cas::CasConfig;
        use epochfs_core::model::BranchId;

        let dir = tempfile::TempDir::new().unwrap();
        let lower = dir.path().join("lower");
        let primary_mnt = dir.path().join("mnt_primary");
        let rt_dir = dir.path().join("runtime");
        let state_dir = dir.path().join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&primary_mnt).unwrap();
        fs::create_dir_all(&state_dir).unwrap();

        let ctrl_samples = [
            "\n", "\r", "\t", "\0", "bad\nid", "bad\rid", "bad\tid", "bad\0id",
        ];

        // 1. Direct helper checks (empty, whitespace-only, and control chars).
        assert!(matches!(
            reject_control_chars("actor_id", ""),
            Err(EpochError::InvalidArgument(_))
        ));
        assert!(matches!(
            reject_control_chars("actor_id", "   "),
            Err(EpochError::InvalidArgument(_))
        ));
        for bad in ctrl_samples {
            assert!(
                matches!(
                    reject_control_chars("id", bad),
                    Err(EpochError::InvalidArgument(_))
                ),
                "reject_control_chars must reject {bad:?}"
            );
        }

        // 2. `build_multiview_probe` rejects control chars in `actor_id`, `session_id`, and `view_id`.
        for bad in ctrl_samples {
            let err_actor = build_multiview_probe(
                &primary_mnt,
                Some(rt_dir.clone()),
                Some((ActorId::new(bad), SessionId::new("valid-session"))),
            )
            .expect_err("build_multiview_probe must reject control char in actor_id");
            assert!(matches!(err_actor, EpochError::InvalidArgument(_)));

            let err_sess = build_multiview_probe(
                &primary_mnt,
                Some(rt_dir.clone()),
                Some((ActorId::new("agent:antigravity"), SessionId::new(bad))),
            )
            .expect_err("build_multiview_probe must reject control char in session_id");
            assert!(matches!(err_sess, EpochError::InvalidArgument(_)));
        }

        let (probe, callbacks) =
            build_multiview_probe(&primary_mnt, Some(rt_dir.clone()), None).unwrap();
        for (idx, bad) in ctrl_samples.into_iter().enumerate() {
            (callbacks.on_register_view)(&ActiveViewInfo {
                view_id: bad.to_string(),
                mountpoint: dir.path().join(format!("bad_v_{idx}")),
                is_primary: false,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("valid-session"),
                trust_level: TrustLevel::L3,
            });
            assert!(
                probe.get_view(bad).is_none(),
                "on_register_view must ignore view_id containing control chars: {bad:?}"
            );

            let v_actor = format!("bad-actor-{idx}");
            (callbacks.on_register_view)(&ActiveViewInfo {
                view_id: v_actor.clone(),
                mountpoint: dir.path().join(format!("bad_a_{idx}")),
                is_primary: false,
                actor_id: ActorId::new(bad),
                session_id: SessionId::new("valid-session"),
                trust_level: TrustLevel::L3,
            });
            assert!(probe.get_view(&v_actor).is_none());

            let v_sess = format!("bad-sess-{idx}");
            (callbacks.on_register_view)(&ActiveViewInfo {
                view_id: v_sess.clone(),
                mountpoint: dir.path().join(format!("bad_s_{idx}")),
                is_primary: false,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new(bad),
                trust_level: TrustLevel::L3,
            });
            assert!(probe.get_view(&v_sess).is_none());
        }

        // 3. `DaemonRequest::CreateView` rejects `\n`, `\r`, `\t`, and `\0` in `actor_id`, `session_id`, and `view_id`.
        let canon_lower = fs::canonicalize(&lower).unwrap();
        let canon_state = fs::canonicalize(&state_dir).unwrap();
        let (journal, _) = Journal::open(&canon_state).unwrap();
        let cas = CasStore::open(&canon_state, CasConfig::default()).unwrap();
        let shared = SharedInterceptRuntime::new(
            canon_lower.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: canon_state.clone(),
                branch_id: BranchId::new("main"),
                coalesce_window: Duration::from_millis(50),
            },
            Arc::new(DefaultProcProbe),
        )
        .unwrap();

        let control = DaemonControlState {
            cache: None,
            ws_id: "ws-ctrl".to_string(),
            canon_lower,
            state_dir: canon_state,
            branch: "main".to_string(),
            shared: Arc::clone(&shared),
            callbacks: MultiViewCallbacks::default(),
            views: Mutex::new(Vec::new()),
        };

        for (idx, bad) in ctrl_samples.into_iter().enumerate() {
            let mnt_target = dir.path().join(format!("mnt_ctrl_{idx}"));

            let resp_actor = control.handle_request(DaemonRequest::CreateView {
                view_id: Some("valid-view".to_string()),
                mountpoint: mnt_target.clone(),
                actor_id: ActorId::new(bad),
                session_id: SessionId::new("valid-session"),
            });
            assert!(
                matches!(resp_actor, DaemonResponse::Error { .. }),
                "CreateView must reject actor_id {bad:?}, got {resp_actor:?}"
            );

            let resp_sess = control.handle_request(DaemonRequest::CreateView {
                view_id: Some("valid-view".to_string()),
                mountpoint: mnt_target.clone(),
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new(bad),
            });
            assert!(
                matches!(resp_sess, DaemonResponse::Error { .. }),
                "CreateView must reject session_id {bad:?}, got {resp_sess:?}"
            );

            let resp_view = control.handle_request(DaemonRequest::CreateView {
                view_id: Some(bad.to_string()),
                mountpoint: mnt_target.clone(),
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("valid-session"),
            });
            assert!(
                matches!(resp_view, DaemonResponse::Error { .. }),
                "CreateView must reject view_id {bad:?}, got {resp_view:?}"
            );
            assert!(
                !mnt_target.exists(),
                "rejected CreateView must not create mountpoint directory"
            );
        }

        shared.shutdown();
    }

    #[test]
    fn spawn_unmount_signal_waiter_stops_and_joins_cleanly_without_signal() {
        use std::time::Instant;

        let mut sigset = SigSet::empty();
        sigset.add(Signal::SIGINT);
        sigset.add(Signal::SIGTERM);
        let mut old_mask = SigSet::empty();
        pthread_sigmask(SigmaskHow::SIG_BLOCK, Some(&sigset), Some(&mut old_mask)).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let handle =
            spawn_unmount_signal_waiter(sigset, Arc::clone(&stop), PathBuf::from("/nonexistent"));

        thread::sleep(Duration::from_millis(120));
        assert!(
            !handle.is_finished(),
            "waiter should keep polling on EAGAIN timeout while stop is false"
        );

        let join_start = Instant::now();
        stop.store(true, Ordering::Release);
        handle
            .join()
            .expect("signal waiter thread must join cleanly");
        assert!(
            join_start.elapsed() < Duration::from_secs(1),
            "signal waiter must exit promptly after stop=true"
        );

        pthread_sigmask(SigmaskHow::SIG_SETMASK, Some(&old_mask), None).unwrap();
    }

    #[test]
    fn linux_vfs_host_lifecycle_and_busy_secondary_teardown_flush() {
        use std::time::Instant;

        use epochfs_core::cas::CasConfig;
        use epochfs_core::coalesce::PathRouter;
        use epochfs_core::model::BranchId;
        use epochfs_core::version::HistoryFilter;
        use epochfs_core::wal_meta::MetaDb;

        let fuse_ok = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_ok()
            && Command::new("fusermount3")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !fuse_ok {
            eprintln!("skipping LinuxVfsHost live daemon test: FUSE unavailable");
            return;
        }

        let root = tempfile::TempDir::new().unwrap();
        let lower = root.path().join("lower");
        let primary_mnt = root.path().join("mnt_primary");
        let state_dir = root.path().join("state");
        let rt_dir = root.path().join("runtime");
        let ready_file = root.path().join("ready");
        fs::create_dir_all(&lower).unwrap();
        fs::create_dir_all(&primary_mnt).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&rt_dir).unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch_id)
            .unwrap();

        let (base_probe, base_cb) =
            build_multiview_probe(&primary_mnt, Some(rt_dir), None).unwrap();
        let unregistered_views: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let unreg_log = Arc::clone(&unregistered_views);
        let orig_unreg = base_cb.on_unregister_view;
        let callbacks = MultiViewCallbacks {
            on_register_view: base_cb.on_register_view,
            on_unregister_view: Box::new(move |vid| {
                unreg_log.lock().unwrap().push(vid.to_string());
                orig_unreg(vid);
            }),
        };

        let lower_bg = lower.clone();
        let mnt_bg = primary_mnt.clone();
        let state_bg = state_dir.clone();
        let ready_bg = ready_file.clone();
        let probe_bg: Arc<dyn AttributionProbe> = base_probe;
        let daemon_thread = thread::spawn(move || {
            run_mount_multiview(
                &lower_bg,
                &mnt_bg,
                "ws-vfshost",
                Some(&ready_bg),
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_bg,
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::from_secs(10),
                },
                probe_bg,
                callbacks,
            )
        });

        let start = Instant::now();
        while !ready_file.exists() {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(15));
        }

        let host = LinuxVfsHost::new(&state_dir);
        assert_eq!(host.state_dir(), state_dir.as_path());

        // Control chars and reserved "primary" view_id are rejected as InvalidArgument.
        for bad_spec in [
            ViewMountSpec {
                view_id: "bad\nview".into(),
                lower_dir: lower.clone(),
                mount_point: root.path().join("bad1"),
                default_actor: ActorId::new("agent:antigravity"),
                default_session: SessionId::new("s1"),
            },
            ViewMountSpec {
                view_id: "primary".into(),
                lower_dir: lower.clone(),
                mount_point: root.path().join("bad2"),
                default_actor: ActorId::new("agent:antigravity"),
                default_session: SessionId::new("s2"),
            },
        ] {
            let err = host.mount(&bad_spec).unwrap_err();
            assert!(
                matches!(err, EpochError::InvalidArgument(_)),
                "expected InvalidArgument, got {err:?}"
            );
        }

        // Mount secondary view 1 via VfsSessionHost::mount, query via query_daemon_views, write, and unmount via VfsSessionHost::unmount.
        let sec1_mnt = root.path().join("vfs_sec_1");
        host.mount(&ViewMountSpec {
            view_id: "vfs-sec-1".into(),
            lower_dir: lower.clone(),
            mount_point: sec1_mnt.clone(),
            default_actor: ActorId::new("agent:antigravity"),
            default_session: SessionId::new("sess-vfs-1"),
        })
        .unwrap();

        let active = query_daemon_views(&state_dir).expect("daemon reachable");
        assert_eq!(active.len(), 2);
        let v1 = active.iter().find(|v| v.view_id == "vfs-sec-1").unwrap();
        assert!(!v1.is_primary);
        assert_eq!(v1.actor_id.as_str(), "agent:antigravity");
        assert_eq!(v1.session_id.as_str(), "sess-vfs-1");
        assert_eq!(v1.trust_level, TrustLevel::L3);

        fs::write(sec1_mnt.join("from_vfs_host.txt"), b"via-vfs-host").unwrap();
        assert_eq!(
            fs::read(primary_mnt.join("from_vfs_host.txt")).unwrap(),
            b"via-vfs-host"
        );

        // Busy secondary view rejects VfsSessionHost::unmount without detaching from daemon.
        {
            let _held = fs::File::open(sec1_mnt.join("from_vfs_host.txt")).unwrap();
            assert!(host.unmount(&sec1_mnt).is_err());
            assert_eq!(query_daemon_views(&state_dir).unwrap().len(), 2);
        }

        // Once idle, VfsSessionHost::unmount removes the secondary view cleanly via daemon.sock.
        host.unmount(&sec1_mnt).unwrap();
        let after_remove = query_daemon_views(&state_dir).unwrap();
        assert_eq!(after_remove.len(), 1);
        assert_eq!(after_remove[0].view_id, "primary");
        assert!(!is_mountpoint_mounted(&sec1_mnt));

        // Mount secondary view 2 and hold a staged writable FD open for 300ms (>200ms) across
        // primary unmount via `host.unmount(&primary_mnt)` (which exercises RemoveView -> primary fallback -> unmount)
        // AND exercises `teardown_all_secondary_views` busy fallback (5s poll) + `engine().flush_all()`!
        let sec2_mnt = root.path().join("vfs_sec_2");
        host.mount(&ViewMountSpec {
            view_id: "vfs-sec-2".into(),
            lower_dir: lower.clone(),
            mount_point: sec2_mnt.clone(),
            default_actor: ActorId::new("agent:claude-code"),
            default_session: SessionId::new("sess-vfs-2"),
        })
        .unwrap();

        let mut open_staged = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(sec2_mnt.join("delayed_release.txt"))
            .unwrap();
        open_staged.write_all(b"flushed-on-teardown").unwrap();

        let closer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(300));
            drop(open_staged);
        });

        // Unmount primary via `VfsSessionHost::unmount` (falls back from primary RemoveView error to `unmount`).
        host.unmount(&primary_mnt).unwrap();
        closer.join().unwrap();
        daemon_thread.join().unwrap().unwrap();

        assert!(!is_mountpoint_mounted(&primary_mnt));
        assert!(!is_mountpoint_mounted(&sec2_mnt));
        let unreg = unregistered_views.lock().unwrap().clone();
        assert!(unreg.contains(&"vfs-sec-1".to_string()), "{unreg:?}");
        assert!(
            unreg.contains(&"vfs-sec-2".to_string()),
            "teardown_all_secondary_views must join delayed-close secondary view within 5s and invoke on_unregister_view: {unreg:?}"
        );

        // Both buffered writes (including `delayed_release.txt` promoted during secondary release() in teardown)
        // must be committed to MetaDb with L3 attribution!
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 50,
                ..HistoryFilter::default()
            })
            .unwrap();
        for (rel, actor, session) in [
            ("from_vfs_host.txt", "agent:antigravity", "sess-vfs-1"),
            ("delayed_release.txt", "agent:claude-code", "sess-vfs-2"),
        ] {
            let ev = events
                .iter()
                .find(|e| e.rel_path.as_str() == rel)
                .unwrap_or_else(|| panic!("missing flushed event for {rel}: {events:?}"));
            assert_eq!(ev.actor_id.as_str(), actor);
            assert_eq!(ev.session_id.as_str(), session);
            assert_eq!(ev.trust_level, TrustLevel::L3);
        }
    }

    #[test]
    fn daemon_socket_for_branch_and_placement_validation() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let state_dir = root.join("state");
        let fork_a = state_dir.join("forks/branch-a");
        let fork_b = state_dir.join("forks/branch-b");
        let other_lower = root.join("other_lower");
        let mnt = root.join("mnt");
        let mnt_inside_state = state_dir.join("mnt_bad");
        fs::create_dir_all(&fork_a).unwrap();
        fs::create_dir_all(&fork_b).unwrap();
        fs::create_dir_all(&other_lower).unwrap();
        fs::create_dir_all(&mnt).unwrap();
        fs::create_dir_all(&mnt_inside_state).unwrap();

        assert_eq!(
            daemon_socket_for_branch(&state_dir, "main"),
            daemon_socket_path(&state_dir)
        );
        assert_eq!(
            daemon_socket_for_branch(&state_dir, "branch-a"),
            state_dir.join("sockets/branch-a.sock")
        );
        let long_branch = "b".repeat(128);
        assert_eq!(
            daemon_socket_for_branch(&state_dir, &long_branch),
            state_dir
                .join("sockets")
                .join(format!("{long_branch}.sock"))
        );

        for bad_branch in ["", ".", "..", "../evil", "a/b", "bad branch"] {
            let err = send_branch_daemon_request(&state_dir, bad_branch, &DaemonRequest::Ping)
                .unwrap_err();
            assert!(
                matches!(err, EpochError::InvalidArgument(_)),
                "expected InvalidArgument for '{bad_branch}', got {err:?}"
            );
            assert!(matches!(
                LinuxVfsHost::for_branch(&state_dir, bad_branch).unwrap_err(),
                EpochError::InvalidArgument(_)
            ));
        }

        // Main rejects fork_a as lower_dir; branch-a allows its own fork_a dir; branch-a rejects fork_b or subdir of fork_a.
        assert!(validate_state_dir_placement(&state_dir, &fork_a, Some(&mnt)).is_err());
        assert_eq!(
            validate_state_dir_placement_for_branch(&state_dir, &fork_a, Some(&mnt), "branch-a")
                .unwrap(),
            state_dir
        );
        assert!(
            validate_state_dir_placement_for_branch(&state_dir, &fork_b, Some(&mnt), "branch-a")
                .is_err()
        );
        let fork_a_sub = fork_a.join("sub");
        fs::create_dir_all(&fork_a_sub).unwrap();
        assert!(
            validate_state_dir_placement_for_branch(
                &state_dir,
                &fork_a_sub,
                Some(&mnt),
                "branch-a"
            )
            .is_err()
        );
        // Mountpoint inside state_dir is always rejected even for branch-a.
        assert!(
            validate_state_dir_placement_for_branch(
                &state_dir,
                &fork_a,
                Some(&mnt_inside_state),
                "branch-a"
            )
            .is_err()
        );
        // External lower_dir works for any valid branch.
        assert_eq!(
            validate_state_dir_placement_for_branch(
                &state_dir,
                &other_lower,
                Some(&mnt),
                "branch-a"
            )
            .unwrap(),
            state_dir
        );

        let host_default = LinuxVfsHost::new(&state_dir);
        assert_eq!(host_default.branch(), "main");
        let host_branch = LinuxVfsHost::for_branch(&state_dir, "branch-a").unwrap();
        assert_eq!(host_branch.branch(), "branch-a");
    }

    #[test]
    fn daemon_control_state_propagates_errors_and_guards_fork_create_view() {
        use crate::fuse_fs::DefaultProcProbe;
        use epochfs_core::cas::CasConfig;
        use epochfs_core::coalesce::PathRouter;
        use epochfs_core::model::BranchId;

        let dir = tempfile::TempDir::new().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let lower_main = root.join("lower_main");
        let state_dir = root.join("state");
        fs::create_dir_all(&lower_main).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(lower_main.join("seed.txt"), b"v1").unwrap();

        let (mut journal_main, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_main).unwrap();
        journal_main
            .ensure_baseline_seeded(&lower_main, &cas, &router, &BranchId::new("main"))
            .unwrap();
        drop(journal_main);

        // Fork `branch-a` so `<state_dir>/forks/branch-a` is a real materialized fork lower dir.
        epochfs_core::version::fork_branch(
            &state_dir,
            &lower_main,
            &BranchId::new("main"),
            &epochfs_core::version::ForkOptions {
                new_branch: "branch-a".to_string(),
                source_rev: "@head".to_string(),
                actor_id: None,
                session_id: None,
                tool: None,
                trust_level: None,
                evidence: None,
            },
        )
        .unwrap();

        let fork_lower = state_dir.join("forks/branch-a");
        let (journal_a, _) =
            Journal::open_for_branch(&state_dir, &BranchId::new("branch-a")).unwrap();
        let shared = SharedInterceptRuntime::new(
            fork_lower.clone(),
            journal_a,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: BranchId::new("branch-a"),
                coalesce_window: Duration::from_millis(50),
            },
            Arc::new(DefaultProcProbe),
        )
        .unwrap();

        let control = DaemonControlState {
            cache: None,
            ws_id: "ws-fork-ctrl".to_string(),
            canon_lower: fork_lower,
            state_dir: state_dir.clone(),
            branch: "branch-a".to_string(),
            shared: Arc::clone(&shared),
            callbacks: MultiViewCallbacks::default(),
            views: Mutex::new(Vec::new()),
        };

        // Flush succeeds cleanly.
        assert_eq!(
            control.handle_request(DaemonRequest::Flush),
            DaemonResponse::Flushed
        );

        // CheckpointCreate rejects invalid name (InvalidArgument) and duplicate name (Conflict).
        match control.handle_request(DaemonRequest::CheckpointCreate {
            name: "".to_string(),
            note: None,
            actor_id: None,
            session_id: None,
        }) {
            DaemonResponse::Error { message } => {
                assert!(
                    message.contains("invalid argument") || message.contains("empty"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected Error for empty checkpoint name, got {other:?}"),
        }

        assert!(matches!(
            control.handle_request(DaemonRequest::CheckpointCreate {
                name: "cp-fork-1".to_string(),
                note: None,
                actor_id: None,
                session_id: None,
            }),
            DaemonResponse::CheckpointCreated { .. }
        ));
        match control.handle_request(DaemonRequest::CheckpointCreate {
            name: "cp-fork-1".to_string(),
            note: None,
            actor_id: None,
            session_id: None,
        }) {
            DaemonResponse::Error { message } => {
                assert!(
                    message.contains("conflict"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected Conflict Error for duplicate checkpoint, got {other:?}"),
        }

        // Restore rejects unknown checkpoint (NotFound) and `@work` (InvalidArgument).
        match control.handle_request(DaemonRequest::Restore {
            rev: "does-not-exist".to_string(),
            paths: Vec::new(),
            force: false,
            is_rollback: false,
            actor_id: None,
            session_id: None,
        }) {
            DaemonResponse::Error { message } => {
                assert!(
                    message.contains("not found"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected NotFound Error, got {other:?}"),
        }
        match control.handle_request(DaemonRequest::Restore {
            rev: "@work".to_string(),
            paths: Vec::new(),
            force: false,
            is_rollback: false,
            actor_id: None,
            session_id: None,
        }) {
            DaemonResponse::Error { message } => {
                assert!(
                    message.contains("invalid argument"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected InvalidArgument Error, got {other:?}"),
        }

        // CreateView on forked branch must STILL reject placing a view mountpoint inside `state_dir`.
        let bad_view_in_state = state_dir.join("bad_view");
        match control.handle_request(DaemonRequest::CreateView {
            view_id: Some("bad-in-state".to_string()),
            mountpoint: bad_view_in_state.clone(),
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("s-bad"),
        }) {
            DaemonResponse::Error { message } => {
                assert!(
                    message.contains("state dir") || message.contains("overlap"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected Error for mountpoint inside state_dir, got {other:?}"),
        }
        assert!(!bad_view_in_state.exists());

        shared.shutdown();
    }

    #[test]
    fn flush_readsets_daemon_request_does_not_flush_pending_write_coalescer() {
        use crate::fuse_fs::DefaultProcProbe;
        use epochfs_core::cas::CasConfig;
        use epochfs_core::coalesce::PathRouter;
        use epochfs_core::intercept::{ViewSessionCore, open_flags};
        use epochfs_core::model::BranchId;
        use epochfs_core::runtime::ROOT_INODE_ID;
        use std::ffi::OsStr;
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let lower = dir.path().join("lower");
        let state = dir.path().join("state");
        fs::create_dir_all(&lower).unwrap();
        fs::write(lower.join("doc.txt"), b"v0\n").unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();
        fs::create_dir_all(&state).unwrap();
        let canon_state = fs::canonicalize(&state).unwrap();

        let cas = CasStore::open(&canon_state, CasConfig::default()).unwrap();
        let router = PathRouter::load(&canon_lower).unwrap();
        let branch_id = BranchId::new("main");
        let (mut journal, _) = Journal::open_for_branch(&canon_state, &branch_id).unwrap();
        journal
            .ensure_baseline_seeded(&canon_lower, &cas, &router, &branch_id)
            .unwrap();

        let shared = SharedInterceptRuntime::new(
            canon_lower.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: canon_state.clone(),
                branch_id,
                coalesce_window: Duration::from_secs(5),
            },
            Arc::new(DefaultProcProbe),
        )
        .unwrap();
        let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
        let attr = view
            .lookup_op(ROOT_INODE_ID, OsStr::new("doc.txt"))
            .unwrap();
        let uid = nix::unistd::Uid::current().as_raw();
        let pid = std::process::id();

        // Record a pending ReadSet entry AND an unfsynced write inside the 5s coalesce window.
        let (fh_r, _) = view
            .open_existing(pid, uid, attr.ino, open_flags::O_RDONLY)
            .unwrap();
        let _ = view.read_handle(fh_r, 0, 8).unwrap();
        view.release_handle(pid, uid, fh_r).unwrap();

        let (fh_w, _) = view
            .open_existing(
                pid,
                uid,
                attr.ino,
                open_flags::O_WRONLY | open_flags::O_TRUNC,
            )
            .unwrap();
        view.write_handle(pid, fh_w, 0, b"v1\n").unwrap();
        view.release_handle(pid, uid, fh_w).unwrap();

        let control = DaemonControlState {
            cache: None,
            ws_id: "ws-flush-rs".to_string(),
            canon_lower,
            state_dir: canon_state.clone(),
            branch: "main".to_string(),
            shared: Arc::clone(&shared),
            callbacks: MultiViewCallbacks::default(),
            views: Mutex::new(Vec::new()),
        };

        assert_eq!(
            control.handle_request(DaemonRequest::FlushReadSets),
            DaemonResponse::Flushed
        );

        let db =
            epochfs_core::wal_meta::MetaDb::open_read_only(canon_state.join("meta.db")).unwrap();
        assert_eq!(
            db.list_readset(None, Some(&BranchId::new("main")))
                .unwrap()
                .len(),
            1,
            "FlushReadSets must persist pending ReadSet entries"
        );
        assert_eq!(
            db.max_seq_for_branch(&BranchId::new("main")).unwrap(),
            None,
            "FlushReadSets must NOT prematurely flush pending WriteCoalescer events"
        );

        drop(view);
        shared.shutdown();
    }
}
