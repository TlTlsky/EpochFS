//! Thin Linux `/proc` process inspector and controlled
//! `epochfs run` session launcher backed by [`epochfs_core::attribution`].

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Once};
use std::time::Duration;

use epochfs_core::attribution::{
    CoreAttributionResolver, MAX_PROC_FILE_BYTES, ProcessBasicInfo, ProcessInspector,
    exe_basename_from_path, extract_cgroup_v2_scope_unit, parse_cmdline_bytes,
    scan_whitelisted_agent_env, scan_whitelisted_session_token, strip_deleted_suffix,
};
pub use epochfs_core::attribution::{
    SessionRegistry, default_runtime_dir, generate_session_token as generate_token, now_unix_ns,
};
use epochfs_core::model::{
    ActorId, EpochError, EvidenceSource, ReadSources, Result as CoreResult, SessionId, ToolContext,
    TrustLevel,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe, LaunchSpec, LauncherRuntime};
pub use epochfs_core::runtime::{
    CachedPidEntry, ControlledSessionRecord, DEFAULT_PID_CACHE_CAPACITY as PID_CACHE_CAPACITY,
    DEFAULT_PID_CACHE_TTL as PID_CACHE_TTL, PidLruCache, ViewKind, ViewRegistration,
    is_valid_session_token as is_valid_token,
};

static FOREGROUND_CHILD_PIDS: LazyLock<Mutex<HashSet<i32>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));
static ACTIVE_LAUNCHER_RUNS: AtomicUsize = AtomicUsize::new(0);
static SIGNAL_FORWARDER_INIT: Once = Once::new();
static SYSTEMD_RUN_HAS_EXPAND_ENV: LazyLock<bool> = LazyLock::new(|| {
    let _launcher_guard = ActiveLauncherGuard::enter();
    Command::new("systemd-run")
        .arg("--help")
        .env("LC_ALL", "C")
        .env("SYSTEMD_PAGER", "")
        .stdin(Stdio::null())
        .output()
        .is_ok_and(|out| systemd_run_help_supports_expand_env(&out.stdout, &out.stderr))
});

/// Parsed fields from `/proc/<pid>/stat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcStatInfo {
    pub comm: String,
    pub ppid: u32,
    pub starttime: u64,
}

/// Parses `(comm, ppid, starttime)` from the contents of `/proc/<pid>/stat`.
///
/// Uses the **last** `')'` in the line so `comm` values containing spaces or parentheses
/// (e.g. `"opt (test) 1"`) are extracted accurately. `starttime` is the 20th whitespace-separated
/// field after `')'` (0-based index 19); synthetic short strings with fewer than 20 trailing
/// fields default `starttime` to `0`.
#[must_use]
pub fn parse_proc_stat(raw: &str) -> Option<ProcStatInfo> {
    let open = raw.find('(')?;
    let close = raw.rfind(')')?;
    if close <= open {
        return None;
    }
    let comm = raw[open + 1..close].to_string();
    let rest = raw[close + 1..].trim_start();
    let mut fields = rest.split_whitespace();
    let _state = fields.next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    let starttime = match fields.nth(17) {
        Some(raw_st) => raw_st.parse::<u64>().ok()?,
        None => 0,
    };
    Some(ProcStatInfo {
        comm,
        ppid,
        starttime,
    })
}

/// Probes `/proc/<pid>/stat` and `/proc/<pid>/exe` to attribute a caller process.
///
/// baseline returns `("user:local", "local", ToolContext, TrustLevel::L1, EvidenceSource::UntrackedUid)`.
#[must_use]
pub fn probe_caller(
    pid: u32,
    _uid: u32,
) -> (ActorId, SessionId, ToolContext, TrustLevel, EvidenceSource) {
    let inspector = LinuxProcInspector::default();
    let (ppid, resolved_name) = match inspector.inspect_process(pid) {
        Some(info) => {
            let name = info
                .exe_path
                .as_deref()
                .and_then(exe_basename_from_path)
                .or(info.comm)
                .unwrap_or_else(|| "unknown".to_string());
            (info.ppid, name)
        }
        None => (0, "unknown".to_string()),
    };

    let tool = ToolContext {
        tool_name: resolved_name.clone(),
        pid,
        ppid,
        exe_basename: resolved_name,
    };

    (
        ActorId::new("user:local"),
        SessionId::new("local"),
        tool,
        TrustLevel::L1,
        EvidenceSource::UntrackedUid,
    )
}

/// Thin Linux `/proc` reader implementing [`ProcessInspector`] for [`CoreAttributionResolver`].
#[derive(Debug, Clone)]
pub struct LinuxProcInspector {
    proc_root: PathBuf,
}

impl Default for LinuxProcInspector {
    fn default() -> Self {
        Self::new(PathBuf::from("/proc"))
    }
}

impl LinuxProcInspector {
    /// Creates a [`LinuxProcInspector`] reading process metadata from `proc_root` (typically `/proc`).
    #[must_use]
    pub fn new(proc_root: PathBuf) -> Self {
        Self { proc_root }
    }

    /// Returns the configured `/proc` root directory.
    #[must_use]
    pub fn proc_root(&self) -> &Path {
        &self.proc_root
    }
}

impl ProcessInspector for LinuxProcInspector {
    fn inspect_process(&self, pid: u32) -> Option<ProcessBasicInfo> {
        if pid == 0 {
            return None;
        }
        let proc_dir = self.proc_root.join(pid.to_string());
        let stat_opt = read_bounded_utf8(&proc_dir.join("stat")).and_then(|s| parse_proc_stat(&s));

        if stat_opt.is_none()
            && !fs::symlink_metadata(&proc_dir)
                .map(|m| m.is_dir())
                .unwrap_or(false)
        {
            return None;
        }

        let (ppid, starttime, stat_comm) = match stat_opt {
            Some(st) => (
                st.ppid,
                st.starttime,
                (!st.comm.is_empty()).then_some(st.comm),
            ),
            None => (0, 0, None),
        };

        let comm = stat_comm.or_else(|| {
            read_bounded_utf8(&proc_dir.join("comm"))
                .map(|s| s.trim_end_matches(['\r', '\n']).to_string())
                .filter(|s| !s.is_empty())
        });

        let exe_path = read_exe_path(&self.proc_root, &proc_dir);

        Some(ProcessBasicInfo {
            comm,
            ppid,
            starttime,
            exe_path,
        })
    }

    fn read_cmdline(&self, pid: u32) -> Vec<String> {
        if pid == 0 {
            return Vec::new();
        }
        let cmdline_path = self.proc_root.join(pid.to_string()).join("cmdline");
        let Ok(file) = File::open(cmdline_path) else {
            return Vec::new();
        };
        let mut buf = Vec::new();
        if file
            .take(MAX_PROC_FILE_BYTES)
            .read_to_end(&mut buf)
            .is_err()
            || buf.is_empty()
        {
            return Vec::new();
        }
        parse_cmdline_bytes(&buf)
    }

    fn read_cgroup_v2_scope(&self, pid: u32) -> Option<String> {
        if pid == 0 {
            return None;
        }
        let raw = read_bounded_utf8(&self.proc_root.join(pid.to_string()).join("cgroup"))?;
        extract_cgroup_v2_scope_unit(&raw).map(str::to_owned)
    }

    fn read_session_token(&self, pid: u32) -> Option<String> {
        if pid == 0 {
            return None;
        }
        let file = File::open(self.proc_root.join(pid.to_string()).join("environ")).ok()?;
        scan_whitelisted_session_token(file)
    }

    fn read_agent_env_hint(&self, pid: u32) -> Option<&'static str> {
        if pid == 0 {
            return None;
        }
        let file = File::open(self.proc_root.join(pid.to_string()).join("environ")).ok()?;
        scan_whitelisted_agent_env(file)
    }

    fn is_pid_alive_with_starttime(&self, pid: u32, expected_starttime: u64) -> bool {
        if pid == 0 {
            return false;
        }
        let proc_dir = self.proc_root.join(pid.to_string());
        if let Some(raw) = read_bounded_utf8(&proc_dir.join("stat"))
            && let Some(stat) = parse_proc_stat(&raw)
        {
            return if expected_starttime != 0 && stat.starttime != 0 {
                stat.starttime == expected_starttime
            } else {
                true
            };
        }
        fs::symlink_metadata(&proc_dir)
            .map(|m| m.is_dir())
            .unwrap_or(false)
    }
}

/// Layered Linux `/proc` + mount-view + cgroup + subreaper attribution resolver.
///
/// Thin OS adapter delegating the 5-tier attribution state machine, `SessionRegistry` scan cache,
/// and live-PID `PidLruCache` directly to [`CoreAttributionResolver<LinuxProcInspector>`].
#[derive(Debug)]
pub struct LinuxAttributionProbe {
    resolver: CoreAttributionResolver<LinuxProcInspector>,
}

impl LinuxAttributionProbe {
    /// Creates a `LinuxAttributionProbe` reading live `/proc` and session records in `runtime_dir`.
    #[must_use]
    pub fn new(runtime_dir: PathBuf) -> Self {
        Self::with_roots(PathBuf::from("/proc"), runtime_dir)
    }

    /// Creates a `LinuxAttributionProbe` using [`default_runtime_dir`].
    pub fn with_default_runtime() -> CoreResult<Self> {
        Ok(Self::new(default_runtime_dir()?))
    }

    /// Creates a `LinuxAttributionProbe` with custom `proc_root` and `runtime_dir` (for deterministic tests).
    #[must_use]
    pub fn with_roots(proc_root: PathBuf, runtime_dir: PathBuf) -> Self {
        Self::with_roots_and_ttl(proc_root, runtime_dir, PID_CACHE_TTL)
    }

    /// Creates a `LinuxAttributionProbe` with custom `proc_root`, `runtime_dir`, and PID cache TTL.
    #[must_use]
    pub fn with_roots_and_ttl(proc_root: PathBuf, runtime_dir: PathBuf, ttl: Duration) -> Self {
        Self {
            resolver: CoreAttributionResolver::with_ttl(
                runtime_dir,
                LinuxProcInspector::new(proc_root),
                ttl,
            ),
        }
    }

    /// Returns a reference to the underlying [`LinuxProcInspector`].
    #[must_use]
    pub fn inspector(&self) -> &LinuxProcInspector {
        self.resolver.inspector()
    }

    /// Returns the underlying [`SessionRegistry`].
    #[must_use]
    pub fn registry(&self) -> &SessionRegistry {
        self.resolver.registry()
    }

    /// Dynamically registers or updates a workspace mount view.
    pub fn register_view(&self, reg: ViewRegistration) {
        self.resolver.register_view(reg);
    }

    /// Removes a workspace mount view registration by `view_id`.
    pub fn unregister_view(&self, view_id: &str) {
        self.resolver.unregister_view(view_id);
    }

    /// Queries a registered view by `view_id`.
    #[must_use]
    pub fn get_view(&self, view_id: &str) -> Option<ViewRegistration> {
        self.resolver.get_view(view_id)
    }

    /// Lists all currently registered workspace views sorted by `view_id`.
    #[must_use]
    pub fn list_views(&self) -> Vec<ViewRegistration> {
        self.resolver.list_views()
    }
}

impl AttributionProbe for LinuxAttributionProbe {
    fn resolve(&self, view_id: &str, pid: u32, uid: u32) -> CoreResult<AttributedIdentity> {
        self.resolver.resolve(view_id, pid, uid)
    }

    fn read_sources(&self, caller: &AttributedIdentity) -> ReadSources {
        self.resolver.read_sources(caller)
    }
}

fn read_bounded_utf8(path: &Path) -> Option<String> {
    let f = File::open(path).ok()?;
    let mut buf = Vec::new();
    f.take(MAX_PROC_FILE_BYTES).read_to_end(&mut buf).ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

fn read_exe_path(proc_root: &Path, proc_dir: &Path) -> Option<PathBuf> {
    let exe_link = proc_dir.join("exe");
    if let Ok(target) = fs::read_link(&exe_link) {
        let raw = target.to_string_lossy();
        let cleaned = strip_deleted_suffix(&raw);
        if !cleaned.is_empty() {
            return Some(PathBuf::from(cleaned));
        }
    }
    if proc_root != Path::new("/proc")
        && let Some(raw) = read_bounded_utf8(&exe_link)
    {
        let trimmed = raw.trim_end_matches(['\r', '\n']);
        let cleaned = strip_deleted_suffix(trimmed);
        if !cleaned.is_empty() {
            return Some(PathBuf::from(cleaned));
        }
    }
    None
}

/// Options for launching a controlled session via [`LinuxSessionLauncher`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchOptions {
    pub spec: LaunchSpec,
    pub allow_cgroup: bool,
    pub runtime_dir: Option<PathBuf>,
}

struct ActiveLauncherGuard;

impl ActiveLauncherGuard {
    fn enter() -> Self {
        ACTIVE_LAUNCHER_RUNS.fetch_add(1, Ordering::SeqCst);
        // Synchronize with any finishing sibling launcher holding `FOREGROUND_CHILD_PIDS`
        // during `reap_reparented_orphans_if_idle()` before spawning a child process.
        drop(
            FOREGROUND_CHILD_PIDS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        Self
    }
}

impl Drop for ActiveLauncherGuard {
    fn drop(&mut self) {
        ACTIVE_LAUNCHER_RUNS.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ForegroundChildGuard {
    pid: i32,
}

impl ForegroundChildGuard {
    fn register(pid: i32) -> Self {
        if pid > 0 {
            let mut guard = FOREGROUND_CHILD_PIDS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.insert(pid);
        }
        Self { pid }
    }
}

impl Drop for ForegroundChildGuard {
    fn drop(&mut self) {
        if self.pid > 0 {
            let mut guard = FOREGROUND_CHILD_PIDS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.remove(&self.pid);
        }
    }
}

/// Probes whether user-level `systemd` scopes can be launched on the current host.
#[must_use]
pub fn systemd_user_usable() -> bool {
    let _launcher_guard = ActiveLauncherGuard::enter();
    let systemctl_ok = Command::new("systemctl")
        .args(["--user", "show-environment"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|st| st.success());
    if !systemctl_ok {
        return false;
    }
    Command::new("systemd-run")
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|st| st.success())
}

fn systemd_run_help_supports_expand_env(stdout: &[u8], stderr: &[u8]) -> bool {
    String::from_utf8_lossy(stdout).contains("--expand-environment")
        || String::from_utf8_lossy(stderr).contains("--expand-environment")
}

fn build_systemd_run_args(unit: &str, command: &[String], has_expand_env: bool) -> Vec<String> {
    let mut args = Vec::with_capacity(7 + command.len());
    args.extend([
        "--user".to_string(),
        "--scope".to_string(),
        format!("--unit={unit}"),
        "--collect".to_string(),
        "--quiet".to_string(),
    ]);
    if has_expand_env {
        args.push("--expand-environment=no".to_string());
    }
    args.push("--".to_string());
    args.extend(command.iter().cloned());
    args
}

extern "C" fn forward_signal_to_child(sig: libc::c_int) {
    // SAFETY: `__errno_location` returns a valid pointer to thread-local `errno`.
    // Saving and restoring `errno` prevents async signal delivery from clobbering
    // an interrupted thread's syscall error state.
    let saved_errno = unsafe { *libc::__errno_location() };
    // Non-blocking `try_lock` avoids deadlocking if a signal interrupts the thread holding the
    // mutex; iterating the pre-initialized `HashSet<i32>` performs zero heap allocation.
    if let Ok(pids) = FOREGROUND_CHILD_PIDS.try_lock() {
        for &child_pid in pids.iter() {
            if child_pid > 0 {
                // SAFETY: `getpgid`, `getpgrp`, and `kill` are async-signal-safe syscalls.
                // When `sig == SIGINT`, skip manual forwarding if `child_pid` shares this
                // process's foreground process group so terminal `SIGINT` is not delivered twice.
                unsafe {
                    if sig != libc::SIGINT || libc::getpgid(child_pid) != libc::getpgrp() {
                        let _ = libc::kill(child_pid, sig);
                    }
                }
            }
        }
    }
    unsafe {
        *libc::__errno_location() = saved_errno;
    }
}

fn install_signal_forwarder_once() {
    let _ = LazyLock::force(&FOREGROUND_CHILD_PIDS);
    SIGNAL_FORWARDER_INIT.call_once(|| {
        for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
            // SAFETY: Querying existing disposition and installing an async-signal-safe handler
            // only when currently `SIG_DFL` preserves custom handlers installed by embedders.
            unsafe {
                let mut old_act: libc::sigaction = std::mem::zeroed();
                if libc::sigaction(sig, std::ptr::null(), &mut old_act) == 0
                    && old_act.sa_sigaction == libc::SIG_DFL
                {
                    let mut act: libc::sigaction = std::mem::zeroed();
                    act.sa_sigaction = forward_signal_to_child as *const () as usize;
                    libc::sigemptyset(&mut act.sa_mask);
                    act.sa_flags = libc::SA_RESTART;
                    let _ = libc::sigaction(sig, &act, std::ptr::null_mut());
                }
            }
        }
    });
}

fn reap_reparented_orphans_if_idle() {
    let pids = FOREGROUND_CHILD_PIDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // Multi-threaded safety: only invoke wildcard `waitpid(-1, WNOHANG)` when no concurrent
    // sibling launcher invocation or tracked foreground child is running in this process.
    if !pids.is_empty() || ACTIVE_LAUNCHER_RUNS.load(Ordering::SeqCst) > 1 {
        return;
    }
    loop {
        let mut status: libc::c_int = 0;
        // SAFETY: Non-blocking `waitpid(-1, ..., WNOHANG)` reaps exited reparented zombies.
        let pid = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
        if pid <= 0 {
            break;
        }
    }
}

fn validate_launch_identifier(name: &str, value: &str) -> CoreResult<()> {
    if value.is_empty() {
        return Err(EpochError::InvalidArgument(format!(
            "{name} must not be empty"
        )));
    }
    if value.chars().any(char::is_control) {
        return Err(EpochError::InvalidArgument(format!(
            "{name} must not contain NUL or control characters"
        )));
    }
    Ok(())
}

/// Controlled session launcher implementing `epochfs run` (`cgroup` scope + `subreaper` + token).
///
/// # Process-Wide Subreaper Note
/// Invoking [`LinuxSessionLauncher::run_with_options`] sets `prctl(PR_SET_CHILD_SUBREAPER, 1)`,
/// which on Linux is a **process-wide** attribute (affecting all threads of the calling process
/// for its remaining lifetime so orphaned descendants reparent to this process rather than PID 1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LinuxSessionLauncher;

impl LinuxSessionLauncher {
    /// Creates a [`LinuxSessionLauncher`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Runs `opts.spec` inside a controlled attribution session and returns its exact exit code
    /// (`128 + signal` when terminated by a signal).
    ///
    /// Note that `PR_SET_CHILD_SUBREAPER` enabled by this launcher is a process-wide attribute on
    /// Linux rather than a per-thread or per-invocation setting.
    pub fn run_with_options(&self, opts: &LaunchOptions) -> CoreResult<i32> {
        let spec = &opts.spec;
        validate_launch_identifier("actor_id", spec.actor_id.as_str())?;
        validate_launch_identifier("session_id", spec.session_id.as_str())?;

        if spec.command.is_empty() || spec.command[0].is_empty() {
            return Err(EpochError::InvalidArgument(
                "launch command must not be empty".to_string(),
            ));
        }
        if spec.command.iter().any(|arg| arg.contains('\0')) {
            return Err(EpochError::InvalidArgument(
                "launch command arguments must not contain NUL bytes".to_string(),
            ));
        }

        let workdir_meta = fs::metadata(&spec.workdir).map_err(|e| {
            EpochError::InvalidArgument(format!(
                "workdir '{}' does not exist or is inaccessible: {e}",
                spec.workdir.display()
            ))
        })?;
        if !workdir_meta.is_dir() {
            return Err(EpochError::InvalidArgument(format!(
                "workdir '{}' is not a directory",
                spec.workdir.display()
            )));
        }

        let _launcher_guard = ActiveLauncherGuard::enter();

        // SAFETY: `PR_SET_CHILD_SUBREAPER` takes integer `1` to mark this process as a subreaper.
        let prctl_rc = unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
        if prctl_rc != 0 {
            return Err(EpochError::Platform(format!(
                "prctl(PR_SET_CHILD_SUBREAPER) failed: {}",
                io::Error::last_os_error()
            )));
        }

        let root_pid = std::process::id();
        let root_starttime = fs::read_to_string("/proc/self/stat")
            .ok()
            .and_then(|raw| parse_proc_stat(&raw))
            .map(|st| st.starttime)
            .unwrap_or(0);

        let runtime_dir = match &opts.runtime_dir {
            Some(dir) => dir.clone(),
            None => default_runtime_dir()?,
        };
        let registry =
            SessionRegistry::with_inspector(runtime_dir, Arc::new(LinuxProcInspector::default()));

        let use_cgroup = opts.allow_cgroup && systemd_user_usable();
        let token = SessionRegistry::generate_token();
        let unit = format!("epochfs-run-{token}.scope");

        let rec = ControlledSessionRecord {
            token: token.clone(),
            actor_id: spec.actor_id.clone(),
            session_id: spec.session_id.clone(),
            root_pid,
            root_starttime,
            cgroup_scope: use_cgroup.then(|| unit.clone()),
            created_ns: now_unix_ns(),
            ended_ns: None,
        };
        registry.register(&rec)?;

        install_signal_forwarder_once();

        let mut cmd = if use_cgroup {
            let mut c = Command::new("systemd-run");
            c.args(build_systemd_run_args(
                &unit,
                &spec.command,
                *SYSTEMD_RUN_HAS_EXPAND_ENV,
            ));
            c
        } else {
            let mut c = Command::new(&spec.command[0]);
            c.args(&spec.command[1..]);
            c
        };

        cmd.current_dir(&spec.workdir)
            .env("EPOCHFS_SESSION_TOKEN", &token)
            .env("EPOCHFS_ACTOR", spec.actor_id.as_str())
            .env("EPOCHFS_SESSION", spec.session_id.as_str());

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let _ = registry.mark_ended(&token, now_unix_ns());
                return Err(EpochError::Io(err));
            }
        };

        let child_pid = i32::try_from(child.id()).unwrap_or(0);
        let fg_guard = ForegroundChildGuard::register(child_pid);

        let wait_res = child.wait();

        drop(fg_guard);
        reap_reparented_orphans_if_idle();

        let ended_res = registry.mark_ended(&token, now_unix_ns());
        let status = wait_res?;
        ended_res?;

        let code = if let Some(code) = status.code() {
            code
        } else if let Some(sig) = status.signal() {
            128 + sig
        } else {
            1
        };
        Ok(code)
    }
}

impl LauncherRuntime for LinuxSessionLauncher {
    fn spawn_session(&self, spec: &LaunchSpec) -> CoreResult<i32> {
        self.run_with_options(&LaunchOptions {
            spec: spec.clone(),
            allow_cgroup: true,
            runtime_dir: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_stat_handles_spaces_and_parens_in_comm() {
        let line = "4242 (opt (test) 1) R 1234 4242 1234 0 -1 4194304 10 0 0 0 1 0 0 0 20 0 1 0 100 1000 50";
        let info = parse_proc_stat(line).expect("should parse tricky comm");
        assert_eq!(info.comm, "opt (test) 1");
        assert_eq!(info.ppid, 1234);
        assert_eq!(info.starttime, 100);
    }

    #[test]
    fn parse_proc_stat_short_synthetic_line_defaults_starttime_to_zero() {
        let short = "42 (bash) S 1 42 42";
        let info = parse_proc_stat(short).expect("short synthetic stat should parse");
        assert_eq!(info.comm, "bash");
        assert_eq!(info.ppid, 1);
        assert_eq!(info.starttime, 0);
    }

    #[test]
    fn parse_proc_stat_rejects_malformed_lines() {
        assert!(parse_proc_stat("").is_none());
        assert!(parse_proc_stat("42 no_parens R 1").is_none());
        assert!(parse_proc_stat("42 )backwards( R 1").is_none());
        assert!(parse_proc_stat("42 (app) R not_a_pid").is_none());
    }

    #[test]
    fn probe_caller_handles_zero_and_current_process() {
        let (actor, session, tool, trust, evidence) = probe_caller(0, 1000);
        assert_eq!(actor.as_str(), "user:local");
        assert_eq!(session.as_str(), "local");
        assert_eq!(tool.pid, 0);
        assert_eq!(tool.ppid, 0);
        assert_eq!(tool.tool_name, "unknown");
        assert_eq!(tool.exe_basename, "unknown");
        assert_eq!(trust, TrustLevel::L1);
        assert_eq!(evidence, EvidenceSource::UntrackedUid);

        let pid = std::process::id();
        let (_, _, cur_tool, cur_trust, cur_evidence) = probe_caller(pid, 1000);
        assert_eq!(cur_tool.pid, pid);
        assert_ne!(cur_tool.ppid, 0);
        assert_ne!(cur_tool.exe_basename, "unknown");
        assert_eq!(cur_tool.tool_name, cur_tool.exe_basename);
        assert_eq!(cur_trust, TrustLevel::L1);
        assert_eq!(cur_evidence, EvidenceSource::UntrackedUid);
    }

    #[test]
    fn probe_caller_handles_missing_pid_gracefully() {
        let (_, _, tool, trust, evidence) = probe_caller(u32::MAX, 1000);
        assert_eq!(tool.pid, u32::MAX);
        assert_eq!(tool.ppid, 0);
        assert_eq!(tool.tool_name, "unknown");
        assert_eq!(tool.exe_basename, "unknown");
        assert_eq!(trust, TrustLevel::L1);
        assert_eq!(evidence, EvidenceSource::UntrackedUid);
    }

    #[test]
    fn linux_proc_inspector_reads_fake_proc_and_python3_minor_version_normalizes() {
        let dir = tempfile::TempDir::new().unwrap();
        let fake_proc = dir.path().join("proc");
        let rt_dir = dir.path().join("rt");
        let pid_dir = fake_proc.join("9001");
        fs::create_dir_all(&pid_dir).unwrap();
        fs::write(
            pid_dir.join("stat"),
            "9001 (python3.10) S 1 9001 9001 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 555 0 0",
        )
        .unwrap();
        fs::write(pid_dir.join("exe"), "/usr/bin/python3.10 (deleted)\n").unwrap();
        fs::write(pid_dir.join("cmdline"), b"python3.10\0script.py\0").unwrap();
        fs::write(pid_dir.join("cgroup"), "0::/user.slice/demo.scope\n").unwrap();

        let probe = LinuxAttributionProbe::with_roots(fake_proc.clone(), rt_dir);
        assert_eq!(probe.inspector().proc_root(), fake_proc.as_path());
        assert_eq!(
            probe.inspector().read_cgroup_v2_scope(9001).as_deref(),
            Some("demo.scope")
        );

        let ident = probe.resolve("primary", 9001, 1000).unwrap();
        assert_eq!(ident.tool.tool_name, "python3");
        assert_eq!(ident.tool.exe_basename, "python3.10");
    }

    #[test]
    fn foreground_child_pids_tracks_multiple_concurrent_children_and_skips_reap_until_idle() {
        let g_run1 = ActiveLauncherGuard::enter();
        let g_run2 = ActiveLauncherGuard::enter();
        let g_child1 = ForegroundChildGuard::register(10_001);
        let g_child2 = ForegroundChildGuard::register(10_002);

        {
            let set = FOREGROUND_CHILD_PIDS.lock().unwrap();
            assert!(set.contains(&10_001));
            assert!(set.contains(&10_002));
        }

        drop(g_child1);
        {
            let set = FOREGROUND_CHILD_PIDS.lock().unwrap();
            assert!(!set.contains(&10_001));
            assert!(set.contains(&10_002));
        }
        // Sibling launcher run2 is still active; reap is a safe no-op.
        reap_reparented_orphans_if_idle();

        drop(g_child2);
        drop(g_run2);
        reap_reparented_orphans_if_idle();

        // Verify `forward_signal_to_child` preserves thread-local `errno` even when `getpgid`/`kill`
        // fail with `ESRCH` on a non-existent PID (`i32::MAX` exceeds Linux `PID_MAX_LIMIT`).
        {
            let _bogus_child = ForegroundChildGuard::register(i32::MAX);
            unsafe {
                *libc::__errno_location() = libc::EACCES;
            }
            forward_signal_to_child(libc::SIGTERM);
            assert_eq!(unsafe { *libc::__errno_location() }, libc::EACCES);

            unsafe {
                *libc::__errno_location() = libc::EAGAIN;
            }
            forward_signal_to_child(libc::SIGINT);
            assert_eq!(unsafe { *libc::__errno_location() }, libc::EAGAIN);
        }

        drop(g_run1);
        assert!(FOREGROUND_CHILD_PIDS.lock().unwrap().is_empty());
    }

    #[test]
    fn build_systemd_run_args_toggles_expand_environment_and_preserves_dollar_literals() {
        let cmd = vec![
            "sh".to_string(),
            "-c".to_string(),
            "kill -TERM $$".to_string(),
            "sh".to_string(),
            "$HOME".to_string(),
            "$$".to_string(),
        ];

        let modern = build_systemd_run_args("epochfs-run-abc.scope", &cmd, true);
        assert_eq!(
            modern,
            vec![
                "--user",
                "--scope",
                "--unit=epochfs-run-abc.scope",
                "--collect",
                "--quiet",
                "--expand-environment=no",
                "--",
                "sh",
                "-c",
                "kill -TERM $$",
                "sh",
                "$HOME",
                "$$",
            ]
        );

        let legacy = build_systemd_run_args("epochfs-run-abc.scope", &cmd, false);
        assert_eq!(
            legacy,
            vec![
                "--user",
                "--scope",
                "--unit=epochfs-run-abc.scope",
                "--collect",
                "--quiet",
                "--",
                "sh",
                "-c",
                "kill -TERM $$",
                "sh",
                "$HOME",
                "$$",
            ]
        );

        assert!(systemd_run_help_supports_expand_env(
            b"  --expand-environment=BOOL  Control expansion of $ variables\n",
            b""
        ));
        assert!(systemd_run_help_supports_expand_env(
            b"",
            b"  --expand-environment=BOOL\n"
        ));
        assert!(!systemd_run_help_supports_expand_env(
            b"systemd-run [OPTIONS...] COMMAND [ARGS...]\n  --scope\n  --collect\n",
            b""
        ));
    }
}
