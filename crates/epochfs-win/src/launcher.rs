//! Windows Job Object controlled session launcher (`WinJobLauncher`).
//!
//! Creates a Windows Job Object configured with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`,
//! spawns the child process with `CREATE_SUSPENDED`, calls `AssignProcessToJobObject`
//! before resuming any thread, locates the child's thread(s) via `CreateToolhelp32Snapshot`
//! (`TH32CS_SNAPTHREAD`) + `ResumeThread`, and binds `EPOCHFS_ACTOR` / `EPOCHFS_SESSION`
//! environment variables so no child or descendant escapes attribution.

use std::sync::Arc;

use epochfs_core::model::{EpochError, Result};
use epochfs_core::platform::{LaunchSpec, LauncherRuntime};

use crate::attribution::WinJobRegistry;
#[cfg(windows)]
use crate::attribution::{JobHandleGuard, WinJobRegistration};

/// Controlled Windows session launcher backed by Job Objects.
#[derive(Debug, Clone)]
pub struct WinJobLauncher {
    jobs: Arc<WinJobRegistry>,
    inherit_stdio: bool,
}

impl Default for WinJobLauncher {
    fn default() -> Self {
        Self::new(Arc::new(WinJobRegistry::new()))
    }
}

impl WinJobLauncher {
    /// Creates a [`WinJobLauncher`] publishing active Job Object handles into `jobs` (background `Stdio::null()` by default).
    #[must_use]
    pub fn new(jobs: Arc<WinJobRegistry>) -> Self {
        Self {
            jobs,
            inherit_stdio: false,
        }
    }

    /// Configures whether spawned children inherit the parent's `stdin`/`stdout`/`stderr` (`Stdio::inherit()`).
    #[must_use]
    pub const fn with_inherit_stdio(mut self, inherit_stdio: bool) -> Self {
        self.inherit_stdio = inherit_stdio;
        self
    }

    /// Returns `true` when spawned sessions inherit interactive `stdin`/`stdout`/`stderr`.
    #[must_use]
    pub const fn inherits_stdio(&self) -> bool {
        self.inherit_stdio
    }

    /// Returns the shared [`WinJobRegistry`].
    #[must_use]
    pub fn job_registry(&self) -> &Arc<WinJobRegistry> {
        &self.jobs
    }

    /// Spawns `spec` inside a fresh suspended Job Object, registers it in [`WinJobRegistry`],
    /// and resumes its main thread, returning a [`LaunchedJobChild`] handle so callers can
    /// inspect live attribution or wait for exit.
    #[cfg(windows)]
    pub fn spawn_monitored(&self, spec: &LaunchSpec) -> Result<LaunchedJobChild> {
        win_impl::spawn_monitored_impl(spec, &self.jobs, self.inherit_stdio)
    }

    /// Spawns `spec` inside a Job Object with interactive `Stdio::inherit()` handles.
    #[cfg(windows)]
    pub fn spawn_interactive(&self, spec: &LaunchSpec) -> Result<LaunchedJobChild> {
        win_impl::spawn_monitored_impl(spec, &self.jobs, true)
    }
}

impl LauncherRuntime for WinJobLauncher {
    fn spawn_session(&self, spec: &LaunchSpec) -> Result<i32> {
        if spec.command.is_empty() {
            return Err(EpochError::InvalidArgument(
                "launch command must not be empty".to_string(),
            ));
        }
        #[cfg(windows)]
        {
            let child = self.spawn_monitored(spec)?;
            child.wait()
        }
        #[cfg(not(windows))]
        {
            Err(EpochError::Platform(
                "WinJobLauncher requires Windows (Job Objects are unavailable on this OS)"
                    .to_string(),
            ))
        }
    }
}

/// Live child process bound to an owned Windows Job Object.
#[cfg(windows)]
pub struct LaunchedJobChild {
    pid: u32,
    job_handle_raw: usize,
    child: std::process::Child,
    _job_guard: Arc<win_impl::OwnedJobHandle>,
    jobs: Arc<WinJobRegistry>,
}

#[cfg(windows)]
impl LaunchedJobChild {
    /// Returns the OS process ID of the launched root child.
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Returns the raw Job Object handle value registered in [`WinJobRegistry`].
    #[must_use]
    pub fn job_handle(&self) -> usize {
        self.job_handle_raw
    }

    /// Waits for the child process to exit, unregisters its Job Object, and returns the exit code.
    pub fn wait(mut self) -> Result<i32> {
        let status = self.child.wait()?;
        self.jobs.unregister(self.job_handle_raw);
        Ok(status.code().unwrap_or(1))
    }
}

#[cfg(windows)]
impl Drop for LaunchedJobChild {
    fn drop(&mut self) {
        self.jobs.unregister(self.job_handle_raw);
    }
}

#[cfg(windows)]
mod win_impl {
    use std::mem::size_of;
    use std::os::windows::io::AsRawHandle;
    use std::os::windows::process::CommandExt;
    use std::process::{Command, Stdio};
    use std::ptr::null;
    use std::sync::Arc;

    use epochfs_core::model::{EpochError, Result};
    use epochfs_core::platform::LaunchSpec;
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
    };
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };
    use windows_sys::Win32::System::Threading::{
        CREATE_SUSPENDED, OpenThread, ResumeThread, THREAD_SUSPEND_RESUME,
    };

    use super::{JobHandleGuard, LaunchedJobChild, WinJobRegistration, WinJobRegistry};

    #[derive(Debug)]
    pub(super) struct OwnedJobHandle(pub HANDLE);

    // SAFETY: Windows Kernel Job Object handles can be closed from any thread.
    unsafe impl Send for OwnedJobHandle {}
    unsafe impl Sync for OwnedJobHandle {}

    impl JobHandleGuard for OwnedJobHandle {
        fn raw_handle(&self) -> usize {
            self.0 as usize
        }
    }

    impl Drop for OwnedJobHandle {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: `self.0` is an owned valid Job Object handle.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    fn resume_process_threads(pid: u32) -> Result<usize> {
        // SAFETY: `THREADENTRY32.dwSize` is initialized and snapshot/thread handles are closed.
        unsafe {
            let snap = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
            if snap == INVALID_HANDLE_VALUE || snap.is_null() {
                return Err(EpochError::Io(std::io::Error::last_os_error()));
            }
            let mut te: THREADENTRY32 = std::mem::zeroed();
            te.dwSize = size_of::<THREADENTRY32>() as u32;
            let mut resumed = 0usize;
            if Thread32First(snap, &mut te) != 0 {
                loop {
                    if te.th32OwnerProcessID == pid {
                        let h_thread = OpenThread(THREAD_SUSPEND_RESUME, 0, te.th32ThreadID);
                        if !h_thread.is_null() {
                            if ResumeThread(h_thread) != u32::MAX {
                                resumed += 1;
                            }
                            CloseHandle(h_thread);
                        }
                    }
                    if Thread32Next(snap, &mut te) == 0 {
                        break;
                    }
                }
            }
            CloseHandle(snap);
            if resumed == 0 {
                return Err(EpochError::Platform(format!(
                    "failed to find suspended main thread for pid {pid}"
                )));
            }
            Ok(resumed)
        }
    }

    pub(super) fn spawn_monitored_impl(
        spec: &LaunchSpec,
        jobs: &Arc<WinJobRegistry>,
        inherit_stdio: bool,
    ) -> Result<LaunchedJobChild> {
        if spec.command.is_empty() {
            return Err(EpochError::InvalidArgument(
                "launch command must not be empty".to_string(),
            ));
        }

        // SAFETY: `CreateJobObjectW` and `SetInformationJobObject` use initialized Win32 structs.
        let job = Arc::new(unsafe {
            let h_job = CreateJobObjectW(null(), null());
            if h_job.is_null() {
                return Err(EpochError::Io(std::io::Error::last_os_error()));
            }
            let guard = OwnedJobHandle(h_job);
            let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let ok = SetInformationJobObject(
                guard.0,
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            );
            if ok == 0 {
                return Err(EpochError::Io(std::io::Error::last_os_error()));
            }
            guard
        });

        let mut cmd = Command::new(&spec.command[0]);
        if spec.command.len() > 1 {
            cmd.args(&spec.command[1..]);
        }
        let make_stdio = || {
            if inherit_stdio {
                Stdio::inherit()
            } else {
                Stdio::null()
            }
        };
        cmd.current_dir(&spec.workdir)
            .env("EPOCHFS_ACTOR", spec.actor_id.as_str())
            .env("EPOCHFS_SESSION", spec.session_id.as_str())
            .stdin(make_stdio())
            .stdout(make_stdio())
            .stderr(make_stdio())
            .creation_flags(CREATE_SUSPENDED);

        let mut child = cmd.spawn()?;
        let pid = child.id();
        let h_proc = child.as_raw_handle() as HANDLE;

        // SAFETY: `job.0` and `h_proc` are live kernel handles while `child` is suspended.
        let assigned = unsafe { AssignProcessToJobObject(job.0, h_proc) };
        if assigned == 0 {
            let err = std::io::Error::last_os_error();
            let _ = child.kill();
            let _ = child.wait();
            return Err(EpochError::Io(err));
        }

        let job_handle_raw = job.0 as usize;
        jobs.register(WinJobRegistration {
            job_handle: job_handle_raw,
            root_pid: pid,
            actor_id: spec.actor_id.clone(),
            session_id: spec.session_id.clone(),
            guard: Some(Arc::clone(&job) as Arc<dyn JobHandleGuard>),
        });

        if let Err(err) = resume_process_threads(pid) {
            jobs.unregister(job_handle_raw);
            let _ = child.kill();
            let _ = child.wait();
            return Err(err);
        }

        Ok(LaunchedJobChild {
            pid,
            job_handle_raw,
            child,
            _job_guard: job,
            jobs: Arc::clone(jobs),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use epochfs_core::model::{ActorId, SessionId};
    use std::path::PathBuf;

    #[test]
    fn empty_command_is_rejected() {
        let launcher = WinJobLauncher::default();
        assert!(!launcher.inherits_stdio());
        let interactive = launcher.clone().with_inherit_stdio(true);
        assert!(interactive.inherits_stdio());
        let err = launcher
            .spawn_session(&LaunchSpec {
                actor_id: ActorId::new("agent:test"),
                session_id: SessionId::new("s-test"),
                workdir: PathBuf::from("."),
                command: vec![],
            })
            .unwrap_err();
        assert!(matches!(err, EpochError::InvalidArgument(_)));
    }
}
