//! Windows caller attribution probe (`WinAttributionProbe`) and OS process inspection
//! (`ProcessInspector`, `Win32ProcessInspector`, `FakeProcessInspector`).
//!
//! - Per-view isolated views (`ViewKind::IsolatedSession`) resolve to the view's default
//!   `(actor_id, session_id)` at `TrustLevel::L3` (`EvidenceSource::MountView`).
//! - Shared views (`ViewKind::PrimaryShared`) inspect the caller PID via `ProcessInspector`:
//!   1. Job Object membership in a `WinJobLauncher`-managed Job (`TrustLevel::L3`, `CgroupScope`),
//!   2. Parent PID lineage walk matching a controlled session root PID (`TrustLevel::L2`, `ProcLineage`),
//!   3. Fallback to view/local default (`TrustLevel::L1`, `UntrackedUid`).
//! - Process image names (e.g. `git.exe`, `C:\...\cmd.exe`) are normalized to canonical tool names
//!   (`git`, `cmd`, etc.).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

use epochfs_core::attribution::{
    AGENT_SIGNATURES, AgentSignature, classify_agent_process, normalize_tool_name, unknown_tool,
};
use epochfs_core::model::{ActorId, EvidenceSource, Result, SessionId, ToolContext, TrustLevel};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::runtime::{ViewKind, ViewRegistration};

/// Basic Windows process metadata returned by [`ProcessInspector::inspect_process`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinProcessInfo {
    pub pid: u32,
    pub ppid: u32,
    pub image_path: Option<PathBuf>,
    pub exe_name: Option<String>,
}

/// Platform-abstracted Windows process and Job Object inspector.
pub trait ProcessInspector: Send + Sync {
    /// Inspects `pid`, returning `None` if `pid == 0` or the process has exited.
    fn inspect_process(&self, pid: u32) -> Option<WinProcessInfo>;

    /// Returns `true` if `pid` is currently assigned to the Windows Job Object identified by `job_handle`.
    fn is_process_in_job(&self, pid: u32, job_handle: usize) -> bool;
}

/// RAII handle guard keeping an OS Job Object `HANDLE` open while snapshots probe it.
pub trait JobHandleGuard: Send + Sync + fmt::Debug {
    /// Returns the raw Job Object handle value.
    fn raw_handle(&self) -> usize;
}

/// Registered active Job Object session managed by [`crate::launcher::WinJobLauncher`].
#[derive(Debug, Clone)]
pub struct WinJobRegistration {
    pub job_handle: usize,
    pub root_pid: u32,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub guard: Option<Arc<dyn JobHandleGuard>>,
}

impl PartialEq for WinJobRegistration {
    fn eq(&self, other: &Self) -> bool {
        self.job_handle == other.job_handle
            && self.root_pid == other.root_pid
            && self.actor_id == other.actor_id
            && self.session_id == other.session_id
    }
}

impl Eq for WinJobRegistration {}

impl WinJobRegistration {
    /// Creates a synthetic registration without an OS handle guard (for tests).
    #[must_use]
    pub fn synthetic(
        job_handle: usize,
        root_pid: u32,
        actor_id: ActorId,
        session_id: SessionId,
    ) -> Self {
        Self {
            job_handle,
            root_pid,
            actor_id,
            session_id,
            guard: None,
        }
    }
}

/// Thread-safe registry of active Job Objects created by [`crate::launcher::WinJobLauncher`].
#[derive(Debug, Default)]
pub struct WinJobRegistry {
    jobs: Mutex<Vec<WinJobRegistration>>,
}

impl WinJobRegistry {
    /// Creates an empty [`WinJobRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a Job Object handle and its bound `(actor_id, session_id)` identity.
    pub fn register(&self, reg: WinJobRegistration) {
        let mut guard = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|j| j.job_handle != reg.job_handle);
        guard.push(reg);
    }

    /// Unregisters a Job Object when its session completes and the handle is closed.
    pub fn unregister(&self, job_handle: usize) {
        let mut guard = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|j| j.job_handle != job_handle);
    }

    /// Returns a snapshot of all currently registered Job Object sessions.
    #[must_use]
    pub fn snapshot(&self) -> Vec<WinJobRegistration> {
        let guard = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        guard.clone()
    }
}

/// Normalizes a Windows executable basename into a canonical EpochFS tool name:
/// - Strips Windows executable extensions (`.exe`, `.cmd`, `.bat`, `.com`) case-insensitively
/// - Delegates Python/pytest/Antigravity normalization to [`epochfs_core::attribution::normalize_tool_name`]
/// - Examples: `"git.exe"` -> `"git"`, `"CMD.EXE"` -> `"cmd"`, `"cargo.exe"` -> `"cargo"`.
#[must_use]
pub fn normalize_win_tool_name(exe_basename: &str, exe_full_path: Option<&Path>) -> String {
    let stripped = strip_win_ext(exe_basename);
    let lower = stripped.to_ascii_lowercase();
    if lower == "python" || lower == "python3" || lower == "py" {
        return "python3".to_string();
    }
    let normalized = normalize_tool_name(stripped, exe_full_path, &[]);
    if normalized == stripped && stripped.chars().any(|c| c.is_ascii_uppercase()) {
        lower
    } else {
        normalized
    }
}

fn strip_win_ext(name: &str) -> &str {
    let lower = name.to_ascii_lowercase();
    for ext in [".exe", ".cmd", ".bat", ".com"] {
        if lower.ends_with(ext) && name.len() > ext.len() {
            return &name[..name.len() - ext.len()];
        }
    }
    name
}

fn leaf_name(path: &Path) -> Option<String> {
    let raw = path.to_string_lossy();
    let leaf = raw.rsplit(['\\', '/']).next()?;
    if leaf.is_empty() {
        None
    } else {
        Some(leaf.to_string())
    }
}

/// Live Win32 process inspector backed by `CreateToolhelp32Snapshot`,
/// `QueryFullProcessImageNameW`, and `IsProcessInJob`.
#[cfg(windows)]
#[derive(Debug, Default, Clone, Copy)]
pub struct Win32ProcessInspector;

#[cfg(windows)]
impl Win32ProcessInspector {
    fn query_image_path(pid: u32) -> Option<PathBuf> {
        use windows_sys::Win32::Foundation::{
            CloseHandle, ERROR_INSUFFICIENT_BUFFER, GetLastError,
        };
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_NAME_WIN32, PROCESS_QUERY_LIMITED_INFORMATION,
            QueryFullProcessImageNameW,
        };

        // SAFETY: Win32 handle obtained from `OpenProcess` is closed before returning.
        unsafe {
            let h_proc = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
            if h_proc.is_null() {
                return None;
            }
            let mut cap = 1024usize;
            let result = loop {
                let mut buf = vec![0u16; cap];
                let mut len = buf.len() as u32;
                let ok = QueryFullProcessImageNameW(
                    h_proc,
                    PROCESS_NAME_WIN32,
                    buf.as_mut_ptr(),
                    &mut len,
                );
                if ok != 0 && len > 0 {
                    break String::from_utf16(&buf[..len as usize])
                        .ok()
                        .map(PathBuf::from);
                }
                if GetLastError() == ERROR_INSUFFICIENT_BUFFER && cap < 32_768 {
                    cap *= 2;
                    continue;
                }
                break None;
            };
            CloseHandle(h_proc);
            result
        }
    }

    fn walk_toolhelp_processes<F>(mut visit: F)
    where
        F: FnMut(u32, u32, String) -> bool,
    {
        use std::mem::size_of;
        use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
        use windows_sys::Win32::System::Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
            TH32CS_SNAPPROCESS,
        };

        // SAFETY: `PROCESSENTRY32W.dwSize` is initialized before `Process32FirstW`/`Process32NextW`
        // and the snapshot handle is closed before returning.
        unsafe {
            let snap = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
            if snap == INVALID_HANDLE_VALUE || snap.is_null() {
                return;
            }
            let mut entry: PROCESSENTRY32W = std::mem::zeroed();
            entry.dwSize = size_of::<PROCESSENTRY32W>() as u32;
            if Process32FirstW(snap, &mut entry) != 0 {
                loop {
                    let end = entry
                        .szExeFile
                        .iter()
                        .position(|&c| c == 0)
                        .unwrap_or(entry.szExeFile.len());
                    let exe = String::from_utf16_lossy(&entry.szExeFile[..end]);
                    if !visit(entry.th32ProcessID, entry.th32ParentProcessID, exe) {
                        break;
                    }
                    if Process32NextW(snap, &mut entry) == 0 {
                        break;
                    }
                }
            }
            CloseHandle(snap);
        }
    }

    fn toolhelp_entry(pid: u32) -> Option<(u32, String)> {
        let mut found = None;
        Self::walk_toolhelp_processes(|cur_pid, ppid, exe| {
            if cur_pid == pid {
                found = Some((ppid, exe));
                false
            } else {
                true
            }
        });
        found
    }

    /// Enumerates a point-in-time snapshot of live processes via Toolhelp32 (`TH32CS_SNAPPROCESS`).
    #[must_use]
    pub fn snapshot_processes(&self) -> Vec<WinProcessInfo> {
        let mut out = Vec::new();
        Self::walk_toolhelp_processes(|pid, ppid, exe| {
            out.push(WinProcessInfo {
                pid,
                ppid,
                image_path: None,
                exe_name: (!exe.is_empty()).then_some(exe),
            });
            true
        });
        out
    }
}

#[cfg(windows)]
impl ProcessInspector for Win32ProcessInspector {
    fn inspect_process(&self, pid: u32) -> Option<WinProcessInfo> {
        if pid == 0 {
            return None;
        }
        let image_path = Self::query_image_path(pid);
        let toolhelp = Self::toolhelp_entry(pid);
        if image_path.is_none() && toolhelp.is_none() {
            return None;
        }
        let (ppid, exe_name) = match toolhelp {
            Some((p, exe)) => (p, (!exe.is_empty()).then_some(exe)),
            None => (0, None),
        };
        Some(WinProcessInfo {
            pid,
            ppid,
            image_path,
            exe_name,
        })
    }

    fn is_process_in_job(&self, pid: u32, job_handle: usize) -> bool {
        use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
        use windows_sys::Win32::System::JobObjects::IsProcessInJob;
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };

        if pid == 0 || job_handle == 0 {
            return false;
        }
        // SAFETY: `job_handle` is owned by `WinJobRegistry` while registered; `h_proc` is closed locally.
        unsafe {
            let h_proc = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
            if h_proc.is_null() {
                return false;
            }
            let mut in_job = 0;
            let ok = IsProcessInJob(h_proc, job_handle as HANDLE, &mut in_job);
            CloseHandle(h_proc);
            ok != 0 && in_job != 0
        }
    }
}

/// Synthetic process record used by [`FakeProcessInspector`] in cross-platform unit tests.
#[derive(Debug, Clone, Default)]
pub struct FakeProcessEntry {
    pub ppid: u32,
    pub image_path: Option<PathBuf>,
    pub exe_name: Option<String>,
    pub job_handles: HashSet<usize>,
}

/// In-memory [`ProcessInspector`] for unit testing on Linux and Windows.
#[derive(Debug, Default)]
pub struct FakeProcessInspector {
    procs: RwLock<HashMap<u32, FakeProcessEntry>>,
}

impl FakeProcessInspector {
    /// Creates an empty [`FakeProcessInspector`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or updates synthetic metadata for `pid`.
    pub fn insert(&self, pid: u32, entry: FakeProcessEntry) {
        let mut guard = self.procs.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(pid, entry);
    }

    /// Removes synthetic metadata for `pid` (simulating process exit).
    pub fn remove(&self, pid: u32) {
        let mut guard = self.procs.write().unwrap_or_else(|e| e.into_inner());
        guard.remove(&pid);
    }
}

impl ProcessInspector for FakeProcessInspector {
    fn inspect_process(&self, pid: u32) -> Option<WinProcessInfo> {
        if pid == 0 {
            return None;
        }
        let guard = self.procs.read().unwrap_or_else(|e| e.into_inner());
        let entry = guard.get(&pid)?;
        Some(WinProcessInfo {
            pid,
            ppid: entry.ppid,
            image_path: entry.image_path.clone(),
            exe_name: entry.exe_name.clone(),
        })
    }

    fn is_process_in_job(&self, pid: u32, job_handle: usize) -> bool {
        let guard = self.procs.read().unwrap_or_else(|e| e.into_inner());
        guard
            .get(&pid)
            .is_some_and(|e| e.job_handles.contains(&job_handle))
    }
}

/// Windows implementation of [`AttributionProbe`] combining per-view isolation (`MountView` L3),
/// Job Object membership (`L3`), and Win32 parent-PID lineage (`L2`).
#[derive(Debug)]
pub struct WinAttributionProbe<I: ProcessInspector> {
    inspector: Arc<I>,
    jobs: Arc<WinJobRegistry>,
    views: RwLock<HashMap<String, ViewRegistration>>,
}

impl<I: ProcessInspector> WinAttributionProbe<I> {
    /// Creates a new [`WinAttributionProbe`] backed by `inspector` and `jobs`.
    #[must_use]
    pub fn new(inspector: Arc<I>, jobs: Arc<WinJobRegistry>) -> Self {
        Self {
            inspector,
            jobs,
            views: RwLock::new(HashMap::new()),
        }
    }

    /// Registers or updates a workspace view registration.
    pub fn register_view(&self, reg: ViewRegistration) {
        let mut guard = self.views.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(reg.view_id.clone(), reg);
    }

    /// Removes a workspace view registration.
    pub fn unregister_view(&self, view_id: &str) {
        let mut guard = self.views.write().unwrap_or_else(|e| e.into_inner());
        guard.remove(view_id);
    }

    /// Returns a cloned [`ViewRegistration`] if registered.
    #[must_use]
    pub fn get_view(&self, view_id: &str) -> Option<ViewRegistration> {
        let guard = self.views.read().unwrap_or_else(|e| e.into_inner());
        guard.get(view_id).cloned()
    }

    /// Returns a reference to the underlying [`WinJobRegistry`].
    #[must_use]
    pub fn job_registry(&self) -> &Arc<WinJobRegistry> {
        &self.jobs
    }

    fn resolve_tool(&self, pid: u32) -> (ToolContext, Option<WinProcessInfo>) {
        if pid == 0 {
            return (unknown_tool(0), None);
        }
        let Some(info) = self.inspector.inspect_process(pid) else {
            return (unknown_tool(pid), None);
        };
        let exe_basename = info
            .image_path
            .as_deref()
            .and_then(leaf_name)
            .or_else(|| info.exe_name.clone().filter(|s| !s.is_empty()))
            .unwrap_or_else(|| "unknown".to_string());
        let tool_name = normalize_win_tool_name(&exe_basename, info.image_path.as_deref());
        let tool = ToolContext {
            tool_name,
            pid,
            ppid: info.ppid,
            exe_basename,
        };
        (tool, Some(info))
    }

    fn classify_win_info(info: &WinProcessInfo) -> Option<&'static AgentSignature> {
        let _ = AGENT_SIGNATURES;
        let exe_basename = info
            .image_path
            .as_deref()
            .and_then(leaf_name)
            .or_else(|| info.exe_name.clone().filter(|s| !s.is_empty()))?;
        classify_agent_process(
            info.image_path.as_deref(),
            &exe_basename,
            info.exe_name.as_deref(),
            &[],
        )
    }

    fn resolve_lineage_session(
        &self,
        pid: u32,
        first_info: &WinProcessInfo,
        jobs: &[WinJobRegistration],
    ) -> Option<(ActorId, SessionId)> {
        const MAX_DEPTH: usize = 64;
        let mut visited = HashSet::with_capacity(MAX_DEPTH);
        let mut cur = pid;
        let mut matched_agent = Self::classify_win_info(first_info);

        for depth in 0..MAX_DEPTH {
            if cur == 0 || !visited.insert(cur) {
                break;
            }
            if let Some(job) = jobs.iter().find(|j| j.root_pid == cur) {
                return Some((job.actor_id.clone(), job.session_id.clone()));
            }
            let cur_ppid = if depth == 0 {
                first_info.ppid
            } else {
                let Some(info) = self.inspector.inspect_process(cur) else {
                    break;
                };
                if let Some(job) = jobs.iter().find(|j| j.root_pid == info.pid) {
                    return Some((job.actor_id.clone(), job.session_id.clone()));
                }
                if matched_agent.is_none() {
                    matched_agent = Self::classify_win_info(&info);
                }
                info.ppid
            };
            cur = cur_ppid;
        }
        matched_agent.map(|sig| (ActorId::new(sig.actor), SessionId::new(sig.shared_session)))
    }
}

impl<I: ProcessInspector> AttributionProbe for WinAttributionProbe<I> {
    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> Result<AttributedIdentity> {
        let view = self.get_view(view_id);
        let (tool, info_opt) = self.resolve_tool(pid);

        if let Some(ref reg) = view
            && reg.kind == ViewKind::IsolatedSession
        {
            return Ok(AttributedIdentity {
                actor_id: reg.default_actor.clone(),
                session_id: reg.default_session.clone(),
                tool,
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            });
        }

        let (default_actor, default_session) = match view {
            Some(reg) => (reg.default_actor, reg.default_session),
            None => (ActorId::new("user:local"), SessionId::new("local")),
        };

        if pid == 0 {
            return Ok(AttributedIdentity {
                actor_id: default_actor,
                session_id: default_session,
                tool,
                trust_level: TrustLevel::L1,
                evidence: EvidenceSource::UntrackedUid,
            });
        }

        let jobs = self.jobs.snapshot();
        for job in &jobs {
            if self.inspector.is_process_in_job(pid, job.job_handle) {
                return Ok(AttributedIdentity {
                    actor_id: job.actor_id.clone(),
                    session_id: job.session_id.clone(),
                    tool,
                    trust_level: TrustLevel::L3,
                    evidence: EvidenceSource::CgroupScope,
                });
            }
        }

        if let Some(ref info) = info_opt
            && let Some((actor_id, session_id)) = self.resolve_lineage_session(pid, info, &jobs)
        {
            return Ok(AttributedIdentity {
                actor_id,
                session_id,
                tool,
                trust_level: TrustLevel::L2,
                evidence: EvidenceSource::ProcLineage,
            });
        }

        Ok(AttributedIdentity {
            actor_id: default_actor,
            session_id: default_session,
            tool,
            trust_level: TrustLevel::L1,
            evidence: EvidenceSource::UntrackedUid,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_windows_image_names_to_tool_names() {
        assert_eq!(
            normalize_win_tool_name(
                "git.exe",
                Some(Path::new(r"C:\Program Files\Git\cmd\git.exe"))
            ),
            "git"
        );
        assert_eq!(normalize_win_tool_name("CMD.EXE", None), "cmd");
        assert_eq!(normalize_win_tool_name("cargo.exe", None), "cargo");
        assert_eq!(normalize_win_tool_name("python.exe", None), "python3");
    }

    #[test]
    fn isolated_views_job_object_lineage_and_fallback_attribution() {
        let inspector = Arc::new(FakeProcessInspector::new());
        let jobs = Arc::new(WinJobRegistry::new());
        let probe = WinAttributionProbe::new(Arc::clone(&inspector), Arc::clone(&jobs));

        probe.register_view(ViewRegistration {
            view_id: "view-a".into(),
            mount_point: PathBuf::from(r"X:\"),
            kind: ViewKind::IsolatedSession,
            default_actor: ActorId::new("agent:a"),
            default_session: SessionId::new("s-a"),
        });
        probe.register_view(ViewRegistration {
            view_id: "primary".into(),
            mount_point: PathBuf::from(r"W:\"),
            kind: ViewKind::PrimaryShared,
            default_actor: ActorId::new("user:local"),
            default_session: SessionId::new("local"),
        });

        let job_handle = 0x1234usize;
        jobs.register(WinJobRegistration::synthetic(
            job_handle,
            4000,
            ActorId::new("agent:codex"),
            SessionId::new("win-job-1"),
        ));

        // Child inside Job Object on shared view -> L3 + git tool
        inspector.insert(
            4010,
            FakeProcessEntry {
                ppid: 4000,
                image_path: Some(PathBuf::from(r"C:\Program Files\Git\cmd\git.exe")),
                exe_name: Some("git.exe".into()),
                job_handles: HashSet::from([job_handle]),
            },
        );
        let id_job = probe.resolve("primary", 4010, 0).unwrap();
        assert_eq!(id_job.actor_id.as_str(), "agent:codex");
        assert_eq!(id_job.session_id.as_str(), "win-job-1");
        assert_eq!(id_job.tool.tool_name, "git");
        assert_eq!(id_job.tool.exe_basename, "git.exe");
        assert_eq!(id_job.trust_level, TrustLevel::L3);

        // Isolated view overrides to per-view default identity at L3
        let id_iso = probe.resolve("view-a", 4010, 0).unwrap();
        assert_eq!(id_iso.actor_id.as_str(), "agent:a");
        assert_eq!(id_iso.session_id.as_str(), "s-a");
        assert_eq!(id_iso.tool.tool_name, "git");
        assert_eq!(id_iso.trust_level, TrustLevel::L3);
        assert_eq!(id_iso.evidence, EvidenceSource::MountView);

        // Descendant whose job check failed but parent lineage reaches root_pid -> L2 ProcLineage
        inspector.insert(
            4000,
            FakeProcessEntry {
                ppid: 100,
                image_path: Some(PathBuf::from(r"C:\Windows\System32\cmd.exe")),
                exe_name: Some("cmd.exe".into()),
                job_handles: HashSet::new(),
            },
        );
        inspector.insert(
            4020,
            FakeProcessEntry {
                ppid: 4000,
                image_path: Some(PathBuf::from(r"C:\Tools\cargo.exe")),
                exe_name: Some("cargo.exe".into()),
                job_handles: HashSet::new(),
            },
        );
        let id_lineage = probe.resolve("primary", 4020, 0).unwrap();
        assert_eq!(id_lineage.actor_id.as_str(), "agent:codex");
        assert_eq!(id_lineage.tool.tool_name, "cargo");
        assert_eq!(id_lineage.trust_level, TrustLevel::L2);
        assert_eq!(id_lineage.evidence, EvidenceSource::ProcLineage);

        // Unrelated PID -> L1 UntrackedUid
        inspector.insert(
            9999,
            FakeProcessEntry {
                ppid: 1,
                image_path: Some(PathBuf::from(r"C:\Windows\notepad.exe")),
                exe_name: Some("notepad.exe".into()),
                job_handles: HashSet::new(),
            },
        );
        let id_untracked = probe.resolve("primary", 9999, 0).unwrap();
        assert_eq!(id_untracked.actor_id.as_str(), "user:local");
        assert_eq!(id_untracked.trust_level, TrustLevel::L1);
        assert_eq!(id_untracked.evidence, EvidenceSource::UntrackedUid);

        // Mainstream coding-agent lineage fallback on Windows (Windsurf disambiguation + Cursor/Claude).
        inspector.insert(
            5100,
            FakeProcessEntry {
                ppid: 1,
                image_path: Some(PathBuf::from(
                    r"C:\Users\dev\.codeium\windsurf\bin\language_server_windows_x64.exe",
                )),
                exe_name: Some("language_server_windows_x64.exe".into()),
                job_handles: HashSet::new(),
            },
        );
        inspector.insert(
            5101,
            FakeProcessEntry {
                ppid: 5100,
                image_path: Some(PathBuf::from(r"C:\Program Files\Git\cmd\git.exe")),
                exe_name: Some("git.exe".into()),
                job_handles: HashSet::new(),
            },
        );
        let ws_self = probe.resolve("primary", 5100, 0).unwrap();
        assert_eq!(ws_self.actor_id.as_str(), "agent:windsurf");
        assert_eq!(ws_self.session_id.as_str(), "windsurf-shared");
        assert_eq!(ws_self.tool.tool_name, "windsurf-builtin");
        assert_eq!(ws_self.trust_level, TrustLevel::L2);
        assert_eq!(ws_self.evidence, EvidenceSource::ProcLineage);

        let ws_child = probe.resolve("primary", 5101, 0).unwrap();
        assert_eq!(ws_child.actor_id.as_str(), "agent:windsurf");
        assert_eq!(ws_child.session_id.as_str(), "windsurf-shared");
        assert_eq!(ws_child.tool.tool_name, "git");
        assert_eq!(ws_child.trust_level, TrustLevel::L2);
        assert_eq!(ws_child.evidence, EvidenceSource::ProcLineage);
    }
}
