//! Windows 11 thin VFS adapter, Job Object launcher, and attribution probe for EpochFS.
//!
//! This crate mirrors `epochfs-linux` against `epochfs_core::intercept::ViewSessionCore`
//! and `epochfs_core::platform::{VfsSessionHost, AttributionProbe, LauncherRuntime}`,
//! exposing WinFsp-shaped filesystem callbacks, Windows path semantics, `FILE_SHARE_*` /
//! delete-pending enforcement, and Job Object process attribution.

pub mod attribution;
pub mod dispatcher;
pub mod host;
pub mod launcher;
pub mod path;

#[cfg(windows)]
pub use attribution::Win32ProcessInspector;
pub use attribution::{
    FakeProcessEntry, FakeProcessInspector, JobHandleGuard, ProcessInspector, WinAttributionProbe,
    WinJobRegistration, WinJobRegistry, WinProcessInfo, normalize_win_tool_name,
};
pub use dispatcher::{
    CreateDisposition, WinCallerContext, WinCreateResult, WinDirEntry, WinFileInfo,
    WinFsDispatcher, WinLockTable, WinOpenResult, WinResult, access_mask, create_options,
    errno_to_ntstatus, ntstatus, share_mode,
};
pub use host::{WINFSP_CANDIDATE_PATHS, WinFspSessionHost, detect_winfsp_dll};
pub use launcher::WinJobLauncher;
pub use path::{
    CaseCollisionTracker, NormalizedWinPath, WinPathError, WinPathOptions, fold_case,
    normalize_win_rel_path, utf16_roundtrip,
};
