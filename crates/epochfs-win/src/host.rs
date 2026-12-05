//! WinFsp `VfsSessionHost` runtime probe.
//!
//! Detects whether the WinFsp user-mode/kernel runtime (`winfsp-x64.dll`) is installed.
//! When WinFsp is absent (such as in unprivileged environments or on Linux), `mount` and
//! `unmount` return an explicit `Unsupported` error pointing to `docs/WINDOWS.md` rather
//! than attempting unverifiable FFI bindings.

use std::io;
use std::path::{Path, PathBuf};

use epochfs_core::model::{EpochError, Result};
use epochfs_core::platform::{VfsSessionHost, ViewMountSpec};

/// Standard installation locations for the WinFsp 64-bit user-mode runtime DLL.
pub const WINFSP_CANDIDATE_PATHS: &[&str] = &[
    r"C:\Program Files (x86)\WinFsp\bin\winfsp-x64.dll",
    r"C:\Program Files\WinFsp\bin\winfsp-x64.dll",
    r"C:\Windows\System32\winfsp-x64.dll",
];

/// Probes standard Windows WinFsp installation directories and returns the path to
/// `winfsp-x64.dll` if present.
#[must_use]
pub fn detect_winfsp_dll() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        for raw in WINFSP_CANDIDATE_PATHS {
            let p = Path::new(raw);
            if p.is_file() {
                return Some(p.to_path_buf());
            }
        }
        if let Some(sys_root) = std::env::var_os("SystemRoot").filter(|v| !v.is_empty()) {
            let p = PathBuf::from(sys_root)
                .join("System32")
                .join("winfsp-x64.dll");
            if p.is_file() {
                return Some(p);
            }
        }
        None
    }
    #[cfg(not(windows))]
    {
        None
    }
}

/// [`VfsSessionHost`] implementation for Windows WinFsp.
#[derive(Debug, Default, Clone)]
pub struct WinFspSessionHost {
    dll_path: Option<PathBuf>,
}

impl WinFspSessionHost {
    /// Creates a new [`WinFspSessionHost`] probing standard WinFsp DLL paths.
    #[must_use]
    pub fn new() -> Self {
        Self {
            dll_path: detect_winfsp_dll(),
        }
    }

    /// Creates a [`WinFspSessionHost`] with an explicit DLL probe path (for unit testing).
    #[must_use]
    pub fn with_probe_path(dll_path: Option<PathBuf>) -> Self {
        Self {
            dll_path: dll_path.filter(|p| p.is_file()),
        }
    }

    /// Returns the detected `winfsp-x64.dll` path, if installed.
    #[must_use]
    pub fn detected_dll(&self) -> Option<&Path> {
        self.dll_path.as_deref()
    }

    fn unsupported_error(&self, op: &str) -> EpochError {
        let msg = match &self.dll_path {
            None => format!(
                "WinFsp is not installed (winfsp-x64.dll not found); cannot {op}. \
                 See docs/WINDOWS.md for WinFsp setup and in-process dispatcher usage."
            ),
            Some(p) => format!(
                "WinFsp runtime detected at '{}', but kernel drive {op} requires the \
                 WinFsp FFI bridge which is disabled in this build; see docs/WINDOWS.md.",
                p.display()
            ),
        };
        EpochError::Io(io::Error::new(io::ErrorKind::Unsupported, msg))
    }
}

impl VfsSessionHost for WinFspSessionHost {
    fn mount(&self, _spec: &ViewMountSpec) -> Result<()> {
        Err(self.unsupported_error("mount"))
    }

    fn unmount(&self, _mount_point: &Path) -> Result<()> {
        Err(self.unsupported_error("unmount"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use epochfs_core::model::{ActorId, SessionId};

    #[test]
    fn missing_winfsp_returns_explicit_unsupported_error() {
        let host = WinFspSessionHost::with_probe_path(None);
        assert!(host.detected_dll().is_none());

        let spec = ViewMountSpec {
            view_id: "view-a".into(),
            lower_dir: PathBuf::from("lower"),
            mount_point: PathBuf::from("Z:"),
            default_actor: ActorId::new("agent:a"),
            default_session: SessionId::new("s-a"),
        };

        let err = host.mount(&spec).unwrap_err();
        match err {
            EpochError::Io(io_err) => {
                assert_eq!(io_err.kind(), io::ErrorKind::Unsupported);
                let msg = io_err.to_string();
                assert!(msg.contains("WinFsp is not installed"), "msg={msg}");
                assert!(msg.contains("docs/WINDOWS.md"), "msg={msg}");
            }
            other => panic!("expected Unsupported Io error, got {other:?}"),
        }

        let uerr = host.unmount(Path::new("Z:")).unwrap_err();
        assert!(matches!(uerr, EpochError::Io(ref e) if e.kind() == io::ErrorKind::Unsupported));
    }
}
