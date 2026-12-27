//! Platform-independent adapter trait boundaries.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::model::{
    ActorId, EvidenceSource, FileState, Result, SessionId, ToolContext, TrustLevel,
};

/// Parameters describing a per-session VFS mount view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewMountSpec {
    pub view_id: String,
    pub lower_dir: PathBuf,
    pub mount_point: PathBuf,
    pub default_actor: ActorId,
    pub default_session: SessionId,
}

/// Resolved attribution tuple returned by an [`AttributionProbe`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributedIdentity {
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub tool: ToolContext,
    pub trust_level: TrustLevel,
    pub evidence: EvidenceSource,
}

/// Specification for launching a controlled tool or agent session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchSpec {
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub workdir: PathBuf,
    pub command: Vec<String>,
}

/// Mounts and unmounts workspace views and bridges OS VFS callbacks into the engine.
pub trait VfsSessionHost: Send + Sync {
    /// Mounts a workspace view described by `spec`.
    fn mount(&self, spec: &ViewMountSpec) -> Result<()>;

    /// Unmounts the workspace view at `mount_point`.
    fn unmount(&self, mount_point: &Path) -> Result<()>;
}

/// Low-level backing I/O primitives against `lower_dir`.
pub trait BackingIo: Send + Sync {
    /// Reads the entire contents of `path`.
    fn read_file(&self, path: &Path) -> Result<Vec<u8>>;

    /// Atomically writes `data` to `path` with POSIX `mode` (`tmp -> fsync -> rename`).
    fn write_atomic(&self, path: &Path, data: &[u8], mode: u32) -> Result<()>;

    /// Atomically renames `from` to `to`.
    fn rename(&self, from: &Path, to: &Path) -> Result<()>;

    /// Atomically promotes a fully-synced `staged` file into `target` in `lower_dir` and fsyncs its parent directory.
    fn promote_staged(&self, staged: &Path, target: &Path) -> Result<()>;

    /// Removes a regular file or symlink at `path`.
    fn remove_file(&self, path: &Path) -> Result<()>;

    /// Recursively creates directories up to `path` with POSIX `mode`.
    fn mkdir_all(&self, path: &Path, mode: u32) -> Result<()>;

    /// Creates a symbolic link at `link` pointing to `target`.
    fn symlink(&self, target: &Path, link: &Path) -> Result<()>;

    /// Reads the target of the symbolic link at `path`.
    fn read_link(&self, path: &Path) -> Result<PathBuf>;

    /// Sets the POSIX permission bits of `path` to `mode`.
    fn set_mode(&self, path: &Path, mode: u32) -> Result<()>;

    /// Queries existence, kind, size, and mode metadata for `path`.
    fn metadata(&self, path: &Path) -> Result<FileState>;
}

/// Resolves caller `(view_id, pid, uid)` into an attributed identity with trust level.
pub trait AttributionProbe: Send + Sync {
    /// Resolves the caller identity and objective [`TrustLevel`] for a VFS request.
    fn resolve(&self, view_id: &str, pid: u32, uid: u32) -> Result<AttributedIdentity>;
}

/// Spawns controlled agent or tool sessions bound to an attribution context.
pub trait LauncherRuntime: Send + Sync {
    /// Executes `spec` in a controlled session and returns its exit status code.
    fn spawn_session(&self, spec: &LaunchSpec) -> Result<i32>;
}

/// Cross-platform kernel metadata and page-cache invalidation callback interface.
pub trait KernelCacheInvalidator: Send + Sync {
    /// Invalidates cached attributes and pages for `ino` across active views on the branch.
    ///
    /// When `exclude_view` is `Some(view_id)`, skips notifying the view that originated the
    /// mutation; when `None` (e.g. control-plane `restore` or `conflicts resolve`), broadcasts to
    /// all active views on the branch.
    fn invalidate_inode(&self, exclude_view: Option<&str>, ino: u64);

    /// Invalidates cached directory entry `name` under `parent_ino` (including negative dentries)
    /// across active views on the branch.
    fn invalidate_entry(&self, exclude_view: Option<&str>, parent_ino: u64, name: &std::ffi::OsStr);
}

/// Default no-op [`KernelCacheInvalidator`] implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopCacheInvalidator;

impl KernelCacheInvalidator for NoopCacheInvalidator {
    fn invalidate_inode(&self, _exclude_view: Option<&str>, _ino: u64) {}

    fn invalidate_entry(
        &self,
        _exclude_view: Option<&str>,
        _parent_ino: u64,
        _name: &std::ffi::OsStr,
    ) {
    }
}
