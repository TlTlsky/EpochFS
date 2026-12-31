//! Platform-independent adapter trait boundaries.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::model::{
    ActorId, EvidenceSource, FileState, ReadSources, Result, SessionId, ToolContext, TrustLevel,
};
use crate::read_source::sources_from_tool_name;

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

    /// Classifies how `caller` reads files. Without access to the process table only the tool name
    /// is known, which leaves scripts and shells [`ReadSources::UNKNOWN`].
    fn read_sources(&self, caller: &AttributedIdentity) -> ReadSources {
        sources_from_tool_name(&caller.tool)
    }
}

/// Spawns controlled agent or tool sessions bound to an attribution context.
pub trait LauncherRuntime: Send + Sync {
    /// Executes `spec` in a controlled session and returns its exit status code.
    fn spawn_session(&self, spec: &LaunchSpec) -> Result<i32>;
}

/// Single inode or directory-entry kernel cache invalidation item for
/// [`KernelCacheInvalidator::invalidate_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheInvalidationOp {
    /// Invalidates cached attributes and pages for `ino` (skipping `exclude_view` when `Some`).
    Inode {
        exclude_view: Option<String>,
        ino: u64,
    },
    /// Invalidates cached directory entry `name` under `parent_ino` (and parent attributes).
    Entry {
        exclude_view: Option<String>,
        parent_ino: u64,
        name: OsString,
    },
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
    fn invalidate_entry(&self, exclude_view: Option<&str>, parent_ino: u64, name: &OsStr);

    /// Invalidates a batch of directory entries and inodes across active views on the branch.
    ///
    /// Implementations may coalesce the entire slice into a single asynchronous notification
    /// batch. The default implementation dispatches each operation sequentially.
    fn invalidate_batch(&self, ops: &[CacheInvalidationOp]) {
        for op in ops {
            match op {
                CacheInvalidationOp::Inode { exclude_view, ino } => {
                    self.invalidate_inode(exclude_view.as_deref(), *ino);
                }
                CacheInvalidationOp::Entry {
                    exclude_view,
                    parent_ino,
                    name,
                } => {
                    self.invalidate_entry(exclude_view.as_deref(), *parent_ino, name);
                }
            }
        }
    }
}

/// Default no-op [`KernelCacheInvalidator`] implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopCacheInvalidator;

impl KernelCacheInvalidator for NoopCacheInvalidator {
    fn invalidate_inode(&self, _exclude_view: Option<&str>, _ino: u64) {}

    fn invalidate_entry(&self, _exclude_view: Option<&str>, _parent_ino: u64, _name: &OsStr) {}

    fn invalidate_batch(&self, _ops: &[CacheInvalidationOp]) {}
}
