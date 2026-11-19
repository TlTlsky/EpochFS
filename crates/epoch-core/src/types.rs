use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

/// Monotonic logical epoch identifier stored in SQLite (`epochs.epoch_id`).
pub type EpochId = u64;

/// Monotonic workspace mount/restore generation counter used to fence stale write handles (`-ESTALE`).
pub type MountGen = u64;

/// Canonical BLAKE3 digest wrapper (typically 64 lowercase hex characters).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BlobHash(pub String);

impl BlobHash {
    pub fn new(hash: impl Into<String>) -> Self {
        Self(hash.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns true if the digest matches 64 lowercase hexadecimal characters.
    pub fn is_valid_hex(&self) -> bool {
        self.0.len() == 64
            && self
                .0
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
}

impl fmt::Display for BlobHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for BlobHash {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for BlobHash {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl AsRef<str> for BlobHash {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Classification of how an epoch snapshot was created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EpochKind {
    ManualCheckpoint,
    MicroBurst,
    Restore,
    Fork,
}

impl EpochKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ManualCheckpoint => "MANUAL_CHECKPOINT",
            Self::MicroBurst => "MICRO_BURST",
            Self::Restore => "RESTORE",
            Self::Fork => "FORK",
        }
    }
}

impl fmt::Display for EpochKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EpochKind {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "MANUAL_CHECKPOINT" => Ok(Self::ManualCheckpoint),
            "MICRO_BURST" => Ok(Self::MicroBurst),
            "RESTORE" => Ok(Self::Restore),
            "FORK" => Ok(Self::Fork),
            _ => Err(EpochError::InvalidArgument(format!(
                "unknown epoch kind '{s}'"
            ))),
        }
    }
}

/// Lifecycle state of an epoch record in SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EpochStatus {
    Pending,
    Committed,
    Aborted,
}

impl EpochStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Committed => "COMMITTED",
            Self::Aborted => "ABORTED",
        }
    }
}

impl fmt::Display for EpochStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EpochStatus {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "PENDING" => Ok(Self::Pending),
            "COMMITTED" => Ok(Self::Committed),
            "ABORTED" => Ok(Self::Aborted),
            _ => Err(EpochError::InvalidArgument(format!(
                "unknown epoch status '{s}'"
            ))),
        }
    }
}

/// Kind of filesystem entry tracked in `epoch_tree_entries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EntryKind {
    File,
    Dir,
    Symlink,
    Tombstone,
    UnversionedDerived,
}

impl EntryKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::File => "FILE",
            Self::Dir => "DIR",
            Self::Symlink => "SYMLINK",
            Self::Tombstone => "TOMBSTONE",
            Self::UnversionedDerived => "UNVERSIONED_DERIVED",
        }
    }
}

impl fmt::Display for EntryKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EntryKind {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "FILE" => Ok(Self::File),
            "DIR" => Ok(Self::Dir),
            "SYMLINK" => Ok(Self::Symlink),
            "TOMBSTONE" => Ok(Self::Tombstone),
            "UNVERSIONED_DERIVED" => Ok(Self::UnversionedDerived),
            _ => Err(EpochError::InvalidArgument(format!(
                "unknown entry kind '{s}'"
            ))),
        }
    }
}

/// Compression codec used by CAS objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CasCompression {
    None,
    Zstd,
}

impl CasCompression {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Zstd => "zstd",
        }
    }
}

impl fmt::Display for CasCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CasCompression {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "none" => Ok(Self::None),
            "zstd" => Ok(Self::Zstd),
            _ => Err(EpochError::InvalidArgument(format!(
                "unknown CAS compression '{s}'"
            ))),
        }
    }
}

/// Metadata row for a stored object in `cas_objects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CasObjectMeta {
    pub blob_hash: BlobHash,
    pub raw_size: u64,
    pub stored_size: u64,
    pub compression: CasCompression,
    pub created_at_ms: u64,
    pub ref_count: u64,
}

/// Metadata row representing an epoch in `epochs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochRecord {
    pub epoch_id: EpochId,
    pub parent_epoch_id: Option<EpochId>,
    pub kind: EpochKind,
    pub status: EpochStatus,
    pub summary: String,
    pub principal_id: String,
    pub created_at_ms: u64,
    pub committed_at_ms: Option<u64>,
}

/// File/directory tree snapshot row in `epoch_tree_entries`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochTreeEntry {
    pub epoch_id: EpochId,
    pub rel_path: String,
    pub entry_kind: EntryKind,
    pub mode: u32,
    pub size: u64,
    pub mtime_ns: i64,
    pub blob_hash: Option<BlobHash>,
    pub symlink_target: Option<String>,
    pub is_sensitive: bool,
}

/// Caller identity and tool execution context captured at the VFS/CLI boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrincipalContext {
    pub principal_id: String,
    pub session_id: String,
    pub pid: u32,
    pub ppid: u32,
    pub uid: u32,
    pub tool_exec: String,
}

impl PrincipalContext {
    pub fn unknown(pid: u32, ppid: u32, uid: u32, tool_exec: impl Into<String>) -> Self {
        Self {
            principal_id: "UNKNOWN_SESSION".to_owned(),
            session_id: format!("unknown:{pid}"),
            pid,
            ppid,
            uid,
            tool_exec: tool_exec.into(),
        }
    }
}

/// Handle context registered during FUSE `open()`.
///
/// Per handover contract `H-01`, `OpenFileContext` intentionally does NOT contain a
/// `blob_hash` or `read_at_epoch` field: version attribution must only occur when
/// `read()` actually returns bytes to the caller, never frozen at `open()` time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenFileContext {
    pub fh: u64,
    pub ino: u64,
    pub rel_path: String,
    pub open_flags: i32,
    pub mount_gen: MountGen,
    pub principal: PrincipalContext,
    pub opened_at_ms: u64,
    pub is_sensitive: bool,
}

/// Read dependency entry recorded when bytes are actually returned (`H-01`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadSetEntry {
    pub entry_id: Option<i64>,
    pub session_id: String,
    pub principal_id: String,
    pub pid: u32,
    pub rel_path: String,
    /// Committed `EpochId` for the bytes read, or `None` during an unsealed Dirty-Burst Window.
    pub read_at_epoch: Option<EpochId>,
    /// Verified content hash, or `None` only when `hash_verified == false`.
    pub blob_hash: Option<BlobHash>,
    /// False if a concurrent rewrite race or unverified mmap prevented hash verification.
    pub hash_verified: bool,
    pub byte_offset: u64,
    pub byte_len: u64,
    pub recorded_at_ms: u64,
}

impl ReadSetEntry {
    /// Validates `H-01` structural invariant: a verified read must carry a `blob_hash`.
    pub fn validate_h01(&self) -> EpochResult<()> {
        if self.hash_verified && self.blob_hash.is_none() {
            return Err(EpochError::InvalidArgument(
                "H-01 violation: hash_verified=true requires non-null blob_hash".to_owned(),
            ));
        }
        Ok(())
    }

    /// Checks whether this read entry is eligible to bind a `KnowledgeArtifact` (`H-01`).
    pub fn can_bind_knowledge(&self) -> EpochResult<()> {
        self.validate_h01()?;
        if !self.hash_verified {
            return Err(EpochError::UnverifiedReadBindingRejected);
        }
        if self.read_at_epoch.is_none() {
            return Err(EpochError::DirtyBurstUnsealedBindingRejected);
        }
        Ok(())
    }
}

/// Validity state of a derived `KnowledgeArtifact` (`H-02`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum KnowledgeStatus {
    Valid,
    Stale,
}

impl KnowledgeStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Valid => "VALID",
            Self::Stale => "STALE",
        }
    }
}

impl fmt::Display for KnowledgeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for KnowledgeStatus {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "VALID" => Ok(Self::Valid),
            "STALE" => Ok(Self::Stale),
            _ => Err(EpochError::InvalidArgument(format!(
                "unknown knowledge status '{s}'"
            ))),
        }
    }
}

/// Version-bound derived knowledge record stored in `knowledge_artifacts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnowledgeArtifact {
    pub artifact_id: String,
    pub title: String,
    pub status: KnowledgeStatus,
    pub created_at_epoch: EpochId,
    pub invalidated_at_epoch: Option<EpochId>,
    pub invalidated_reason: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

/// Reverse-dependency link binding an artifact to a workspace path and blob hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnowledgeDependency {
    pub artifact_id: String,
    pub rel_path: String,
    pub bound_epoch_id: EpochId,
    pub bound_blob_hash: BlobHash,
}

/// Net file change passed to `KnowledgeInvalidator::invalidate_in_tx` (`H-02`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedFileChange {
    pub rel_path: String,
    pub old_blob_hash: Option<BlobHash>,
    pub new_blob_hash: Option<BlobHash>,
    pub entry_kind: EntryKind,
    pub is_sensitive: bool,
}

impl ChangedFileChange {
    /// Content-Hash Guard: metadata-only changes or identical rewrites do not invalidate knowledge.
    pub fn content_changed(&self) -> bool {
        if self.entry_kind == EntryKind::Tombstone {
            return true;
        }
        match (&self.old_blob_hash, &self.new_blob_hash) {
            (Some(old_h), Some(new_h)) => old_h != new_h,
            (None, None) => false,
            _ => true,
        }
    }
}

/// Result of sensitive file inspection (`H-03`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SensitiveVerdict {
    Clean,
    Sensitive { rule_id: String, reason: String },
}

impl SensitiveVerdict {
    pub fn is_sensitive(&self) -> bool {
        matches!(self, Self::Sensitive { .. })
    }
}

/// Unified domain error type across `epoch-core`, `epoch-fuse`, and `epoch-cli`.
#[derive(Debug, Error)]
pub enum EpochError {
    #[error("fault injected at '{0}' via EPOCH_FAULT_POINT")]
    FaultInjected(String),

    #[error("sensitive file blocked from plaintext CAS archival (H-03)")]
    SensitiveFileBlocked,

    #[error("unverified read entry (hash_verified=false) cannot bind knowledge (H-01)")]
    UnverifiedReadBindingRejected,

    #[error("dirty-burst read (read_at_epoch=None) must seal and verify before binding knowledge (H-01)")]
    DirtyBurstUnsealedBindingRejected,

    #[error("stale mount generation: write handle invalidated by workspace restore (-ESTALE)")]
    StaleMountGeneration,

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("corrupted CAS object '{blob_hash}': {reason}")]
    CorruptedCasObject { blob_hash: String, reason: String },

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("internal error: {0}")]
    Internal(String),
}

pub type EpochResult<T> = Result<T, EpochError>;

/// Returns the current Unix epoch timestamp in milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
