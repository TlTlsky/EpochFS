//! Core domain model: content hashes, identities, trust levels, events, relative paths, and errors.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// Monotonic workspace event sequence number assigned under the engine write lock.
pub type Seq = u64;

/// Logical transaction / burst-coalescing batch identifier.
pub type TxId = u64;

/// Convenience result alias using [`EpochError`].
pub type Result<T> = std::result::Result<T, EpochError>;

/// Errors produced by `epochfs-core` and platform adapters.
#[derive(Debug, Error)]
pub enum EpochError {
    #[error("invalid relative path '{path}': {reason}")]
    InvalidPath { path: String, reason: &'static str },
    #[error("invalid content hash '{0}'")]
    InvalidHash(String),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("platform error: {0}")]
    Platform(String),
    #[error("conflict detected on '{0}'")]
    Conflict(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

impl From<rusqlite::Error> for EpochError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Storage(e.to_string())
    }
}

const HEX_CHARS: &[u8; 16] = b"0123456789abcdef";

/// 32-byte BLAKE3 content digest serialized as a 64-character lowercase hex string.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContentHash([u8; 32]);

impl ContentHash {
    /// Computes the BLAKE3 digest of `data`.
    #[must_use]
    pub fn of(data: &[u8]) -> Self {
        Self(*blake3::hash(data).as_bytes())
    }

    /// Wraps raw 32-byte digest bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the underlying 32-byte digest.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Formats the digest as 64 lowercase hexadecimal characters.
    #[must_use]
    pub fn to_hex(&self) -> String {
        let mut out = String::with_capacity(64);
        for b in self.0 {
            out.push(HEX_CHARS[(b >> 4) as usize] as char);
            out.push(HEX_CHARS[(b & 0x0f) as usize] as char);
        }
        out
    }
}

impl fmt::Display for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ContentHash({})", self.to_hex())
    }
}

impl FromStr for ContentHash {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        if s.len() != 64 {
            return Err(EpochError::InvalidHash(s.to_string()));
        }
        let mut bytes = [0u8; 32];
        let raw = s.as_bytes();
        for (i, slot) in bytes.iter_mut().enumerate() {
            let hi =
                decode_nibble(raw[i * 2]).ok_or_else(|| EpochError::InvalidHash(s.to_string()))?;
            let lo = decode_nibble(raw[i * 2 + 1])
                .ok_or_else(|| EpochError::InvalidHash(s.to_string()))?;
            *slot = (hi << 4) | lo;
        }
        Ok(Self(bytes))
    }
}

const fn decode_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

impl Serialize for ContentHash {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for ContentHash {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Self::from_str(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

macro_rules! string_newtype {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        pub struct $name(pub String);
        impl $name {
            #[must_use]
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_newtype!(
    ActorId,
    "Principal id, e.g. `user:local` or `agent:antigravity`."
);
string_newtype!(SessionId, "Session id, e.g. `agy-s1` or `human-main`.");
string_newtype!(BranchId, "Workspace branch id, e.g. `main`.");

/// Stable internal logical inode identifier preserved across renames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct InodeId(pub u64);

impl fmt::Display for InodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Process and executable context executing a workspace operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolContext {
    pub tool_name: String,
    pub pid: u32,
    pub ppid: u32,
    pub exe_basename: String,
}

/// Objective attribution confidence tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TrustLevel {
    /// Structural isolation: per-session mount view or cgroup v2 scope.
    L3,
    /// Process lineage (`subreaper` + `/proc` PPID chain) and token cross-check.
    L2,
    /// Short-lived PID cache fallback or untracked UID fallback.
    L1,
}

/// Evidence backing the resolved attribution tuple.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EvidenceSource {
    MountView,
    CgroupScope,
    ProcLineage,
    PidCache,
    SessionToken,
    UntrackedUid,
    OpenHandle,
}

/// All 18 structured workspace operation kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OpKind {
    Create,
    Write,
    Truncate,
    Unlink,
    Rename,
    Mkdir,
    Rmdir,
    Symlink,
    Chmod,
    Read,
    Checkpoint,
    Restore,
    Fork,
    GitTransition,
    BypassWrite,
    RecoverySync,
    Purge,
    /// Another branch merged into `branch_id`. Exists only in v3 workspaces: older programs cannot
    /// decode it, see [`OpKind::requires_v3`].
    Merge,
}

impl OpKind {
    /// Whether events of this kind may only be written to a v3 workspace.
    #[must_use]
    pub const fn requires_v3(self) -> bool {
        matches!(self, Self::Merge)
    }
}

/// Filesystem object kind recorded in before/after state snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FileKind {
    File,
    Dir,
    Symlink,
}

/// File state before or after an observed workspace operation.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FileState {
    pub exists: bool,
    pub kind: Option<FileKind>,
    pub size: u64,
    pub mode: u32,
    pub content_hash: Option<ContentHash>,
}

/// Write-write conflict status attached to an event.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ConflictStatus {
    #[default]
    None,
    WriteWriteConflict {
        base: Option<ContentHash>,
        prev: Option<ContentHash>,
        curr: Option<ContentHash>,
    },
}

/// Policy applied when sealing a tracked file whose committed state was modified by another session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum ConflictMode {
    /// Adopt the latest write on the primary path and materialize the displaced version as a conflict sidecar.
    #[default]
    Sidecar,
    /// Reject the conflicting commit with `EAGAIN` without overwriting the primary path.
    Reject,
}

impl ConflictMode {
    /// Returns the canonical lowercase string representation (`"sidecar"` or `"reject"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sidecar => "sidecar",
            Self::Reject => "reject",
        }
    }
}

impl fmt::Display for ConflictMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ConflictMode {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sidecar" => Ok(Self::Sidecar),
            "reject" => Ok(Self::Reject),
            other => Err(EpochError::InvalidArgument(format!(
                "invalid conflict mode '{other}': expected 'sidecar' or 'reject'"
            ))),
        }
    }
}

/// Resolution strategy selecting which version to keep when resolving a recorded conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ConflictKeepStrategy {
    /// Keep the latest committed version (`curr` / `theirs` / `latest` / `head`).
    Curr,
    /// Restore the displaced version (`prev` / `ours` / `sidecar` / `displaced`).
    Prev,
    /// Restore the common ancestor baseline version (`base`).
    Base,
}

impl ConflictKeepStrategy {
    /// Returns the canonical lowercase string representation (`"curr"`, `"prev"`, or `"base"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Curr => "curr",
            Self::Prev => "prev",
            Self::Base => "base",
        }
    }
}

impl fmt::Display for ConflictKeepStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ConflictKeepStrategy {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "curr" | "theirs" | "latest" | "head" => Ok(Self::Curr),
            "prev" | "ours" | "sidecar" | "displaced" => Ok(Self::Prev),
            "base" => Ok(Self::Base),
            other => Err(EpochError::InvalidArgument(format!(
                "invalid conflict resolution strategy '{other}': expected curr, prev, or base"
            ))),
        }
    }
}

/// Filter for querying conflict records by status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum ConflictStatusFilter {
    #[default]
    Open,
    Resolved,
    All,
}

impl ConflictStatusFilter {
    /// Returns the canonical lowercase string representation (`"open"`, `"resolved"`, or `"all"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Resolved => "resolved",
            Self::All => "all",
        }
    }
}

impl fmt::Display for ConflictStatusFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ConflictStatusFilter {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "open" => Ok(Self::Open),
            "resolved" => Ok(Self::Resolved),
            "all" => Ok(Self::All),
            other => Err(EpochError::InvalidArgument(format!(
                "invalid conflict status filter '{other}': expected open, resolved, or all"
            ))),
        }
    }
}

/// Conflict metadata attached to a [`WorkspaceEvent`] when a write-write conflict is recorded.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ConflictEventMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_id: Option<String>,
    pub mode: ConflictMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_hash: Option<ContentHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_hash: Option<ContentHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curr_hash: Option<ContentHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_mode: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_mode: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curr_mode: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curr_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_actor: Option<ActorId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_session: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidecar_path: Option<RelPath>,
}

/// Resolution metadata attached to an [`OpKind::Restore`] event produced by conflict resolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictResolutionMeta {
    pub conflict_id: String,
    pub event_seq: Seq,
    pub rel_path: RelPath,
    pub strategy: ConflictKeepStrategy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept_hash: Option<ContentHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_sidecar: Option<RelPath>,
}

const fn is_false(v: &bool) -> bool {
    !*v
}

/// Concurrency context metadata attached to read, unlink, create, orphan-write, and moved-inode events.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ConcurrencyEventMeta {
    #[serde(default, skip_serializing_if = "is_false")]
    pub concurrent_active_writer: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_writers: Vec<InFlightHandleInfo>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub path_tombstone: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub orphaned_write_after_unlink: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reincarnated_after_unlink: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved_from_path: Option<RelPath>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved_to_path: Option<RelPath>,
}

/// Materialized conflict record stored in `meta.db` (`conflicts`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictRecord {
    pub conflict_id: String,
    pub branch_id: BranchId,
    pub event_seq: Seq,
    pub rel_path: RelPath,
    pub status: String,
    pub base_hash: Option<ContentHash>,
    pub prev_hash: Option<ContentHash>,
    pub curr_hash: Option<ContentHash>,
    pub base_mode: Option<u32>,
    pub base_size: Option<u64>,
    pub prev_mode: Option<u32>,
    pub prev_size: Option<u64>,
    pub curr_mode: Option<u32>,
    pub curr_size: Option<u64>,
    pub prev_actor: Option<ActorId>,
    pub prev_session: Option<SessionId>,
    pub curr_actor: ActorId,
    pub curr_session: SessionId,
    pub sidecar_path: Option<RelPath>,
    pub created_ns: i64,
    pub resolved_seq: Option<Seq>,
    pub resolved_strategy: Option<ConflictKeepStrategy>,
    pub resolved_ns: Option<i64>,
}

/// Summary report returned after resolving a recorded write-write conflict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictResolveReport {
    pub conflict_id: String,
    pub branch_id: BranchId,
    pub event_seq: Seq,
    pub rel_path: RelPath,
    pub strategy: ConflictKeepStrategy,
    pub audit_seq: Seq,
    pub kept_hash: Option<ContentHash>,
    pub removed_sidecar: Option<RelPath>,
    pub deleted_target: bool,
    #[serde(default)]
    pub detached_handles: usize,
}

pub(crate) fn default_empty_actor_id() -> ActorId {
    ActorId::new("")
}

pub(crate) const fn default_readset_trust_level() -> TrustLevel {
    TrustLevel::L1
}

/// Materialized read-set record stored in `meta.db` (`readsets`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadSetEntry {
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub content_hash: ContentHash,
    pub first_seq: Seq,
    pub last_read_ns: i64,
    #[serde(default = "default_empty_actor_id")]
    pub actor_id: ActorId,
    #[serde(default)]
    pub last_tool_name: String,
    #[serde(default = "default_readset_trust_level")]
    pub trust_level: TrustLevel,
    /// Ways in which this content was read. Always empty in v2 workspaces.
    #[serde(default, skip_serializing_if = "ReadSources::is_unknown_ref")]
    pub sources: ReadSources,
    /// When this content was first read, or 0 if it was read before v3 recorded it.
    #[serde(default, skip_serializing_if = "is_zero_ns")]
    pub first_read_ns: i64,
}

#[allow(clippy::trivially_copy_pass_by_ref)] // signature required by serde
pub(crate) const fn is_zero_ns(ns: &i64) -> bool {
    *ns == 0
}

/// Set of ways in which a file was read, stored as bits in `readsets.sources` (v3 only).
///
/// Derived from the reading process and its ancestors, so it is evidence and not proof. The empty set
/// means "unknown" (for example rows migrated from v2) and must not be shown as "not read".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReadSources(pub u32);

impl ReadSources {
    pub const UNKNOWN: Self = Self(0);
    /// Editors, agent file-read tools, `cat`.
    pub const DIRECT: Self = Self(1);
    /// `grep`, `rg`, and similar.
    pub const SEARCH: Self = Self(2);
    pub const GIT: Self = Self(4);
    /// Compilers and test runners.
    pub const BUILD: Self = Self(8);
    pub const EPOCHFS: Self = Self(16);
    pub const OTHER: Self = Self(32);

    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    #[must_use]
    pub const fn is_unknown(self) -> bool {
        self.0 == 0
    }

    #[allow(clippy::trivially_copy_pass_by_ref)] // signature required by serde
    pub(crate) const fn is_unknown_ref(&self) -> bool {
        self.0 == 0
    }

    /// Names of the sources in the set, in bit order; empty when unknown.
    #[must_use]
    pub fn names(self) -> Vec<&'static str> {
        [
            (Self::DIRECT, "direct"),
            (Self::SEARCH, "search"),
            (Self::GIT, "git"),
            (Self::BUILD, "build"),
            (Self::EPOCHFS, "epochfs"),
            (Self::OTHER, "other"),
        ]
        .into_iter()
        .filter(|(bit, _)| self.contains(*bit))
        .map(|(_, name)| name)
        .collect()
    }
}

/// What a lookup recorded in `readset_lookups` learned (v3 only).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LookupKind {
    /// The names in a directory.
    List,
    /// That a path does not exist.
    Missing,
}

/// A directory listing, or a query for a path that did not exist (`readset_lookups`, v3 only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadLookup {
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub kind: LookupKind,
    pub first_seq: Seq,
    pub sources: ReadSources,
}

/// In-flight open writable file handle captured when creating a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InFlightHandleInfo {
    pub pid: u32,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub rel_path: RelPath,
    pub dirty: bool,
}

/// Checkpoint metadata attached to an [`OpKind::Checkpoint`] event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointEventMeta {
    pub name: String,
    pub note: Option<String>,
    #[serde(default)]
    pub in_flight_handles: Vec<InFlightHandleInfo>,
}

/// Compact tree item state snapshot used in restore deltas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeItemSnapshot {
    pub kind: FileKind,
    pub mode: u32,
    pub size: u64,
    pub content_hash: Option<ContentHash>,
}

/// Single path transition recorded in [`RestoreEventMeta::deltas`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeDeltaEntry {
    pub rel_path: RelPath,
    pub before: Option<TreeItemSnapshot>,
    pub after: Option<TreeItemSnapshot>,
}

/// Restore/rollback metadata attached to an [`OpKind::Restore`] event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreEventMeta {
    pub target_rev: String,
    pub target_seq: Seq,
    #[serde(default)]
    pub paths: Vec<RelPath>,
    pub restored_files: u64,
    pub deleted_files: u64,
    pub deltas: Vec<TreeDeltaEntry>,
    /// Branch that `target_rev` resolved to. Checkpoint names are looked up through ancestor
    /// branches, so resolving the name again later can give another answer. `None` in older events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_branch: Option<BranchId>,
    /// Paths left as they were because their content had been collected or purged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_paths: Vec<RelPath>,
}

/// Highest [`MergeEventMeta::version`] this program understands.
pub const MERGE_META_VERSION: u32 = 1;

/// How a path that needed a decision was resolved in a merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeResolution {
    pub rel_path: RelPath,
    /// `source`, `target`, `base`, or `file`.
    pub choice: String,
}

/// Test command that ran on the merge result before it was committed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeTestResult {
    pub command: String,
    pub exit_code: i32,
    /// Tree the command ran on; equal to [`MergeEventMeta::result_root`] for a committed merge.
    pub tree_root: ContentHash,
}

/// One non-blocking warning shown when the merge was made.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeAlert {
    /// Identifier that one side removed and the other side's new code uses.
    pub name: String,
    /// `true` if the source branch removed the name, `false` if the target branch did.
    pub removed_by_source: bool,
    pub removed_in: RelPath,
    pub used_in: RelPath,
}

/// Whether the ReadSet evidence behind the alerts was complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadsetCoverage {
    Complete,
    Incomplete,
    #[default]
    Unknown,
}

/// Entry whose path was not the same on all sides of a merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeMove {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_path: Option<RelPath>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_path: Option<RelPath>,
    pub result_path: RelPath,
}

/// Merge metadata attached to an [`OpKind::Merge`] event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeEventMeta {
    /// Encoding version; events above [`MERGE_META_VERSION`] are rejected when decoded.
    pub version: u32,
    pub merge_id: String,
    pub source_branch: BranchId,
    pub source_seq: Seq,
    /// Head of the target branch when the merge was checked.
    pub target_seq: Seq,
    pub base_branch: BranchId,
    pub base_seq: Seq,
    pub base_root: ContentHash,
    pub source_root: ContentHash,
    pub target_root: ContentHash,
    pub result_root: ContentHash,
    pub strategy_version: u32,
    #[serde(default)]
    pub text_merged: Vec<RelPath>,
    #[serde(default)]
    pub resolved: Vec<MergeResolution>,
    /// `None` means that no test was run.
    #[serde(default)]
    pub test: Option<MergeTestResult>,
    #[serde(default)]
    pub alerts: Vec<MergeAlert>,
    #[serde(default)]
    pub readset_coverage: ReadsetCoverage,
    #[serde(default)]
    pub moves: Vec<MergeMove>,
    pub deltas: Vec<TreeDeltaEntry>,
}

/// Fork metadata attached to an [`OpKind::Fork`] event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkEventMeta {
    pub parent_branch: BranchId,
    pub parent_seq: Seq,
    pub source_rev: String,
}

/// Materialized checkpoint record stored in `meta.db` (`checkpoints`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointRecord {
    pub cp_id: i64,
    pub name: String,
    pub branch_id: BranchId,
    pub seq: Seq,
    pub tree_root: ContentHash,
    #[serde(default)]
    pub in_flight_handles: Vec<InFlightHandleInfo>,
    #[serde(default)]
    pub note: Option<String>,
    pub created_ns: i64,
}

/// Materialized branch record stored in `meta.db` (`branches`) or synthesized for `"main"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchRecord {
    pub branch_id: BranchId,
    pub parent_branch: Option<BranchId>,
    pub parent_seq: Option<Seq>,
    pub fork_event_seq: Seq,
    pub head_tree_root: ContentHash,
    pub created_ns: i64,
}

/// Contention threshold (`10 µs = 10,000 ns`) above which a lock wait is counted as contended.
pub const LOCK_CONTENTION_THRESHOLD_NS: u64 = 10_000;

/// Serializable snapshot of `Journal` mutex and cross-process `commit.lock` wait latency metrics.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct JournalLockStats {
    pub acquire_count: u64,
    pub contended_count: u64,
    pub wait_ns_total: u64,
    pub wait_ns_max: u64,
    pub wait_avg_us: f64,
    pub wait_max_us: f64,
    pub wait_avg_ms: f64,
    pub wait_max_ms: f64,
}

impl JournalLockStats {
    /// Computes derived microsecond and millisecond averages/peaks from raw atomic counters.
    #[must_use]
    pub fn from_raw(
        acquire_count: u64,
        contended_count: u64,
        wait_ns_total: u64,
        wait_ns_max: u64,
    ) -> Self {
        let wait_avg_ns = if acquire_count > 0 {
            wait_ns_total as f64 / acquire_count as f64
        } else {
            0.0
        };
        Self {
            acquire_count,
            contended_count,
            wait_ns_total,
            wait_ns_max,
            wait_avg_us: wait_avg_ns / 1_000.0,
            wait_max_us: wait_ns_max as f64 / 1_000.0,
            wait_avg_ms: wait_avg_ns / 1_000_000.0,
            wait_max_ms: wait_ns_max as f64 / 1_000_000.0,
        }
    }
}

/// Summary report returned after restoring or rolling back a workspace working tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreReport {
    pub branch_id: BranchId,
    pub target_rev: String,
    pub target_seq: Seq,
    pub audit_seq: Seq,
    pub restored_files: u64,
    pub deleted_files: u64,
    pub skipped_git: bool,
    pub skipped_bypass: bool,
    pub detached_handles: usize,
}

/// Crash-recovery metadata attached to an [`OpKind::RecoverySync`] event.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RecoveryEventMeta {
    pub recovery_id: String,
    #[serde(default)]
    pub aborted_txs: Vec<TxId>,
    #[serde(default)]
    pub reverted_paths: Vec<RelPath>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reverted_paths_truncated: bool,
    pub quarantined_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost_found_dir: Option<String>,
}

/// Extended context metadata attached to a [`WorkspaceEvent`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EventMeta {
    pub coalesced_count: u32,
    pub conflict_status: ConflictStatus,
    pub audit_reason: Option<String>,
    pub git_head_before: Option<String>,
    pub git_head_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CheckpointEventMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<RestoreEventMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<ForkEventMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict: Option<ConflictEventMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_resolution: Option<ConflictResolutionMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<ConcurrencyEventMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<RecoveryEventMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge: Option<MergeEventMeta>,
    /// Set when only the hash of `after_state` was recorded (format v3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unstored: Option<UnstoredReason>,
}

/// Why the content of a file is not in CAS although nothing was lost (`unstored_content.reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnstoredReason {
    /// The file was larger than the configured `large_file_limit`.
    SizeLimit,
    /// Written before the migration from v2, which kept only the hash of large files.
    FormatV2,
}

impl EventMeta {
    /// Per-path tree changes of a whole-workspace event (`Restore` or `Merge`), `None` for other ops.
    ///
    /// Both are applied, unwound, and scanned for content references in the same way.
    #[must_use]
    pub fn tree_deltas(&self, op: OpKind) -> Option<&[TreeDeltaEntry]> {
        match op {
            OpKind::Restore => self.restore.as_ref().map(|m| m.deltas.as_slice()),
            OpKind::Merge => self.merge.as_ref().map(|m| m.deltas.as_slice()),
            _ => None,
        }
    }
}

/// Immutable structured workspace event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceEvent {
    pub seq: Seq,
    pub tx_id: TxId,
    pub timestamp_ns: i64,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub tool: ToolContext,
    pub trust_level: TrustLevel,
    pub evidence: EvidenceSource,
    pub op: OpKind,
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub dst_path: Option<RelPath>,
    pub inode_id: InodeId,
    pub before_state: FileState,
    pub after_state: FileState,
    #[serde(default)]
    pub meta: EventMeta,
}

/// Normalized `/`-separated workspace-relative path (or [`RelPath::root`] `""` for whole-workspace events).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RelPath(String);

impl RelPath {
    /// Validates and normalizes `raw` into a canonical workspace-relative path.
    pub fn new(raw: &str) -> Result<Self> {
        let err = |reason| EpochError::InvalidPath {
            path: raw.to_string(),
            reason,
        };
        if raw.contains('\0') {
            return Err(err("contains NUL byte"));
        }
        if raw.contains('\\') {
            return Err(err("backslash is not allowed; use '/'"));
        }
        if raw.starts_with('/') {
            return Err(err("must be relative, not absolute"));
        }
        let mut parts = Vec::new();
        for seg in raw.split('/') {
            match seg {
                "" | "." => {}
                ".." => return Err(err("parent directory '..' is not allowed")),
                other => parts.push(other),
            }
        }
        if parts.is_empty() {
            return Err(err("path must not be empty"));
        }
        Ok(Self(parts.join("/")))
    }

    /// Returns the root sentinel representing the entire workspace (used by whole-workspace events).
    #[must_use]
    pub const fn root() -> Self {
        Self(String::new())
    }

    /// Parses `s` as a workspace-relative path, returning [`RelPath::root`] when `s` is empty.
    pub fn parse_or_root(s: &str) -> Result<Self> {
        if s.is_empty() {
            Ok(Self::root())
        } else {
            Self::new(s)
        }
    }

    /// Returns `true` if this path represents the workspace root sentinel.
    #[must_use]
    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_root() {
            f.write_str(".")
        } else {
            f.write_str(&self.0)
        }
    }
}

impl AsRef<str> for RelPath {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for RelPath {
    type Err = EpochError;
    fn from_str(s: &str) -> Result<Self> {
        Self::new(s)
    }
}

impl Serialize for RelPath {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for RelPath {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(d)?;
        if raw.is_empty() {
            Ok(Self::root())
        } else {
            Self::new(&raw).map_err(serde::de::Error::custom)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_hash_hex_roundtrip() {
        let h = ContentHash::of(b"epochfs-v2");
        let hex = h.to_string();
        assert_eq!(hex.len(), 64);
        assert_eq!(hex.parse::<ContentHash>().unwrap(), h);
        assert!("abcd".parse::<ContentHash>().is_err());
        assert!(format!("z{}", &hex[1..]).parse::<ContentHash>().is_err());
    }

    #[test]
    fn rel_path_normalization_and_rejection() {
        assert_eq!(
            RelPath::new("src//./lib.rs/").unwrap().as_str(),
            "src/lib.rs"
        );
        assert!(!RelPath::new("src/lib.rs").unwrap().is_root());
        for bad in [
            "",
            ".",
            "./.",
            "/etc/passwd",
            "../secret",
            "src/../lib.rs",
            "src/\0lib.rs",
            r"src\lib.rs",
        ] {
            assert!(RelPath::new(bad).is_err(), "expected error for {bad:?}");
        }
        let err = RelPath::new(r"src\lib.rs").unwrap_err();
        assert!(
            matches!(
                err,
                EpochError::InvalidPath {
                    reason: "backslash is not allowed; use '/'",
                    ..
                }
            ),
            "unexpected error for backslash: {err:?}"
        );
    }

    #[test]
    fn rel_path_root_display_and_serde_roundtrip() {
        let root = RelPath::root();
        assert!(root.is_root());
        assert_eq!(root.as_str(), "");
        assert_eq!(root.to_string(), ".");

        let json = serde_json::to_string(&root).unwrap();
        assert_eq!(json, "\"\"");
        let decoded: RelPath = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, root);
        assert!(decoded.is_root());

        assert!(RelPath::new("").is_err());
        assert!(serde_json::from_str::<RelPath>("\".\"").is_err());
    }

    #[test]
    fn rel_path_parse_or_root() {
        let root = RelPath::parse_or_root("").unwrap();
        assert_eq!(root, RelPath::root());
        assert!(root.is_root());

        let normal = RelPath::parse_or_root("./src//lib.rs").unwrap();
        assert_eq!(normal.as_str(), "src/lib.rs");

        for bad in [".", "/abs", "../up", r"a\b"] {
            assert!(RelPath::parse_or_root(bad).is_err());
        }
    }

    #[test]
    fn event_meta_and_workspace_event_serde_defaults() {
        let meta: EventMeta = serde_json::from_str("{}").unwrap();
        assert_eq!(meta, EventMeta::default());

        let ev = WorkspaceEvent {
            seq: 1,
            tx_id: 1,
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("user:local"),
            session_id: SessionId::new("human-main"),
            tool: ToolContext {
                tool_name: "epochfs".into(),
                pid: 42,
                ppid: 1,
                exe_basename: "epochfs".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Checkpoint,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::root(),
            dst_path: None,
            inode_id: InodeId(0),
            before_state: FileState::default(),
            after_state: FileState::default(),
            meta: EventMeta::default(),
        };

        let mut value = serde_json::to_value(&ev).unwrap();
        value.as_object_mut().unwrap().remove("meta");
        let decoded: WorkspaceEvent = serde_json::from_value(value).unwrap();
        assert_eq!(decoded, ev);
        assert_eq!(decoded.meta, EventMeta::default());
        assert!(decoded.rel_path.is_root());
    }

    #[test]
    fn workspace_event_serde_json_roundtrip() {
        let before = ContentHash::of(b"old");
        let after = ContentHash::of(b"new");
        let state = |h| FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: 3,
            mode: 0o644,
            content_hash: Some(h),
        };
        let ev = WorkspaceEvent {
            seq: 42,
            tx_id: 7,
            timestamp_ns: 1_700_000_000_123_456_789,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s1"),
            tool: ToolContext {
                tool_name: "write_file".into(),
                pid: 1234,
                ppid: 1000,
                exe_basename: "language_server".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Write,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("./src/lib.rs").unwrap(),
            dst_path: Some(RelPath::new("src/lib_new.rs").unwrap()),
            inode_id: InodeId(99),
            before_state: state(before),
            after_state: state(after),
            meta: EventMeta {
                coalesced_count: 3,
                conflict_status: ConflictStatus::WriteWriteConflict {
                    base: Some(before),
                    prev: Some(before),
                    curr: Some(after),
                },
                audit_reason: Some("burst flush".into()),
                git_head_before: Some("deadbeef".into()),
                git_head_after: None,
                ..EventMeta::default()
            },
        };
        let decoded: WorkspaceEvent =
            serde_json::from_str(&serde_json::to_string(&ev).unwrap()).unwrap();
        assert_eq!(decoded, ev);
    }
}
