//! Live ReadSet capture, derived claim binding, `Fresh`/`Stale` invalidation, and handoff verification.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::fsutil;

use crate::model::{
    ActorId, BranchId, ContentHash, EpochError, FileKind, OpKind, ReadLookup, ReadSetEntry,
    ReadSources, ReadsetCoverage, RelPath, Result, Seq, SessionId, TrustLevel,
};
use crate::security_gc::redact::redact_str;
use crate::wal_meta::{FormatVersion, MetaDb, ReadsetGap};

/// Canonical handoff bundle format identifier.
pub const HANDOFF_FORMAT_V1: &str = "epochfs-handoff/v1";

/// Maximum allowed byte length for a claim summary.
pub const MAX_CLAIM_SUMMARY_BYTES: usize = 4096;

/// Standard coverage disclaimer attached to claim and handoff verification reports.
pub const COVERAGE_NOTE: &str = "Coverage applies only to controlled-workspace files read through EpochFS by this session; reads outside the mount, bypassed paths (.git/**, ignore rules), and unregistered reasoning are not tracked.";

/// Category of an agent-registered derived claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ClaimKind {
    Summary,
    RiskAnalysis,
    TestResult,
    CodeReview,
}

impl ClaimKind {
    /// Returns the canonical PascalCase string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Summary => "Summary",
            Self::RiskAnalysis => "RiskAnalysis",
            Self::TestResult => "TestResult",
            Self::CodeReview => "CodeReview",
        }
    }
}

impl fmt::Display for ClaimKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ClaimKind {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "summary" => Ok(Self::Summary),
            "riskanalysis" | "risk-analysis" | "risk_analysis" => Ok(Self::RiskAnalysis),
            "testresult" | "test-result" | "test_result" => Ok(Self::TestResult),
            "codereview" | "code-review" | "code_review" => Ok(Self::CodeReview),
            other => Err(EpochError::InvalidArgument(format!(
                "invalid claim kind '{other}': expected Summary, RiskAnalysis, TestResult, or CodeReview"
            ))),
        }
    }
}

/// Freshness state of a claim or readset dependency against the live workspace tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ClaimStatus {
    Fresh,
    Stale,
}

impl ClaimStatus {
    /// Returns the canonical string representation (`"Fresh"` or `"Stale"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fresh => "Fresh",
            Self::Stale => "Stale",
        }
    }
}

impl fmt::Display for ClaimStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ClaimStatus {
    type Err = EpochError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "fresh" => Ok(Self::Fresh),
            "stale" => Ok(Self::Stale),
            other => Err(EpochError::InvalidArgument(format!(
                "invalid claim status '{other}': expected Fresh or Stale"
            ))),
        }
    }
}

/// Reason a bound file dependency became stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StaleCause {
    Modified,
    Deleted,
    NotAFile,
}

impl StaleCause {
    /// Returns the canonical string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Modified => "Modified",
            Self::Deleted => "Deleted",
            Self::NotAFile => "NotAFile",
        }
    }
}

impl fmt::Display for StaleCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Single ReadSet file dependency bound to a claim at registration time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimDependency {
    pub rel_path: RelPath,
    pub bound_hash: ContentHash,
    pub bound_seq: Seq,
}

/// Diagnostic details explaining why a bound dependency is stale and who changed it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaleReason {
    pub path: RelPath,
    pub bound_hash: ContentHash,
    pub current_hash: Option<ContentHash>,
    pub reason: StaleCause,
    pub changed_by: Option<String>,
    pub changed_by_actor: Option<ActorId>,
    pub changed_by_session: Option<SessionId>,
    pub changed_by_tool: Option<String>,
    pub changed_at_seq: Option<Seq>,
    pub op: Option<OpKind>,
    /// The live file holds the bound content again; the dependency stays stale regardless.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub content_reverted: bool,
}

/// Materialized derived claim stored in `meta.db` (`claims` + `claim_deps`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimRecord {
    pub claim_id: u64,
    pub display_id: String,
    pub branch_id: BranchId,
    pub session_id: SessionId,
    pub actor_id: Option<ActorId>,
    pub kind: ClaimKind,
    pub summary: String,
    pub dependencies: Vec<ClaimDependency>,
    pub status: ClaimStatus,
    pub created_seq: Seq,
    pub created_ns: i64,
    pub stale_seq: Option<Seq>,
    pub stale_reasons: Vec<StaleReason>,
}

/// Result of verifying a single claim against the live workspace tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimVerifyReport {
    pub claim_id: u64,
    pub display_id: String,
    pub kind: ClaimKind,
    pub summary: String,
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub status: ClaimStatus,
    pub stored_status: ClaimStatus,
    pub covered_dependencies_count: usize,
    pub stale_reasons: Vec<StaleReason>,
    pub coverage_note: String,
}

/// ReadSet entry paired with its live tree hash and freshness status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadSetStatusEntry {
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub content_hash: ContentHash,
    pub first_seq: Seq,
    pub last_read_ns: i64,
    #[serde(default = "crate::model::default_empty_actor_id")]
    pub actor_id: ActorId,
    #[serde(default)]
    pub last_tool_name: String,
    #[serde(default = "crate::model::default_readset_trust_level")]
    pub trust_level: TrustLevel,
    /// Ways in which this content was read; empty means unknown.
    #[serde(default, skip_serializing_if = "ReadSources::is_unknown_ref")]
    pub sources: ReadSources,
    #[serde(default, skip_serializing_if = "crate::model::is_zero_ns")]
    pub first_read_ns: i64,
    pub current_hash: Option<ContentHash>,
    pub status: ClaimStatus,
}

/// Request parameters for registering a new ReadSet-bound derived claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterClaim {
    pub branch_id: BranchId,
    pub session_id: SessionId,
    pub actor_id: Option<ActorId>,
    pub kind: ClaimKind,
    pub summary: String,
    pub paths: Option<Vec<RelPath>>,
}

/// Filter parameters for listing or verifying claims.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClaimFilter {
    pub branch_id: Option<BranchId>,
    pub session_id: Option<SessionId>,
    pub ids: Vec<u64>,
    pub status: Option<ClaimStatus>,
}

/// Checkpoint metadata embedded inside a [`HandoffBundle`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffCheckpoint {
    pub name: String,
    pub seq: Seq,
    pub tree_root: ContentHash,
}

/// Single fresh ReadSet entry included in a [`HandoffBundle`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffReadSetItem {
    pub rel_path: RelPath,
    pub content_hash: ContentHash,
    pub first_seq: Seq,
}

/// Portable verification bundle exported by a session for cross-agent handoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffBundle {
    pub format: String,
    pub workspace_id: String,
    pub branch_id: BranchId,
    pub session_id: SessionId,
    pub exported_seq: Seq,
    pub exported_ns: i64,
    pub tree_root: ContentHash,
    pub checkpoint: Option<HandoffCheckpoint>,
    pub readset: Vec<HandoffReadSetItem>,
    pub claims: Vec<ClaimRecord>,
    pub excluded_stale_claims: Vec<u64>,
    pub export_warnings: Vec<String>,
    pub coverage_note: String,
    pub bundle_digest: String,
}

/// Request parameters for exporting a [`HandoffBundle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffExportRequest {
    pub workspace_id: String,
    pub branch_id: BranchId,
    pub session_id: SessionId,
    pub checkpoint: Option<String>,
}

/// Overall acceptance verdict for [`verify_handoff`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum HandoffVerdict {
    Accept,
    Reject,
}

/// Read-only verification report produced by [`verify_handoff`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffVerifyReport {
    pub verdict: HandoffVerdict,
    pub status: ClaimStatus,
    pub integrity_ok: bool,
    pub workspace_match: bool,
    pub branch_id: BranchId,
    pub tree_root_match: bool,
    pub bundle_tree_root: ContentHash,
    pub current_tree_root: ContentHash,
    pub checkpoint_present: Option<bool>,
    pub claims: Vec<ClaimVerifyReport>,
    pub readset_changes: Vec<StaleReason>,
    pub covered_dependencies_count: usize,
    pub reject_reasons: Vec<String>,
    pub coverage_note: String,
}

/// Culprit event attribution for a stale dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CulpritInfo {
    pub changed_by: String,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub tool_name: String,
    pub seq: Seq,
    pub op: OpKind,
}

impl CulpritInfo {
    #[must_use]
    pub(crate) fn from_parts(
        actor_id: ActorId,
        session_id: SessionId,
        tool_name: String,
        seq: Seq,
        op: OpKind,
    ) -> Self {
        let changed_by = format!("{actor_id}/{session_id}");
        Self {
            changed_by,
            actor_id,
            session_id,
            tool_name,
            seq,
            op,
        }
    }
}

/// Parses a claim identifier accepting either `"clm-12"` or `"12"`.
pub fn parse_claim_id(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    let digits = trimmed
        .strip_prefix("clm-")
        .or_else(|| trimmed.strip_prefix("CLM-"))
        .unwrap_or(trimmed);
    let id = digits
        .parse::<u64>()
        .map_err(|_| EpochError::InvalidArgument(format!("invalid claim id '{raw}'")))?;
    if id == 0 {
        return Err(EpochError::InvalidArgument(format!(
            "invalid claim id '{raw}': must be >= 1"
        )));
    }
    Ok(id)
}

/// Picks the latest [`ReadSetEntry`] per `rel_path` for `(session, branch)`.
///
/// Selection prefers the largest `last_read_ns`, breaking ties by largest `first_seq`
/// and then `content_hash`.
pub fn latest_readset(
    db: &MetaDb,
    session: &SessionId,
    branch: &BranchId,
) -> Result<Vec<ReadSetEntry>> {
    crate::runtime::flush_live_engines_for_db(db)?;
    let entries = db.list_readset(Some(session), Some(branch))?;
    Ok(collapse_latest_per_path(entries).into_values().collect())
}

/// Computes live freshness status for ReadSet entries on `branch`.
pub fn readset_status(
    db: &MetaDb,
    session: Option<&SessionId>,
    branch: &BranchId,
    all_versions: bool,
) -> Result<Vec<ReadSetStatusEntry>> {
    crate::runtime::flush_live_engines_for_db(db)?;
    let raw_entries = db.list_readset(session, Some(branch))?;
    let selected: Vec<ReadSetEntry> = if all_versions {
        let mut sorted = raw_entries;
        sorted.sort_by(|a, b| {
            (&a.session_id, &a.rel_path, a.last_read_ns, a.first_seq).cmp(&(
                &b.session_id,
                &b.rel_path,
                b.last_read_ns,
                b.first_seq,
            ))
        });
        sorted
    } else {
        collapse_latest_per_session_path(raw_entries)
            .into_values()
            .collect()
    };

    let mut out = Vec::with_capacity(selected.len());
    for entry in selected {
        let live = db.get_tree_entry(&entry.branch_id, &entry.rel_path)?;
        let current_hash = live.as_ref().and_then(|te| te.content_hash);
        let is_fresh = live.as_ref().is_some_and(|te| {
            te.kind == FileKind::File && te.content_hash == Some(entry.content_hash)
        });
        out.push(ReadSetStatusEntry {
            session_id: entry.session_id,
            branch_id: entry.branch_id,
            rel_path: entry.rel_path,
            content_hash: entry.content_hash,
            first_seq: entry.first_seq,
            last_read_ns: entry.last_read_ns,
            actor_id: entry.actor_id,
            last_tool_name: entry.last_tool_name,
            trust_level: entry.trust_level,
            sources: entry.sources,
            first_read_ns: entry.first_read_ns,
            current_hash,
            status: if is_fresh {
                ClaimStatus::Fresh
            } else {
                ClaimStatus::Stale
            },
        });
    }
    Ok(out)
}

/// Read records visible from a branch, including what was read on its ancestors before each fork.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadEvidence {
    /// Each entry keeps the branch it was recorded on in `branch_id`.
    ///
    /// For an ancestor's entry, `last_read_ns` and `sources` may include later reads of the same
    /// content by the same session; only the first read is known to precede the fork.
    pub entries: Vec<ReadSetEntry>,
    /// Lookups carry no time. An ancestor's lookup is included when it was first made at or before
    /// the fork's sequence number.
    pub lookups: Vec<ReadLookup>,
    /// Gaps in the visible part of the history. Inside them a missing record means "unknown".
    pub gaps: Vec<ReadsetGap>,
    /// `Unknown` in v2, which does not track gaps.
    pub coverage: ReadsetCoverage,
}

/// Collects what `session` (or every session) read on `branch` and, before each fork, on its
/// ancestors.
///
/// A session that never read a file has no entry, but the absence proves it only when `coverage` is
/// [`ReadsetCoverage::Complete`]. Two things are outside what this can see: reads that a running
/// daemon in another process has not flushed (send it `FlushReadSets` first), and a crash that has
/// not been recovered yet (its gap is written by the next mount or `fsck`).
pub fn read_evidence(
    db: &MetaDb,
    session: Option<&SessionId>,
    branch: &BranchId,
) -> Result<ReadEvidence> {
    crate::runtime::flush_live_engines_for_db(db)?;
    require_branch(db, branch)?;
    let mut entries = Vec::new();
    let mut lookups = Vec::new();
    let mut gaps = Vec::new();
    for part in db.read_lineage(branch)? {
        entries.extend(
            db.list_readset(session, Some(&part.branch_id))?
                .into_iter()
                .filter(|e| e.first_seq <= part.upper_seq && e.first_read_ns <= part.upper_ns),
        );
        lookups.extend(
            db.list_read_lookups(session, Some(&part.branch_id))?
                .into_iter()
                .filter(|l| l.first_seq <= part.upper_seq),
        );
        gaps.extend(
            db.list_readset_gaps(&part.branch_id)?
                .into_iter()
                .filter(|g| g.start_seq <= part.upper_seq && g.start_ns <= part.upper_ns),
        );
    }
    let coverage = if db.format()? != FormatVersion::V3 {
        ReadsetCoverage::Unknown
    } else if gaps.is_empty() && entries.iter().all(|e| !e.sources.is_unknown()) {
        ReadsetCoverage::Complete
    } else {
        ReadsetCoverage::Incomplete
    };
    Ok(ReadEvidence {
        entries,
        lookups,
        gaps,
        coverage,
    })
}

/// Registers a new claim bound to the session's live ReadSet inside a single `BEGIN IMMEDIATE` transaction.
pub fn register_claim(db: &mut MetaDb, mut req: RegisterClaim) -> Result<ClaimRecord> {
    if req.session_id.as_str().trim().is_empty() {
        return Err(EpochError::InvalidArgument(
            "session_id must not be empty".into(),
        ));
    }
    validate_claim_summary(&req.summary)?;
    req.summary = redact_str(&req.summary);

    let normalized_paths = req
        .paths
        .as_ref()
        .map(|paths| dedup_claim_paths(paths))
        .transpose()?;

    crate::runtime::flush_live_engines_for_db(db)?;
    require_branch(db, &req.branch_id)?;
    db.register_claim_tx(&req, normalized_paths.as_deref(), fsutil::now_unix_ns())
}

/// Live-verifies a single claim by `claim_id`, persisting any `Fresh -> Stale` transition.
pub fn verify_claim(db: &mut MetaDb, claim_id: u64) -> Result<ClaimVerifyReport> {
    let mut reports = verify_claims(
        db,
        &ClaimFilter {
            ids: vec![claim_id],
            ..Default::default()
        },
    )?;
    reports
        .pop()
        .ok_or_else(|| EpochError::NotFound(format!("claim clm-{claim_id} not found")))
}

/// Live-verifies all claims matching `filter`, persisting any `Fresh -> Stale` transitions.
pub fn verify_claims(db: &mut MetaDb, filter: &ClaimFilter) -> Result<Vec<ClaimVerifyReport>> {
    crate::runtime::flush_live_engines_for_db(db)?;
    db.verify_claims_tx(filter)
}

/// Lists stored claims matching `filter` without mutating `meta.db` (safe with [`MetaDb::open_read_only`]).
pub fn list_claims(db: &MetaDb, filter: &ClaimFilter) -> Result<Vec<ClaimRecord>> {
    crate::runtime::flush_live_engines_for_db(db)?;
    db.list_claims_ro(filter)
}

/// Evaluates all matching claims against the current `tree_entries` without mutating `meta.db`,
/// populating live [`StaleReason`] attribution (`culprit_seq`, `actor_id`, `session_id`, `tool_name`)
/// even on read-only connections.
pub fn evaluate_claims_read_only(db: &MetaDb, filter: &ClaimFilter) -> Result<Vec<ClaimRecord>> {
    let raw_claims = list_claims(
        db,
        &ClaimFilter {
            branch_id: filter.branch_id.clone(),
            session_id: filter.session_id.clone(),
            ids: filter.ids.clone(),
            status: None,
        },
    )?;

    let live = db.evaluate_claims_ro(&raw_claims)?;
    let mut out = Vec::with_capacity(raw_claims.len());
    for (mut claim, live_reasons) in raw_claims.into_iter().zip(live) {
        if claim.stale_reasons.is_empty() && !live_reasons.is_empty() {
            claim.status = ClaimStatus::Stale;
            if claim.stale_seq.is_none() {
                claim.stale_seq = live_reasons.iter().filter_map(|r| r.changed_at_seq).max();
            }
            claim.stale_reasons = live_reasons;
        }

        claim.summary = redact_str(&claim.summary);
        for reason in &mut claim.stale_reasons {
            if let Some(ref mut by) = reason.changed_by {
                *by = redact_str(by);
            }
            if let Some(ref mut tool) = reason.changed_by_tool {
                *tool = redact_str(tool);
            }
        }

        if filter.status.is_none_or(|wanted| claim.status == wanted) {
            out.push(claim);
        }
    }
    Ok(out)
}

/// Adds to each stale claim a reason for every other dependency that differs now.
///
/// What is stored with a claim is only what made it stale, not what changed afterwards. The stored
/// reasons stay first, even if their file has its old content again.
pub fn add_later_stale_reasons(db: &MetaDb, claims: &mut [ClaimRecord]) -> Result<()> {
    let unstored: Vec<ClaimRecord> = claims
        .iter()
        .map(|claim| ClaimRecord {
            stale_reasons: Vec::new(),
            ..claim.clone()
        })
        .collect();
    for (claim, live) in claims.iter_mut().zip(db.evaluate_claims_ro(&unstored)?) {
        for mut reason in live {
            if claim.stale_reasons.iter().any(|r| r.path == reason.path) {
                continue;
            }
            for text in [&mut reason.changed_by, &mut reason.changed_by_tool] {
                *text = text.as_deref().map(redact_str);
            }
            claim.stale_reasons.push(reason);
        }
    }
    Ok(())
}

/// Computes the canonical BLAKE3 hex digest of `bundle` with `bundle_digest` set to `""`.
#[must_use]
pub fn compute_bundle_digest(bundle: &HandoffBundle) -> String {
    let mut canonical = bundle.clone();
    canonical.bundle_digest = String::new();
    let encoded =
        serde_json::to_vec(&canonical).expect("HandoffBundle serialization is infallible");
    ContentHash::of(&encoded).to_hex()
}

/// Exports a signed-digest [`HandoffBundle`] for `(req.branch_id, req.session_id)` containing only fresh claims and readset entries.
pub fn export_handoff(db: &mut MetaDb, req: HandoffExportRequest) -> Result<HandoffBundle> {
    if req.session_id.as_str().trim().is_empty() {
        return Err(EpochError::InvalidArgument(
            "session_id must not be empty".into(),
        ));
    }
    crate::runtime::flush_live_engines_for_db(db)?;
    require_branch(db, &req.branch_id)?;
    // Taken before the freshness checks so that a concurrent change cannot slip between them and
    // the sequence from which verification replays history.
    let exported_seq = db.max_seq_for_branch(&req.branch_id)?.unwrap_or(0);
    let checkpoint = if let Some(ref cp_name) = req.checkpoint {
        let cp = db
            .resolve_checkpoint_with_ancestors(&req.branch_id, cp_name)?
            .ok_or_else(|| {
                EpochError::NotFound(format!(
                    "checkpoint '{cp_name}' not found on branch '{}'",
                    req.branch_id
                ))
            })?;
        Some(HandoffCheckpoint {
            name: cp.name,
            seq: cp.seq,
            tree_root: cp.tree_root,
        })
    } else {
        None
    };

    // Re-verify all claims for this session on the branch before exporting.
    let session_filter = ClaimFilter {
        branch_id: Some(req.branch_id.clone()),
        session_id: Some(req.session_id.clone()),
        ids: Vec::new(),
        status: None,
    };
    let _ = verify_claims(db, &session_filter)?;
    let all_claims = list_claims(db, &session_filter)?;

    let mut fresh_claims = Vec::new();
    let mut excluded_stale_claims = Vec::new();
    for claim in all_claims {
        match claim.status {
            ClaimStatus::Fresh => fresh_claims.push(claim),
            ClaimStatus::Stale => excluded_stale_claims.push(claim.claim_id),
        }
    }

    let readset_entries = readset_status(db, Some(&req.session_id), &req.branch_id, false)?;
    let mut fresh_readset = Vec::new();
    let mut export_warnings = Vec::new();
    for entry in readset_entries {
        if entry.status == ClaimStatus::Fresh {
            fresh_readset.push(HandoffReadSetItem {
                rel_path: entry.rel_path,
                content_hash: entry.content_hash,
                first_seq: entry.first_seq,
            });
        } else {
            let current_desc = entry
                .current_hash
                .map_or_else(|| "missing".to_string(), |h| h.to_hex());
            export_warnings.push(format!(
                "excluded stale readset entry '{}' (bound {}, current {})",
                entry.rel_path, entry.content_hash, current_desc
            ));
        }
    }

    let tree_root = db.compute_tree_root(&req.branch_id)?;

    let mut bundle = HandoffBundle {
        format: HANDOFF_FORMAT_V1.to_string(),
        workspace_id: req.workspace_id,
        branch_id: req.branch_id,
        session_id: req.session_id,
        exported_seq,
        exported_ns: fsutil::now_unix_ns(),
        tree_root,
        checkpoint,
        readset: fresh_readset,
        claims: fresh_claims,
        excluded_stale_claims,
        export_warnings,
        coverage_note: COVERAGE_NOTE.to_string(),
        bundle_digest: String::new(),
    };
    for claim in &mut bundle.claims {
        claim.summary = redact_str(&claim.summary);
        for reason in &mut claim.stale_reasons {
            if let Some(ref mut by) = reason.changed_by {
                *by = redact_str(by);
            }
            if let Some(ref mut tool) = reason.changed_by_tool {
                *tool = redact_str(tool);
            }
        }
    }
    for warn in &mut bundle.export_warnings {
        *warn = redact_str(warn);
    }
    bundle.coverage_note = redact_str(&bundle.coverage_note);
    bundle.bundle_digest = compute_bundle_digest(&bundle);
    Ok(bundle)
}

/// Fails with [`EpochError::NotFound`] unless `branch` exists in the workspace.
pub fn require_branch(db: &MetaDb, branch: &BranchId) -> Result<()> {
    if db.get_branch(branch)?.is_none() {
        return Err(EpochError::NotFound(format!(
            "branch '{branch}' does not exist"
        )));
    }
    Ok(())
}

/// Verifies a [`HandoffBundle`] read-only against `db` without mutating `meta.db`.
///
/// Dependencies follow the same rule as [`verify_claims`]: a file changed after the binding was
/// confirmed is stale even if its content was changed back. An unknown `branch_override` is an
/// error; a bundle whose own branch is unknown here is rejected.
pub fn verify_handoff(
    db: &MetaDb,
    bundle: &HandoffBundle,
    branch_override: Option<&BranchId>,
    current_workspace_id: &str,
    strict_tree: bool,
) -> Result<HandoffVerifyReport> {
    crate::runtime::flush_live_engines_for_db(db)?;
    let effective_branch = branch_override
        .cloned()
        .unwrap_or_else(|| bundle.branch_id.clone());

    let mut reject_reasons = Vec::new();
    if branch_override.is_some() {
        require_branch(db, &effective_branch)?;
    } else if db.get_branch(&effective_branch)?.is_none() {
        reject_reasons.push(format!("branch '{effective_branch}' does not exist"));
    }

    let format_ok = bundle.format == HANDOFF_FORMAT_V1;
    if !format_ok {
        reject_reasons.push(format!("unsupported bundle format '{}'", bundle.format));
    }
    let digest_ok = bundle.bundle_digest == compute_bundle_digest(bundle);
    if !digest_ok {
        reject_reasons.push("bundle_digest mismatch (bundle tampered or corrupted)".to_string());
    }
    let integrity_ok = format_ok && digest_ok;

    let workspace_match = bundle.workspace_id == current_workspace_id;
    if !workspace_match {
        reject_reasons.push(format!(
            "workspace mismatch: bundle '{}' != current '{}'",
            bundle.workspace_id, current_workspace_id
        ));
    }

    let current_tree_root = db.compute_tree_root(&effective_branch)?;
    let tree_root_match = bundle.tree_root == current_tree_root;
    if strict_tree && !tree_root_match {
        reject_reasons.push(format!(
            "tree_root mismatch under strict mode: bundle {} != current {}",
            bundle.tree_root, current_tree_root
        ));
    }

    let checkpoint_present = if let Some(ref cp) = bundle.checkpoint {
        let present = db
            .resolve_checkpoint_with_ancestors(&effective_branch, &cp.name)?
            .is_some_and(|rec| rec.seq == cp.seq && rec.tree_root == cp.tree_root);
        Some(present)
    } else {
        None
    };

    // A claim is confirmed at creation, a ReadSet entry at export.
    let mut groups: Vec<(Seq, Vec<ClaimDependency>)> = bundle
        .claims
        .iter()
        .map(|c| (c.created_seq, c.dependencies.clone()))
        .collect();
    let readset_deps = bundle.readset.iter().map(|item| ClaimDependency {
        rel_path: item.rel_path.clone(),
        bound_hash: item.content_hash,
        bound_seq: item.first_seq,
    });
    groups.push((bundle.exported_seq, readset_deps.collect()));
    let mut checked = db.check_bound_deps(&effective_branch, &bundle.branch_id, &groups)?;
    let readset_changes = checked.pop().unwrap_or_default();
    let stored_stale = if workspace_match && effective_branch == bundle.branch_id {
        stored_stale_claims(db, bundle)?
    } else {
        BTreeMap::new()
    };

    let mut covered_paths: BTreeSet<RelPath> = BTreeSet::new();
    let mut claim_reports = Vec::with_capacity(bundle.claims.len());
    for (claim, mut stale_reasons) in bundle.claims.iter().zip(checked) {
        covered_paths.extend(claim.dependencies.iter().map(|d| d.rel_path.clone()));
        let stored = stored_stale.get(&claim.claim_id);
        if stale_reasons.is_empty()
            && let Some(reasons) = stored
        {
            stale_reasons.clone_from(reasons);
        }

        let live_stale = stored.is_some() || !stale_reasons.is_empty();
        let bundled_stale = claim.status == ClaimStatus::Stale;
        if live_stale {
            reject_reasons.push(format!(
                "claim {} has {} stale dependency(s){}",
                claim.display_id,
                stale_reasons.len(),
                reverted_suffix(stale_reasons.iter().all(|r| r.content_reverted))
            ));
        } else if bundled_stale {
            stale_reasons.clone_from(&claim.stale_reasons);
            reject_reasons.push(format!(
                "claim {} was already marked Stale in bundle",
                claim.display_id
            ));
        }

        let status = if live_stale || bundled_stale {
            ClaimStatus::Stale
        } else {
            ClaimStatus::Fresh
        };

        claim_reports.push(ClaimVerifyReport {
            claim_id: claim.claim_id,
            display_id: claim.display_id.clone(),
            kind: claim.kind,
            summary: claim.summary.clone(),
            session_id: claim.session_id.clone(),
            branch_id: claim.branch_id.clone(),
            status,
            stored_status: claim.status,
            covered_dependencies_count: claim.dependencies.len(),
            stale_reasons,
            coverage_note: COVERAGE_NOTE.to_string(),
        });
    }

    covered_paths.extend(bundle.readset.iter().map(|item| item.rel_path.clone()));
    for reason in &readset_changes {
        reject_reasons.push(format!(
            "readset entry '{}' changed ({}){}",
            reason.path,
            reason.reason,
            reverted_suffix(reason.content_reverted)
        ));
    }

    let verdict = if reject_reasons.is_empty() {
        HandoffVerdict::Accept
    } else {
        HandoffVerdict::Reject
    };
    let status = match verdict {
        HandoffVerdict::Accept => ClaimStatus::Fresh,
        HandoffVerdict::Reject => ClaimStatus::Stale,
    };

    Ok(HandoffVerifyReport {
        verdict,
        status,
        integrity_ok,
        workspace_match,
        branch_id: effective_branch,
        tree_root_match,
        bundle_tree_root: bundle.tree_root,
        current_tree_root,
        checkpoint_present,
        claims: claim_reports,
        readset_changes,
        covered_dependencies_count: covered_paths.len(),
        reject_reasons,
        coverage_note: COVERAGE_NOTE.to_string(),
    })
}

fn reverted_suffix(reverted: bool) -> &'static str {
    if reverted {
        "; content was changed back since"
    } else {
        ""
    }
}

/// Returns the stored stale reasons of bundled claims this workspace already knows to be stale,
/// so that handoff verification never contradicts the sticky claim status.
fn stored_stale_claims(
    db: &MetaDb,
    bundle: &HandoffBundle,
) -> Result<BTreeMap<u64, Vec<StaleReason>>> {
    if bundle.claims.is_empty() {
        return Ok(BTreeMap::new());
    }
    let stored = db.list_claims_ro(&ClaimFilter {
        branch_id: Some(bundle.branch_id.clone()),
        session_id: None,
        ids: bundle.claims.iter().map(|c| c.claim_id).collect(),
        status: Some(ClaimStatus::Stale),
    })?;
    Ok(stored
        .into_iter()
        .filter(|s| {
            bundle.claims.iter().any(|c| {
                c.claim_id == s.claim_id
                    && c.session_id == s.session_id
                    && c.created_ns == s.created_ns
            })
        })
        .map(|s| (s.claim_id, s.stale_reasons))
        .collect())
}

pub(crate) fn build_stale_reason(
    path: RelPath,
    bound_hash: ContentHash,
    current_hash: Option<ContentHash>,
    reason: StaleCause,
    culprit: Option<CulpritInfo>,
) -> StaleReason {
    match culprit {
        Some(c) => StaleReason {
            path,
            bound_hash,
            current_hash,
            reason,
            changed_by: Some(c.changed_by),
            changed_by_actor: Some(c.actor_id),
            changed_by_session: Some(c.session_id),
            changed_by_tool: Some(c.tool_name),
            changed_at_seq: Some(c.seq),
            op: Some(c.op),
            content_reverted: false,
        },
        None => StaleReason {
            path,
            bound_hash,
            current_hash,
            reason,
            changed_by: None,
            changed_by_actor: None,
            changed_by_session: None,
            changed_by_tool: None,
            changed_at_seq: None,
            op: None,
            content_reverted: false,
        },
    }
}

pub(crate) fn validate_claim_summary(summary: &str) -> Result<()> {
    if summary.is_empty() || summary.len() > MAX_CLAIM_SUMMARY_BYTES {
        return Err(EpochError::InvalidArgument(format!(
            "claim summary must be 1..={MAX_CLAIM_SUMMARY_BYTES} bytes, got {}",
            summary.len()
        )));
    }
    if summary
        .chars()
        .any(|c| c.is_control() && c != '\n' && c != '\t')
    {
        return Err(EpochError::InvalidArgument(
            "claim summary must not contain control characters other than '\\n' and '\\t'".into(),
        ));
    }
    Ok(())
}

fn dedup_claim_paths(paths: &[RelPath]) -> Result<Vec<RelPath>> {
    let mut seen = HashSet::with_capacity(paths.len());
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        if p.is_root() {
            return Err(EpochError::InvalidArgument(
                "claim dependency path must not be workspace root".into(),
            ));
        }
        if seen.insert(p.clone()) {
            out.push(p.clone());
        }
    }
    if out.is_empty() {
        return Err(EpochError::InvalidArgument(
            "claim paths must not be empty".into(),
        ));
    }
    Ok(out)
}

pub(crate) fn collapse_latest_per_path(
    entries: Vec<ReadSetEntry>,
) -> BTreeMap<RelPath, ReadSetEntry> {
    let mut by_path: BTreeMap<RelPath, ReadSetEntry> = BTreeMap::new();
    for entry in entries {
        match by_path.get_mut(&entry.rel_path) {
            Some(existing) if is_newer_read(&entry, existing) => *existing = entry,
            Some(_) => {}
            None => {
                by_path.insert(entry.rel_path.clone(), entry);
            }
        }
    }
    by_path
}

fn collapse_latest_per_session_path(
    entries: Vec<ReadSetEntry>,
) -> BTreeMap<(SessionId, RelPath), ReadSetEntry> {
    let mut by_key: BTreeMap<(SessionId, RelPath), ReadSetEntry> = BTreeMap::new();
    for entry in entries {
        let key = (entry.session_id.clone(), entry.rel_path.clone());
        match by_key.get_mut(&key) {
            Some(existing) if is_newer_read(&entry, existing) => *existing = entry,
            Some(_) => {}
            None => {
                by_key.insert(key, entry);
            }
        }
    }
    by_key
}

fn is_newer_read(candidate: &ReadSetEntry, existing: &ReadSetEntry) -> bool {
    (
        candidate.last_read_ns,
        candidate.first_seq,
        candidate.content_hash,
    ) > (
        existing.last_read_ns,
        existing.first_seq,
        existing.content_hash,
    )
}
