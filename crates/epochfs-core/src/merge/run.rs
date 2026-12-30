//! The whole merge as one operation: plan, store, test, commit, and start over if a branch moved.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::cas::{CasConfig, CasStore};
use crate::coalesce::PathRouter;
use crate::model::{
    ActorId, EpochError, MergeEventMeta, MergeResolution, MergeTestResult, OpKind, ReadsetCoverage,
    RelPath, Result, Seq, SessionId, ToolContext,
};
use crate::security_gc::redact::redact_str;
use crate::version::HistoryFilterExt;
use crate::wal_meta::MetaDb;

use super::alerts::NameAlert;
use super::commit::{CommitOutcome, PreparedMerge};
use super::evidence::StaleRead;
use super::lineage::Version;
use super::plan::{MergePlan, MergeRequest, Planned, Refusal, Stored, check_branches, plan_merge};
use super::text::{Labels, OnOverlap, merge_text};
use super::tree::{Conflict, ConflictKind, Content, Entry, Notice};
use super::trial::{Ended, Scratch, TestSpec, run_test};

/// How often a merge is worked out before giving up on a target that keeps changing.
const MAX_ATTEMPTS: usize = 3;
/// Limits for [`MergeReport::conflict_texts`], per file and altogether.
const MAX_CONFLICT_TEXT_BYTES: usize = 64 * 1024;
const MAX_CONFLICT_TEXTS_BYTES: usize = 256 * 1024;

/// What [`Branches::settle`] found out.
#[derive(Debug, Clone)]
pub struct Settled {
    /// Why the source cannot be merged now, if so.
    pub refusal: Option<Refusal>,
    /// Whether the target ignores build directories and the like.
    pub bypass_enabled: bool,
}

/// The two branches, as far as a merge has to act on them. A mounted branch is reached through its
/// daemon.
pub trait Branches {
    /// Brings everything that was written to either branch into its history, including changes made
    /// while it was not mounted.
    fn settle(&mut self) -> Result<Settled>;

    /// Runs [`commit_merge`](super::commit::commit_merge) wherever the target's lock is held.
    /// Another process can get `merge` with [`PreparedMerge::load`].
    fn commit(&mut self, merge: &PreparedMerge) -> Result<CommitOutcome>;
}

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub request: MergeRequest,
    pub test: Option<TestSpec>,
    pub require_test: bool,
    pub dry_run: bool,
    /// Directory for the versions of conflicting files. Must be new or empty.
    pub write_conflicts: Option<PathBuf>,
    /// Fill in [`MergeReport::conflict_texts`].
    pub conflict_texts: bool,
    /// [`MergeReport::plan_token`] of the plan that the user has agreed to. Any other plan is
    /// refused.
    pub expected_plan: Option<String>,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub tool: ToolContext,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeStatus {
    Merged,
    UpToDate,
    /// Only for a dry run: the merge would go through. Nothing was merged.
    Ready,
    Conflict,
    TestFailed,
    Refused,
    /// The target kept changing while the merge was checked.
    TargetBusy,
}

impl MergeStatus {
    /// Whether the caller got what was asked for.
    #[must_use]
    pub const fn is_success(self) -> bool {
        matches!(self, Self::Merged | Self::UpToDate | Self::Ready)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TestReport {
    pub command: String,
    pub passed: bool,
    /// `None` if the test was killed or ran out of time.
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    /// The copy that the test ran on. Only kept after a failure, until the next merge.
    pub copy: Option<PathBuf>,
}

/// A file with conflicts, as text with conflict markers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConflictText {
    pub path: RelPath,
    /// Secrets are masked, so this is for reading only and must not be written back.
    pub text: String,
    pub truncated: bool,
}

/// Everything there is to say about a merge. All front ends show this.
#[derive(Debug, Clone, Serialize)]
pub struct MergeReport {
    /// The only field that tells whether anything was merged.
    pub status: MergeStatus,
    /// Identifies what was checked. Only for `ready` and `merged`; see
    /// [`RunOptions::expected_plan`].
    pub plan_token: Option<String>,
    pub source: Version,
    pub target: Version,
    pub base: Option<Version>,
    /// The new event, if merged.
    pub merge_seq: Option<Seq>,
    pub refusal: Option<Refusal>,
    pub conflicts: Vec<Conflict>,
    /// Where `--write-conflicts` has put the versions of the conflicting files.
    pub conflict_files: Option<PathBuf>,
    /// Text conflicts, if [`RunOptions::conflict_texts`] asked for them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub conflict_texts: Vec<ConflictText>,
    pub changed_paths: Vec<RelPath>,
    pub text_merged: Vec<RelPath>,
    pub resolved: Vec<MergeResolution>,
    pub notices: Vec<Notice>,
    pub reintroduced: Vec<RelPath>,
    pub not_brought_back: Vec<RelPath>,
    pub kept_dirs: Vec<RelPath>,
    /// Names that one side removed and new code of the other side uses. These do not block.
    pub alerts: Vec<NameAlert>,
    /// Changed code that could not be checked for removed names.
    pub alerts_not_checked: Vec<RelPath>,
    /// Always `false`: no check here notices that a function kept its name but behaves differently.
    pub checks_behavior: bool,
    pub stale_reads: Vec<StaleRead>,
    /// Unless `complete`, a missing entry in `stale_reads` does not mean that nobody read the file.
    pub readset_coverage: ReadsetCoverage,
    /// `None` means that no test was run.
    pub test: Option<TestReport>,
    /// Revision to restore the target to in order to undo the merge.
    pub undo_revision: Option<String>,
    pub attempts: usize,
}

impl MergeReport {
    const fn new(status: MergeStatus, source: Version, target: Version) -> Self {
        Self {
            status,
            plan_token: None,
            source,
            target,
            base: None,
            merge_seq: None,
            refusal: None,
            conflicts: Vec::new(),
            conflict_files: None,
            conflict_texts: Vec::new(),
            changed_paths: Vec::new(),
            text_merged: Vec::new(),
            resolved: Vec::new(),
            notices: Vec::new(),
            reintroduced: Vec::new(),
            not_brought_back: Vec::new(),
            kept_dirs: Vec::new(),
            alerts: Vec::new(),
            alerts_not_checked: Vec::new(),
            checks_behavior: false,
            stale_reads: Vec::new(),
            readset_coverage: ReadsetCoverage::Unknown,
            test: None,
            undo_revision: None,
            attempts: 1,
        }
    }

    fn refused(request: &MergeRequest, refusal: Refusal) -> Self {
        let unknown = |branch: &crate::model::BranchId| Version {
            branch: branch.clone(),
            seq: 0,
        };
        let (source, target) = (unknown(&request.source), unknown(&request.target));
        Self {
            refusal: Some(refusal),
            ..Self::new(MergeStatus::Refused, source, target)
        }
    }

    fn of_plan(status: MergeStatus, plan: &MergePlan) -> Self {
        let outcome = &plan.outcome;
        let changed = outcome.deltas.iter().map(|d| d.rel_path.clone());
        Self {
            base: Some(plan.base.clone()),
            conflicts: outcome.conflicts.clone(),
            changed_paths: changed.collect(),
            text_merged: outcome.text_merged.clone(),
            resolved: outcome.resolved.clone(),
            notices: outcome.notices.clone(),
            reintroduced: plan.reintroduced.clone(),
            not_brought_back: plan.not_brought_back.clone(),
            kept_dirs: plan.kept_dirs.clone(),
            alerts: plan.alerts.alerts.clone(),
            alerts_not_checked: plan.alerts.not_checked.clone(),
            stale_reads: plan.stale_reads.clone(),
            readset_coverage: plan.readset_coverage,
            ..Self::new(status, plan.source.clone(), plan.target.clone())
        }
    }
}

/// Merges `options.request.source` into its target, whose work directory is `work_dir`.
///
/// `Ok` with a status other than `merged` guarantees that the target was not changed. So does an
/// error, except where its message says that the outcome is not known.
pub fn run_merge(
    state_dir: &Path,
    work_dir: &Path,
    options: &RunOptions,
    branches: &mut dyn Branches,
) -> Result<MergeReport> {
    let mut request = options.request.clone();
    if let Some(dir) = &options.write_conflicts {
        check_conflict_dir(dir)?;
    }
    {
        let db = open_db(state_dir)?;
        if db.format()? != crate::wal_meta::FormatVersion::V3 {
            return Ok(MergeReport::refused(&request, Refusal::NeedsV3));
        }
        check_branches(&db, &request)?;
    }
    if options.require_test && options.test.is_none() {
        return Ok(MergeReport::refused(&request, Refusal::TestRequired));
    }
    let merge_id = new_merge_id()?;
    let mut scratch = Scratch::create(state_dir, &merge_id)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    let mut test: Option<(MergeTestResult, TestReport)> = None;
    let mut busy = None;

    for attempt in 1..=MAX_ATTEMPTS {
        let settled = branches.settle()?;
        if let Some(refusal) = settled.refusal {
            return Ok(MergeReport::refused(&request, refusal));
        }
        request.options.bypass_enabled = settled.bypass_enabled;
        let router = PathRouter::load_with_bypass(work_dir, request.options.bypass_enabled)?;
        let db = open_db(state_dir)?;
        // One read transaction, so that all queries see the same state.
        db.conn().execute_batch("BEGIN")?;
        if attempt == 1 {
            bind_resolutions(&db, &cas, work_dir, &router, &mut request)?;
        }
        let plan = match plan_merge(&db, &cas, work_dir, &router, &request)? {
            Planned::Refused(refusal) => return Ok(MergeReport::refused(&request, refusal)),
            Planned::UpToDate { source, target } => {
                return Ok(MergeReport {
                    attempts: attempt,
                    ..MergeReport::new(MergeStatus::UpToDate, source, target)
                });
            }
            Planned::Ready(plan) => plan,
        };
        let token = plan.token()?;
        // Checked on every attempt: a later one works out a plan that nobody has agreed to.
        if options
            .expected_plan
            .as_ref()
            .is_some_and(|expected| *expected != token)
        {
            return Ok(MergeReport {
                refusal: Some(Refusal::PlanChanged),
                attempts: attempt,
                ..MergeReport::new(MergeStatus::Refused, plan.source, plan.target)
            });
        }
        if !plan.outcome.conflicts.is_empty() {
            let conflict_texts = if options.conflict_texts {
                conflict_texts(&plan, &Stored { cas: &cas, db: &db })
            } else {
                Vec::new()
            };
            if let Some(dir) = &options.write_conflicts {
                write_conflicts(dir, &plan, &Stored { cas: &cas, db: &db })?;
            }
            return Ok(MergeReport {
                conflict_files: options.write_conflicts.clone(),
                conflict_texts,
                attempts: attempt,
                ..MergeReport::of_plan(MergeStatus::Conflict, &plan)
            });
        }
        // The snapshot must not hold back SQLite while the test runs.
        drop(db);

        store_contents(&cas, &plan)?;
        crate::failpoint::hit(crate::failpoint::MERGE_AFTER_STORE);
        if let Some(spec) = &options.test
            && test
                .as_ref()
                .is_none_or(|(run, _)| run.tree_root != plan.result_root)
        {
            let (result, report) = match test_plan(&mut scratch, spec, &plan, &cas, work_dir)? {
                Ok(passed) => passed,
                Err(report) => {
                    return Ok(MergeReport {
                        test: Some(report),
                        attempts: attempt,
                        ..MergeReport::of_plan(MergeStatus::TestFailed, &plan)
                    });
                }
            };
            test = Some((result, report));
        }
        let report = MergeReport {
            plan_token: Some(token),
            test: test.as_ref().map(|(_, report)| report.clone()),
            attempts: attempt,
            ..MergeReport::of_plan(MergeStatus::Ready, &plan)
        };
        if options.dry_run {
            return Ok(report);
        }

        // gc may have run during the test and does not know about these yet.
        store_contents(&cas, &plan)?;
        let prepared = PreparedMerge {
            target: request.target.clone(),
            actor_id: options.actor_id.clone(),
            session_id: options.session_id.clone(),
            tool: options.tool.clone(),
            meta: MergeEventMeta {
                test: test.as_ref().map(|(result, _)| result.clone()),
                ..plan.event_meta(&merge_id)
            },
        };
        prepared.save(state_dir)?;
        let outcome = match branches.commit(&prepared) {
            Ok(outcome) => outcome,
            // For example, the daemon took longer than the caller was willing to wait.
            Err(err) => match recorded_merge(state_dir, &prepared)? {
                Some(seq) => CommitOutcome::Committed { seq },
                None => return Err(err),
            },
        };
        match outcome {
            CommitOutcome::Committed { seq } => {
                return Ok(MergeReport {
                    status: MergeStatus::Merged,
                    merge_seq: Some(seq),
                    undo_revision: Some(format!("@seq:{}", plan.target.seq)),
                    ..report
                });
            }
            CommitOutcome::Refused { reason } => {
                return Ok(MergeReport {
                    status: MergeStatus::Refused,
                    plan_token: None,
                    refusal: Some(Refusal::TargetNotReady { reason }),
                    ..report
                });
            }
            CommitOutcome::Outdated { .. } => {
                busy = Some(MergeReport {
                    status: MergeStatus::TargetBusy,
                    plan_token: None,
                    ..report
                });
            }
        }
    }
    busy.ok_or_else(|| EpochError::Storage("merge made no attempt".into()))
}

fn open_db(state_dir: &Path) -> Result<MetaDb> {
    MetaDb::open_read_only(state_dir.join("meta.db"))
}

fn new_merge_id() -> Result<String> {
    let mut bytes = [0u8; 8];
    if !crate::attribution::fill_os_random_bytes(&mut bytes) {
        return Err(EpochError::Platform(
            "the system provides no random numbers".into(),
        ));
    }
    Ok(format!("{:016x}", u64::from_be_bytes(bytes)))
}

/// Ties each decision to the versions that are there now, so that a retry does not apply it to
/// versions that the user has not seen.
fn bind_resolutions(
    db: &MetaDb,
    cas: &CasStore,
    work_dir: &Path,
    router: &PathRouter,
    request: &mut MergeRequest,
) -> Result<()> {
    if request
        .options
        .resolutions
        .values()
        .all(|r| r.token.is_some())
    {
        return Ok(());
    }
    let mut undecided = request.clone();
    undecided.options.resolutions.clear();
    if let Planned::Ready(plan) = plan_merge(db, cas, work_dir, router, &undecided)? {
        for conflict in &plan.outcome.conflicts {
            if let Some(resolution) = request.options.resolutions.get_mut(&conflict.path) {
                resolution
                    .token
                    .get_or_insert_with(|| conflict.token.clone());
            }
        }
    }
    Ok(())
}

fn store_contents(cas: &CasStore, plan: &MergePlan) -> Result<()> {
    for (hash, data) in &plan.outcome.new_contents {
        cas.put_bytes(data)?;
        if !cas.contains(hash) {
            return Err(EpochError::InvalidArgument(format!(
                "a merged file of {} bytes is above the size limit for stored content",
                data.len()
            )));
        }
    }
    Ok(())
}

type Tested = std::result::Result<(MergeTestResult, TestReport), TestReport>;

fn test_plan(
    scratch: &mut Scratch,
    spec: &TestSpec,
    plan: &MergePlan,
    cas: &CasStore,
    work_dir: &Path,
) -> Result<Tested> {
    let ended = run_test(scratch, spec, &plan.outcome.result, cas, work_dir)?;
    let command = redact_str(&spec.command);
    let passed = ended == Ended::Exited(0);
    let report = TestReport {
        command: command.clone(),
        passed,
        exit_code: match ended {
            Ended::Exited(code) => Some(code),
            Ended::Signal | Ended::TimedOut => None,
        },
        timed_out: ended == Ended::TimedOut,
        copy: (!passed).then(|| scratch.keep_copy()),
    };
    if !passed {
        return Ok(Err(report));
    }
    let result = MergeTestResult {
        command,
        exit_code: 0,
        tree_root: plan.result_root,
    };
    Ok(Ok((result, report)))
}

/// The event of `merge`, if it is in the history after all.
fn recorded_merge(state_dir: &Path, merge: &PreparedMerge) -> Result<Option<Seq>> {
    let events = open_db(state_dir)?.query_history_ext(&HistoryFilterExt {
        branch: Some(merge.target.as_str().to_owned()),
        op: Some(OpKind::Merge),
        since_seq: Some(merge.meta.target_seq + 1),
        limit: usize::MAX,
        ..HistoryFilterExt::default()
    })?;
    let same = |id: &str| id == merge.meta.merge_id;
    Ok(events
        .iter()
        .find(|ev| ev.meta.merge.as_ref().is_some_and(|m| same(&m.merge_id)))
        .map(|ev| ev.seq))
}

fn check_conflict_dir(dir: &Path) -> Result<()> {
    match fs::read_dir(dir) {
        Ok(mut entries) => match entries.next() {
            None => Ok(()),
            Some(_) => Err(EpochError::InvalidArgument(format!(
                "'{}' is not empty; conflicting files are only written to a new or empty directory",
                dir.display()
            ))),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(EpochError::Io(e)),
    }
}

fn read_entry(content: &dyn Content, entry: &Option<Entry>) -> Option<Vec<u8>> {
    content.read(&entry.as_ref()?.item.content_hash?).ok()
}

/// Both versions in one text, with conflict markers.
fn marked_text(plan: &MergePlan, base: &[u8], source: &[u8], target: &[u8]) -> Vec<u8> {
    let labels = Labels {
        source: plan.source.branch.as_str(),
        target: plan.target.branch.as_str(),
    };
    merge_text(base, source, target, OnOverlap::Conflict, labels).merged
}

fn conflict_texts(plan: &MergePlan, content: &dyn Content) -> Vec<ConflictText> {
    let mut budget = MAX_CONFLICT_TEXTS_BYTES;
    let mut out = Vec::new();
    for conflict in &plan.outcome.conflicts {
        if budget == 0 {
            break;
        }
        if !matches!(conflict.kind, ConflictKind::Text { .. }) {
            continue;
        }
        let read = |entry| read_entry(content, entry);
        let (Some(source), Some(target)) = (read(&conflict.source), read(&conflict.target)) else {
            continue;
        };
        let base = read(&conflict.base).unwrap_or_default();
        let marked = marked_text(plan, &base, &source, &target);
        // Masked before it is cut, so that the cut cannot leave half a secret that is not
        // recognized any more.
        let mut text = redact_str(&String::from_utf8_lossy(&marked));
        let end = text.floor_char_boundary(MAX_CONFLICT_TEXT_BYTES.min(budget));
        let truncated = end < text.len();
        text.truncate(end);
        budget -= end;
        out.push(ConflictText {
            path: conflict.path.clone(),
            text,
            truncated,
        });
    }
    out
}

/// Writes `<dir>/<path>/{base,source,target}` and, for text, `merged` with conflict markers.
fn write_conflicts(dir: &Path, plan: &MergePlan, content: &dyn Content) -> Result<()> {
    let mut done = BTreeSet::new();
    for conflict in &plan.outcome.conflicts {
        if !done.insert(&conflict.path) {
            continue;
        }
        let at = dir.join(conflict.path.as_str());
        fs::create_dir_all(&at)?;
        let read = |entry| read_entry(content, entry);
        let versions = [
            ("base", read(&conflict.base)),
            ("source", read(&conflict.source)),
            ("target", read(&conflict.target)),
        ];
        for (name, data) in &versions {
            if let Some(data) = data {
                fs::write(at.join(name), data)?;
            }
        }
        if let (ConflictKind::Text { .. }, [(_, base), (_, Some(source)), (_, Some(target))]) =
            (&conflict.kind, &versions)
        {
            let base = base.as_deref().unwrap_or_default();
            fs::write(at.join("merged"), marked_text(plan, base, source, target))?;
        }
    }
    Ok(())
}
