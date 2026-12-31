//! Durable WAL -> SQLite journal pipeline with crash replay on open.

#[cfg(unix)]
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(unix)]
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::cas::{CasStore, DEFAULT_LARGE_FILE_THRESHOLD};
use crate::coalesce::PathRouter;
use crate::failpoint;
use crate::fsutil;
use crate::model::{
    BranchId, ContentHash, EpochError, JournalLockStats, LOCK_CONTENTION_THRESHOLD_NS, OpKind,
    RelPath, Result, Seq, TxId, WorkspaceEvent,
};
use crate::runtime::validate_ws_id;
use crate::version::seed_workspace_baseline;
use crate::wal_meta::frame::{
    FrameKind, MAX_LOGICAL_PAYLOAD_LEN, MAX_PAYLOAD_LEN, ScanReport, TailState, WalWatermarkCursor,
    WalWriter, decode_event, encode_event, push_payload,
};
use crate::wal_meta::migrate::settle;
use crate::wal_meta::recovery::touch_needs_sync;
use crate::wal_meta::segment::{
    LogChange, LogLayout, LogScan, SEGMENT_ROTATE_LEN, SegmentedLog, interrupted_error, scan_log,
    v2_log_path,
};
use crate::wal_meta::snapshot::{SnapshotJob, SnapshotLock, SnapshotReport, meta_db_or_rebuild};
use crate::wal_meta::sqlite::{FormatVersion, MetaDb, mark_unstored, newer_version_error};

const DIR_MODE: u32 = 0o700;
/// How long `gc` and `purge` wait for a snapshot that another process is taking.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(60);
/// Finished segments smaller than this do not cause a snapshot while mounted.
const BACKGROUND_SNAPSHOT_MIN: u64 = 32 * 1024 * 1024;
#[cfg(unix)]
const LOCK_FILE_MODE: u32 = 0o600;
const LOCK_CONFLICT_MSG: &str =
    "workspace state dir is locked by another epochfs process (already mounted?)";

/// Lock-free atomic accumulator tracking `Journal` mutex and `commit.lock` wait times.
#[derive(Debug, Default)]
pub struct JournalLockMetrics {
    pub acquire_count: AtomicU64,
    /// Number of lock acquisitions whose wait exceeded [`LOCK_CONTENTION_THRESHOLD_NS`] (`10 µs`).
    pub contended_count: AtomicU64,
    pub wait_ns_total: AtomicU64,
    pub wait_ns_max: AtomicU64,
}

impl JournalLockMetrics {
    /// Creates a zeroed [`JournalLockMetrics`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            acquire_count: AtomicU64::new(0),
            contended_count: AtomicU64::new(0),
            wait_ns_total: AtomicU64::new(0),
            wait_ns_max: AtomicU64::new(0),
        }
    }

    /// Records a single lock acquisition wait duration.
    pub fn record_wait(&self, elapsed: Duration) {
        let wait_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.record_wait_ns(wait_ns);
    }

    /// Records a single lock acquisition wait duration in nanoseconds.
    pub fn record_wait_ns(&self, wait_ns: u64) {
        self.acquire_count.fetch_add(1, Ordering::Relaxed);
        if wait_ns > LOCK_CONTENTION_THRESHOLD_NS {
            self.contended_count.fetch_add(1, Ordering::Relaxed);
        }
        self.wait_ns_total.fetch_add(wait_ns, Ordering::Relaxed);
        self.wait_ns_max.fetch_max(wait_ns, Ordering::Relaxed);
    }

    /// Captures a point-in-time [`JournalLockStats`] snapshot with microsecond and millisecond stats.
    #[must_use]
    pub fn snapshot(&self) -> JournalLockStats {
        let acquire_count = self.acquire_count.load(Ordering::Relaxed);
        let contended_count = self.contended_count.load(Ordering::Relaxed);
        let wait_ns_total = self.wait_ns_total.load(Ordering::Relaxed);
        let wait_ns_max = self.wait_ns_max.load(Ordering::Relaxed);
        JournalLockStats::from_raw(acquire_count, contended_count, wait_ns_total, wait_ns_max)
    }
}

/// Summary produced when opening a [`Journal`] and replaying any un-materialized committed WAL txs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JournalOpenReport {
    pub wal_frames: usize,
    pub wal_valid_len: u64,
    pub torn_tail_repaired: bool,
    pub replayed_txs: usize,
    pub incomplete_txs: Vec<TxId>,
    pub invalid_txs: Vec<TxId>,
}

/// Receipt returned by [`Journal::commit`] after the transaction is durable in the WAL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CommitReceipt {
    pub tx_id: TxId,
    pub seqs: Vec<Seq>,
    pub materialized: bool,
}

/// Read-only diagnostic snapshot of a workspace's WAL, `meta.db`, and lock state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JournalStatus {
    pub wal_frames: usize,
    pub wal_valid_len: u64,
    pub wal_file_len: u64,
    pub tail: String,
    pub committed_txs: usize,
    pub incomplete_txs: Vec<TxId>,
    pub invalid_txs: Vec<TxId>,
    pub unmaterialized_txs: usize,
    pub event_count: u64,
    pub max_seq: Option<Seq>,
    pub schema_version: Option<String>,
    pub locked: bool,
}

/// Intent payload recorded inside a `FrameKind::Prepare` frame for two-phase restore commits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreIntent {
    pub branch_id: BranchId,
    pub target_rev: String,
    pub target_seq: Seq,
    #[serde(default)]
    pub paths: Vec<RelPath>,
}

/// Why the work-directory step of [`Journal::commit_with_prepare`] failed.
#[derive(Debug)]
pub enum RestoreApplyError {
    /// The work directory is exactly as it was before the step.
    RolledBack(EpochError),
    /// The work directory may be partly changed.
    Diverged(EpochError),
}

impl<E: Into<EpochError>> From<E> for RestoreApplyError {
    fn from(err: E) -> Self {
        Self::Diverged(err.into())
    }
}

/// Intent recorded inside a `FrameKind::Prepare` frame before a merge changes the work directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeIntent {
    pub merge_id: String,
    /// Target branch, the one whose work directory changes.
    pub branch_id: BranchId,
    pub source_branch: BranchId,
    pub source_seq: Seq,
    pub target_seq: Seq,
    pub result_root: ContentHash,
}

/// What an operation that changes the work directory before its `Commit` frame is about to do.
///
/// Stored as JSON with a `kind` tag in v3 logs. v2 logs hold a bare [`RestoreIntent`], for conflict
/// resolution too, and cannot hold a merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PrepareIntent {
    Restore(RestoreIntent),
    Merge(MergeIntent),
    ConflictResolve(RestoreIntent),
}

impl PrepareIntent {
    /// The branch whose work directory changes.
    #[must_use]
    pub const fn branch_id(&self) -> &BranchId {
        match self {
            Self::Restore(i) | Self::ConflictResolve(i) => &i.branch_id,
            Self::Merge(i) => &i.branch_id,
        }
    }

    /// Serializes this intent for a `Prepare` frame of a log in `format`.
    pub fn encode(&self, format: FormatVersion) -> Result<Vec<u8>> {
        match (format, self) {
            (FormatVersion::V3, _) => Ok(serde_json::to_vec(self)?),
            (FormatVersion::V2, Self::Restore(i) | Self::ConflictResolve(i)) => {
                Ok(serde_json::to_vec(i)?)
            }
            (FormatVersion::V2, Self::Merge(_)) => Err(requires_v3_error("merge")),
        }
    }

    /// Reads the payload of a `Prepare` frame, `None` if it holds no intent.
    ///
    /// An unknown `kind` is an error: the transaction must not be aborted by a program that does not
    /// know what it left in the work directory.
    pub fn decode(bytes: &[u8]) -> Result<Option<Self>> {
        #[derive(Deserialize)]
        struct Kind {
            kind: String,
        }
        if let Ok(Kind { kind }) = serde_json::from_slice(bytes) {
            if !matches!(kind.as_str(), "restore" | "merge" | "conflict_resolve") {
                return Err(newer_version_error(&format!(
                    "unfinished operation of kind '{kind}'"
                )));
            }
            return Ok(serde_json::from_slice(bytes).ok());
        }
        Ok(serde_json::from_slice(bytes).ok().map(Self::Restore))
    }
}

fn requires_v3_error(what: &str) -> EpochError {
    EpochError::InvalidArgument(format!(
        "{what} needs workspace format 3; run `epochfs migrate` first"
    ))
}

/// Coordinates durable `Prepare -> Payload* -> Commit -> fsync` WAL writes with SQLite indexing.
pub struct Journal {
    state_dir: PathBuf,
    format: FormatVersion,
    /// Newest file of the log.
    wal: WalWriter,
    /// v3 only.
    segments: Option<SegmentedLog>,
    /// Transactions of other processes that are read from a v3 log but not in `meta.db` yet, because
    /// applying them failed. Retried before anything else.
    unapplied: Vec<ScanReport>,
    /// Segment for which [`Self::snapshot_due`] has been answered.
    snapshot_checked_gen: Option<u64>,
    db: MetaDb,
    next_seq: Seq,
    pending: VecDeque<(TxId, Vec<WorkspaceEvent>)>,
    lock_metrics: Arc<JournalLockMetrics>,
    _lock_file: Option<File>,
}

impl Journal {
    /// Acquires the exclusive state-dir lock (`<state_dir>/lock`), opens WAL and `meta.db`, and replays committed WAL txs.
    pub fn open(state_dir: impl AsRef<Path>) -> Result<(Self, JournalOpenReport)> {
        Self::open_for_branch(state_dir, &BranchId::new("main"))
    }

    /// Acquires the branch-scoped exclusive lock (`<state_dir>/lock` for `"main"`,
    /// `<state_dir>/locks/<branch>.lock` otherwise), opens WAL and `meta.db`, and replays committed WAL txs.
    pub fn open_for_branch(
        state_dir: impl AsRef<Path>,
        branch_id: &BranchId,
    ) -> Result<(Self, JournalOpenReport)> {
        let (journal, report, _) =
            Self::open_for_branch_with_watermark(state_dir, branch_id, None)?;
        Ok((journal, report))
    }

    /// Acquires the branch-scoped exclusive lock and opens WAL + `meta.db`, optionally using a
    /// verified [`WalWatermarkCursor`] to avoid rescanning pre-watermark WAL frames.
    pub fn open_for_branch_with_watermark(
        state_dir: impl AsRef<Path>,
        branch_id: &BranchId,
        watermark: Option<WalWatermarkCursor>,
    ) -> Result<(Self, JournalOpenReport, bool)> {
        let state_dir = state_dir.as_ref();
        fsutil::ensure_private_dir(state_dir, DIR_MODE)?;
        if branch_id.as_str() != "main" {
            validate_ws_id(branch_id.as_str())?;
        }

        let lock_file = if branch_id.as_str() == "main" {
            acquire_state_lock(&state_dir.join("lock"), state_dir)?
        } else {
            let locks_dir = state_dir.join("locks");
            fsutil::ensure_private_dir(&locks_dir, DIR_MODE)?;
            let lock_path = locks_dir.join(format!("{}.lock", branch_id.as_str()));
            acquire_state_lock(&lock_path, &locks_dir)?
        };

        Self::open_inner(state_dir, watermark, Some(lock_file), Some(branch_id))
    }

    /// Opens a shared writer without acquiring a long-lived branch lock (used by `fork` and shared ops).
    ///
    /// WAL mutations remain serialized across processes via `<state_dir>/wal/commit.lock`.
    pub fn open_shared_writer(state_dir: impl AsRef<Path>) -> Result<(Self, JournalOpenReport)> {
        let state_dir = state_dir.as_ref();
        fsutil::ensure_private_dir(state_dir, DIR_MODE)?;
        let (journal, report, _) = Self::open_inner(state_dir, None, None, None)?;
        Ok((journal, report))
    }

    fn open_inner(
        state_dir: &Path,
        watermark: Option<WalWatermarkCursor>,
        lock_file: Option<File>,
        own_branch: Option<&BranchId>,
    ) -> Result<(Self, JournalOpenReport, bool)> {
        let lock_metrics = Arc::new(JournalLockMetrics::new());
        let _commit_lock = acquire_commit_lock_with_metrics(state_dir, Some(&lock_metrics))?;

        let (mut db, wal, segments, scan) = match settle(state_dir)? {
            LogLayout::V2 => {
                let (wal, report, used_cursor) =
                    WalWriter::open_with_watermark(v2_log_path(state_dir), watermark)?;
                let db = MetaDb::open(state_dir.join("meta.db"))?;
                let scan = LogScan {
                    sealed: Vec::new(),
                    tail: report,
                    used_cursor,
                    prior_event_seq: 0,
                };
                (db, wal, None, scan)
            }
            LogLayout::V3(manifest) => {
                let (db, manifest) = meta_db_or_rebuild(state_dir, *manifest, own_branch)?;
                let opened = SegmentedLog::open(state_dir, manifest, db.max_seq()?, watermark)?;
                (db, opened.wal, Some(opened.log), opened.scan)
            }
            LogLayout::Interrupted(manifest) => return Err(interrupted_error(manifest.state)),
        };
        let format = db.format()?;
        if (format == FormatVersion::V3) != segments.is_some() {
            return Err(EpochError::Storage(format!(
                "meta.db has format {} but the log does not; unmount all branches and run `epochfs fsck`",
                format.as_str()
            )));
        }
        let used_wm = scan.used_cursor;
        let next_seq = next_seq_after(&db, &scan)?;
        if segments.is_some() && !used_wm && db.max_seq()?.is_some_and(|m| m >= next_seq.1) {
            return Err(EpochError::Storage(
                "meta.db holds events that are not in the log; nothing was changed".into(),
            ));
        }
        let mut replayed_txs = 0;
        for report in scan.reports() {
            replayed_txs += db.apply_committed(report)?;
        }

        let report = JournalOpenReport {
            wal_frames: scan.frame_count(),
            wal_valid_len: scan.tail.valid_len,
            torn_tail_repaired: matches!(scan.tail.tail, TailState::Torn { .. }),
            replayed_txs,
            incomplete_txs: scan.tail.incomplete_txs,
            invalid_txs: scan.tail.invalid_txs,
        };

        Ok((
            Self {
                state_dir: state_dir.to_path_buf(),
                format,
                wal,
                segments,
                unapplied: Vec::new(),
                snapshot_checked_gen: None,
                db,
                next_seq: next_seq.0,
                pending: VecDeque::new(),
                lock_metrics,
                _lock_file: lock_file,
            },
            report,
            used_wm,
        ))
    }

    /// Assigns `tx_id` and consecutive `seq`s, persists to WAL + `fsync`, then materializes to SQLite.
    ///
    /// Once WAL `fsync` succeeds the commit is durable and `next_seq` advances immediately; any
    /// SQLite error queues the transaction in memory and returns `Ok` with `materialized: false`.
    pub fn commit(&mut self, events: Vec<WorkspaceEvent>) -> Result<CommitReceipt> {
        if events.is_empty() {
            return Err(EpochError::InvalidArgument(
                "cannot commit empty event batch".into(),
            ));
        }
        self.commit_batch(vec![events])?
            .pop()
            .ok_or_else(|| EpochError::Storage("commit_batch returned no receipt".into()))
    }

    /// Group-commits `batches` (one WAL tx each, in order) under a single `commit.lock`: consecutive
    /// `tx_id`/`seq`s, all `Prepare/Payload*/Commit` frames, exactly one WAL `fsync`, then a single
    /// SQLite transaction. Nothing becomes durable if any batch fails validation or WAL writes.
    pub fn commit_batch(
        &mut self,
        batches: Vec<Vec<WorkspaceEvent>>,
    ) -> Result<Vec<CommitReceipt>> {
        if batches.is_empty() {
            return Ok(Vec::new());
        }
        if batches.iter().any(Vec::is_empty) {
            return Err(EpochError::InvalidArgument(
                "cannot commit empty event batch".into(),
            ));
        }
        if self.wal.is_poisoned() {
            return Err(EpochError::Storage(
                "WAL writer poisoned; reopen the journal".into(),
            ));
        }

        let _commit_lock =
            acquire_commit_lock_with_metrics(&self.state_dir, Some(&self.lock_metrics))?;
        self.sync_with_external()?;
        self.rotate_if_full()?;

        let total: u64 = batches.iter().map(|b| b.len() as u64).sum();
        let new_next_seq = self
            .next_seq
            .checked_add(total)
            .ok_or_else(|| EpochError::Storage("event sequence overflow".into()))?;

        let mut seq = self.next_seq;
        let mut txs = Vec::with_capacity(batches.len());
        let mut payloads = Vec::with_capacity(batches.len());
        for mut events in batches {
            let tx_id = self.wal.next_tx_id()?;
            let mut encoded = Vec::with_capacity(events.len());
            for ev in &mut events {
                ev.seq = seq;
                ev.tx_id = tx_id;
                seq += 1;
                self.mark_unstored(ev)?;
                encoded.push(self.encode_checked(ev)?);
            }
            payloads.push(encoded);
            txs.push((tx_id, events));
        }

        let pos = self.wal.position();
        if let Err(err) = self.write_batch_frames(&txs, &payloads) {
            self.wal.rollback(pos)?;
            return Err(err);
        }
        self.wal.sync()?;
        self.next_seq = new_next_seq;
        failpoint::hit(failpoint::AFTER_WAL_COMMIT_BEFORE_SQLITE);

        let mut receipts: Vec<CommitReceipt> = txs
            .iter()
            .map(|(tx_id, events)| CommitReceipt {
                tx_id: *tx_id,
                seqs: events.iter().map(|e| e.seq).collect(),
                materialized: false,
            })
            .collect();
        let materialized = self.materialize_committed_txs(txs);
        for r in &mut receipts {
            r.materialized = materialized;
        }
        Ok(receipts)
    }

    /// Writes every tx's frames with one `write_all`, or frame-by-frame (with the per-tx
    /// `CHECKPOINT_MID_WRITE` / `BEFORE_WAL_COMMIT` sync + hit) whenever either failpoint is armed.
    fn write_batch_frames(
        &mut self,
        txs: &[(TxId, Vec<WorkspaceEvent>)],
        payloads: &[Vec<Vec<u8>>],
    ) -> Result<()> {
        if failpoint::armed(failpoint::BEFORE_WAL_COMMIT)
            || failpoint::armed(failpoint::CHECKPOINT_MID_WRITE)
        {
            for ((tx_id, events), p) in txs.iter().zip(payloads) {
                let has_checkpoint = events.iter().any(|e| e.op == OpKind::Checkpoint);
                self.write_wal_frames(*tx_id, p, has_checkpoint)?;
            }
            return Ok(());
        }
        let mut frames: Vec<(FrameKind, TxId, &[u8])> = Vec::new();
        for ((tx_id, _), p) in txs.iter().zip(payloads) {
            frames.push((FrameKind::Prepare, *tx_id, &[]));
            for payload in p {
                push_payload(&mut frames, self.wal.codec(), *tx_id, payload);
            }
            frames.push((FrameKind::Commit, *tx_id, &[]));
        }
        self.wal.append_frames(&frames).map(drop)
    }

    /// Folds `meta.db-wal` into `meta.db` (`PRAGMA wal_checkpoint(TRUNCATE)`) so offline readers such
    /// as `fsck --check-only` open `meta.db` directly. Call only when no other writer is active (it
    /// does not take `commit.lock`); returns [`EpochError::Conflict`] if SQLite reports busy.
    pub fn checkpoint_sqlite_wal(&self) -> Result<()> {
        self.db.checkpoint_wal_truncate()
    }

    /// [`Self::commit_with_prepare`] for a plain restore.
    pub fn commit_restore_with_prepare<F>(
        &mut self,
        intent: &RestoreIntent,
        prepare_fn: F,
    ) -> Result<CommitReceipt>
    where
        F: FnOnce(&MetaDb, Seq) -> std::result::Result<WorkspaceEvent, RestoreApplyError>,
    {
        self.commit_with_prepare(&PrepareIntent::Restore(intent.clone()), prepare_fn)
    }

    /// Commits one event for an operation that changes the work directory first:
    /// `Prepare(intent)` + `fsync` -> `prepare_fn(&MetaDb, audit_seq)` ->
    /// `Abort` + `fsync` on error, or `Payload(audit_event)` + `Commit` + `fsync` + `db.insert_tx` on ok.
    ///
    /// The unfinished transaction is what tells recovery that the work directory may be half
    /// changed. Unless `prepare_fn` undid its changes, `.needs_sync` takes over that role before
    /// `Abort` is written; if it cannot be written, the transaction is left unfinished.
    pub fn commit_with_prepare<F>(
        &mut self,
        intent: &PrepareIntent,
        prepare_fn: F,
    ) -> Result<CommitReceipt>
    where
        F: FnOnce(&MetaDb, Seq) -> std::result::Result<WorkspaceEvent, RestoreApplyError>,
    {
        let intent_bytes = intent.encode(self.format)?;
        if self.wal.is_poisoned() {
            return Err(EpochError::Storage(
                "WAL writer poisoned; reopen the journal".into(),
            ));
        }

        let _commit_lock =
            acquire_commit_lock_with_metrics(&self.state_dir, Some(&self.lock_metrics))?;
        self.sync_with_external()?;
        self.rotate_if_full()?;

        let audit_seq = self.next_seq;
        let new_next_seq = audit_seq
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage("event sequence overflow".into()))?;
        let tx_id = self.wal.next_tx_id()?;

        let before_prepare = self.wal.position();
        if let Err(err) = self.wal.append(FrameKind::Prepare, tx_id, &intent_bytes) {
            self.wal.rollback(before_prepare)?;
            return Err(err);
        }
        self.wal.sync()?;

        let after_prepare = self.wal.position();
        let mut ev = match prepare_fn(&self.db, audit_seq) {
            Ok(ev) => ev,
            Err(RestoreApplyError::RolledBack(err)) => {
                self.wal.append(FrameKind::Abort, tx_id, &[])?;
                self.wal.sync()?;
                return Err(err);
            }
            Err(RestoreApplyError::Diverged(err)) => {
                return Err(self.abort_diverged_restore(tx_id, intent.branch_id(), err)?);
            }
        };

        ev.seq = audit_seq;
        ev.tx_id = tx_id;
        let payload = match self.encode_checked(&ev) {
            Ok(bytes) => bytes,
            Err(err) => {
                return Err(self.abort_diverged_restore(tx_id, intent.branch_id(), err)?);
            }
        };

        if let Err(err) = self.write_restore_commit_frames(tx_id, &payload) {
            self.wal.rollback(after_prepare)?;
            return Err(self.abort_diverged_restore(tx_id, intent.branch_id(), err)?);
        }
        self.wal.sync()?;
        self.next_seq = new_next_seq;
        failpoint::hit(failpoint::AFTER_WAL_COMMIT_BEFORE_SQLITE);

        let materialized = self.materialize_committed_tx(tx_id, vec![ev]);
        Ok(CommitReceipt {
            tx_id,
            seqs: vec![audit_seq],
            materialized,
        })
    }

    /// Aborts a restore whose changes to the work directory are still there; returns `cause`.
    fn abort_diverged_restore(
        &mut self,
        tx_id: TxId,
        branch_id: &BranchId,
        cause: EpochError,
    ) -> Result<EpochError> {
        if let Err(mark_err) = touch_needs_sync(&self.state_dir, branch_id) {
            return Ok(EpochError::Storage(format!(
                "{cause}; the transaction stays open so that the next mount realigns the work directory ({mark_err})"
            )));
        }
        self.wal.append(FrameKind::Abort, tx_id, &[])?;
        self.wal.sync()?;
        Ok(cause)
    }

    fn write_restore_commit_frames(&mut self, tx_id: TxId, payload: &[u8]) -> Result<()> {
        let mut frames = Vec::new();
        push_payload(&mut frames, self.wal.codec(), tx_id, payload);
        frames.push((FrameKind::Commit, tx_id, &[]));
        self.wal.append_frames(&frames)?;
        Ok(())
    }

    /// Atomically promotes a staged fork directory (`tmp_fork_dir` -> `final_fork_dir`) and
    /// commits the `OpKind::Fork` event under `wal/commit.lock`, preventing TOCTOU races.
    ///
    /// On WAL failure before durable commit, cleans up `final_fork_dir` best-effort.
    pub fn commit_fork_with_dir(
        &mut self,
        tmp_fork_dir: &Path,
        final_fork_dir: &Path,
        mut fork_event: WorkspaceEvent,
    ) -> Result<CommitReceipt> {
        if self.wal.is_poisoned() {
            return Err(EpochError::Storage(
                "WAL writer poisoned; reopen the journal".into(),
            ));
        }

        let _commit_lock =
            acquire_commit_lock_with_metrics(&self.state_dir, Some(&self.lock_metrics))?;
        self.sync_with_external()?;
        self.rotate_if_full()?;

        if self.db.get_branch(&fork_event.branch_id)?.is_some() {
            return Err(EpochError::Conflict(format!(
                "branch '{}' already exists",
                fork_event.branch_id
            )));
        }
        match fs::symlink_metadata(final_fork_dir) {
            Ok(_) => {
                return Err(EpochError::Conflict(format!(
                    "fork directory already exists: {}",
                    final_fork_dir.display()
                )));
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(EpochError::Io(e)),
        }

        let new_next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage("event sequence overflow".into()))?;
        let tx_id = self.wal.next_tx_id()?;
        let seq = self.next_seq;
        fork_event.seq = seq;
        fork_event.tx_id = tx_id;
        let payload = self.encode_checked(&fork_event)?;

        fs::rename(tmp_fork_dir, final_fork_dir)?;
        if let Some(parent) = final_fork_dir.parent() {
            fsutil::fsync_dir(parent)?;
        }

        let pos = self.wal.position();
        if let Err(err) = self.write_wal_frames(tx_id, &[payload], false) {
            let _ = self.wal.rollback(pos);
            cleanup_dir_best_effort(final_fork_dir);
            return Err(err);
        }
        if let Err(err) = self.wal.sync() {
            cleanup_dir_best_effort(final_fork_dir);
            return Err(err);
        }
        self.next_seq = new_next_seq;
        failpoint::hit(failpoint::AFTER_WAL_COMMIT_BEFORE_SQLITE);

        let materialized = self.materialize_committed_tx(tx_id, vec![fork_event]);
        Ok(CommitReceipt {
            tx_id,
            seqs: vec![seq],
            materialized,
        })
    }

    /// Records in the event itself that its new content is above the limit and was not stored.
    fn mark_unstored(&self, ev: &mut WorkspaceEvent) -> Result<()> {
        if self.format == FormatVersion::V3
            && ev.after_state.size > DEFAULT_LARGE_FILE_THRESHOLD
            && let Some(limit) = self.db.large_file_limit()?
        {
            mark_unstored(ev, limit);
        }
        Ok(())
    }

    fn encode_checked(&self, ev: &WorkspaceEvent) -> Result<Vec<u8>> {
        if self.format == FormatVersion::V2 && ev.op.requires_v3() {
            return Err(requires_v3_error("merge"));
        }
        let bytes = encode_event(ev)?;
        if bytes.len() > self.max_event_len() {
            return Err(EpochError::InvalidArgument(format!(
                "event of {} bytes exceeds the maximum of {}",
                bytes.len(),
                self.max_event_len()
            )));
        }
        Ok(bytes)
    }

    /// Whether a failed write or fsync has made this journal unusable. What the last transaction left
    /// in the WAL is then unknown until the journal is opened again.
    pub(crate) fn is_poisoned(&self) -> bool {
        self.wal.is_poisoned()
    }

    /// On-disk format of this workspace.
    #[must_use]
    pub const fn format(&self) -> FormatVersion {
        self.format
    }

    /// Applies what other processes committed. Needs `commit.lock`.
    pub(crate) fn sync_with_external(&mut self) -> Result<()> {
        if self.segments.is_some() {
            return self.sync_segments();
        }
        if let Some(scan_report) = self.wal.sync_external_growth()?
            && let Err(err) = self.apply_external(&scan_report)
        {
            // The WAL writer is already past these frames; have the next sync report them again.
            self.wal.request_full_scan();
            return Err(err);
        }
        Ok(())
    }

    fn sync_segments(&mut self) -> Result<()> {
        let Some(segments) = self.segments.as_mut() else {
            return Ok(());
        };
        if let LogChange::Reopen(manifest) = segments.check_manifest(&self.state_dir)? {
            // Everything up to the snapshot is in `meta.db`, including our own pending transactions.
            let opened = SegmentedLog::open(&self.state_dir, *manifest, self.db.max_seq()?, None)?;
            self.wal = opened.wal;
            *segments = opened.log;
            self.unapplied = opened.scan.sealed;
            self.unapplied.push(opened.scan.tail);
        } else {
            self.unapplied.extend(self.wal.sync_external_growth()?);
        }
        while self.wal.is_sealed() {
            let report = segments.advance(&self.state_dir, &mut self.wal)?;
            self.unapplied.push(report);
        }
        self.next_seq = self.next_seq.max(segments.header.first_event_seq);
        while let Some(report) = self.unapplied.first() {
            let report = report.clone();
            self.apply_external(&report)?;
            self.unapplied.remove(0);
        }
        Ok(())
    }

    fn apply_external(&mut self, scan_report: &ScanReport) -> Result<()> {
        let ext_next = compute_next_seq(&self.db, scan_report)?;
        self.next_seq = self.next_seq.max(ext_next);
        if !self.pending.is_empty() {
            let _ = self.materialize_pending();
        }
        self.db.apply_committed(scan_report)?;
        Ok(())
    }

    /// Starts a new segment if the current one is full. Runs under `commit.lock`, after a sync and
    /// before the frames of a new transaction.
    fn rotate_if_full(&mut self) -> Result<()> {
        let limit = if failpoint::armed(failpoint::SEGMENT_SMALL) {
            4096
        } else {
            SEGMENT_ROTATE_LEN
        };
        if self.wal.frame_bytes() >= limit && self.wal.is_quiescent() {
            self.rotate_segment()?;
        }
        Ok(())
    }

    fn rotate_segment(&mut self) -> Result<()> {
        match self.segments.as_mut() {
            Some(s) => s.rotate(&self.state_dir, &mut self.wal, self.next_seq),
            None => Ok(()),
        }
    }

    /// First step of a snapshot: applies everything committed so far, starts a new segment, and
    /// remembers where the log was cut. Run the returned job without holding any lock.
    ///
    /// `None` if this is a v2 workspace or another process is already taking a snapshot.
    pub fn begin_snapshot(&mut self) -> Result<Option<SnapshotJob>> {
        if self.segments.is_none() {
            return Ok(None);
        }
        let Some(lock) = SnapshotLock::try_acquire(&self.state_dir)? else {
            return Ok(None);
        };
        let _commit_lock =
            acquire_commit_lock_with_metrics(&self.state_dir, Some(&self.lock_metrics))?;
        self.sync_with_external()?;
        self.materialize_pending()?;
        // An unfinished transaction must stay in the newest segment until recovery has seen it. The
        // cut is then where that segment starts.
        if self.wal.frame_bytes() > 0 && self.wal.is_quiescent() {
            self.rotate_segment()?;
        }
        let Some(segments) = self.segments.as_ref() else {
            return Ok(None);
        };
        let header = &segments.header;
        failpoint::hit(failpoint::SNAPSHOT_CUT);
        Ok(Some(SnapshotJob::new(
            &self.state_dir,
            lock,
            segments.manifest.clone(),
            header,
        )))
    }

    /// Takes the snapshot that has to exist before CAS objects are deleted. `None` in a v2 workspace.
    ///
    /// Waits for a snapshot in progress, which may not contain the latest tombstones.
    pub(crate) fn snapshot_before_delete(&mut self) -> Result<Option<SnapshotReport>> {
        if self.format == FormatVersion::V2 {
            return Ok(None);
        }
        let deadline = Instant::now() + SNAPSHOT_WAIT;
        loop {
            if let Some(report) = self.take_snapshot()? {
                return Ok(Some(report));
            }
            if Instant::now() >= deadline {
                return Err(EpochError::Conflict(
                    "another process is taking a snapshot of this workspace; try again later"
                        .into(),
                ));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Whether enough log has piled up for a snapshot while mounted. Looks only once per segment, so
    /// it may be asked after every commit, and a failed snapshot is tried again after the next one.
    pub(crate) fn snapshot_due(&mut self) -> bool {
        let Some(generation) = self.segments.as_ref().map(|s| s.header.id.generation) else {
            return false;
        };
        if self.snapshot_checked_gen == Some(generation) {
            return false;
        }
        self.snapshot_checked_gen = Some(generation);
        let small = failpoint::armed(failpoint::SEGMENT_SMALL);
        self.log_size().is_some_and(|(sealed, snapshot)| {
            sealed
                > if small {
                    64 * 1024
                } else {
                    snapshot.max(BACKGROUND_SNAPSHOT_MIN)
                }
        })
    }

    /// First event of the current v3 segment. Everything before it is in `meta.db` for certain.
    pub(crate) fn segment_first_seq(&self) -> Option<Seq> {
        self.segments.as_ref().map(|s| s.header.first_event_seq)
    }

    /// Bytes of finished segments that a snapshot would free, and the size of the current snapshot.
    /// `None` for v2.
    pub fn log_size(&self) -> Option<(u64, u64)> {
        let s = self.segments.as_ref()?;
        Some((
            s.sealed_len(&self.state_dir),
            s.manifest.snapshot.digest.len,
        ))
    }

    /// Largest encoded event this workspace can store.
    #[must_use]
    pub const fn max_event_len(&self) -> usize {
        match self.format {
            FormatVersion::V2 => MAX_PAYLOAD_LEN,
            FormatVersion::V3 => MAX_LOGICAL_PAYLOAD_LEN,
        }
    }

    pub(crate) fn wal_mut(&mut self) -> &mut WalWriter {
        &mut self.wal
    }

    /// Returns the current [`WalWatermarkCursor`] of the underlying WAL writer.
    #[must_use]
    pub fn wal_watermark_cursor(&self) -> WalWatermarkCursor {
        self.wal.watermark_cursor()
    }

    /// Returns the shared [`JournalLockMetrics`] accumulator for this journal.
    #[must_use]
    pub fn lock_metrics(&self) -> &Arc<JournalLockMetrics> {
        &self.lock_metrics
    }

    /// Returns a point-in-time [`JournalLockStats`] snapshot for this journal.
    #[must_use]
    pub fn lock_stats(&self) -> JournalLockStats {
        self.lock_metrics.snapshot()
    }

    fn materialize_committed_tx(&mut self, tx_id: TxId, events: Vec<WorkspaceEvent>) -> bool {
        self.materialize_committed_txs(vec![(tx_id, events)])
    }

    /// Materializes durable WAL txs in one SQLite transaction, queueing them on failure.
    fn materialize_committed_txs(&mut self, txs: Vec<(TxId, Vec<WorkspaceEvent>)>) -> bool {
        let ok = (self.pending.is_empty() || self.materialize_pending().is_ok())
            && self.db.insert_tx_batch(&txs).is_ok();
        if !ok {
            self.pending.extend(txs);
        }
        ok
    }

    fn write_wal_frames(
        &mut self,
        tx_id: TxId,
        payloads: &[Vec<u8>],
        has_checkpoint: bool,
    ) -> Result<()> {
        self.wal.append(FrameKind::Prepare, tx_id, &[])?;
        let mut frames = Vec::new();
        for payload in payloads {
            push_payload(&mut frames, self.wal.codec(), tx_id, payload);
        }
        self.wal.append_frames(&frames)?;
        if has_checkpoint && failpoint::armed(failpoint::CHECKPOINT_MID_WRITE) {
            self.wal.sync()?;
            failpoint::hit(failpoint::CHECKPOINT_MID_WRITE);
        }
        if failpoint::armed(failpoint::BEFORE_WAL_COMMIT) {
            self.wal.sync()?;
            failpoint::hit(failpoint::BEFORE_WAL_COMMIT);
        }
        self.wal.append(FrameKind::Commit, tx_id, &[])?;
        Ok(())
    }

    /// Drains pending durable WAL transactions into `meta.db` in FIFO order, skipping any
    /// transactions already materialized by another writer.
    pub fn materialize_pending(&mut self) -> Result<usize> {
        let mut applied = 0usize;
        while let Some((tx_id, events)) = self.pending.front() {
            if self.db.tx_exists(*tx_id)? {
                self.pending.pop_front();
                continue;
            }
            self.db.insert_tx(*tx_id, events)?;
            self.pending.pop_front();
            applied += 1;
        }
        Ok(applied)
    }

    /// Returns the number of durable WAL transactions waiting to be materialized into SQLite.
    #[must_use]
    pub fn pending_txs(&self) -> usize {
        self.pending.len()
    }

    /// Probes whether the branch-scoped lock (`<state_dir>/lock` for `"main"`,
    /// `<state_dir>/locks/<branch>.lock` otherwise) is currently held by another open handle,
    /// without creating or mutating any files or directories.
    pub fn is_branch_locked(state_dir: &Path, branch_id: &BranchId) -> Result<bool> {
        if branch_id.as_str() == "main" {
            probe_state_lock(&state_dir.join("lock"))
        } else {
            validate_ws_id(branch_id.as_str())?;
            probe_state_lock(
                &state_dir
                    .join("locks")
                    .join(format!("{}.lock", branch_id.as_str())),
            )
        }
    }

    /// Returns `true` if the `main` state lock or any per-branch lock is currently held (probe only).
    pub(crate) fn any_lock_held(state_dir: &Path) -> Result<bool> {
        Ok(probe_state_lock(&state_dir.join("lock"))?
            || probe_branch_locks(&state_dir.join("locks"))?)
    }

    /// Whether a branch lock other than the one of `own` is held (probe only).
    pub(super) fn other_lock_held(state_dir: &Path, own: Option<&BranchId>) -> Result<bool> {
        let is_own = |name: &str| own.is_some_and(|b| b.as_str() == name);
        if !is_own("main") && probe_state_lock(&state_dir.join("lock"))? {
            return Ok(true);
        }
        let locks_dir = state_dir.join("locks");
        if !fsutil::is_real_dir(&locks_dir)? {
            return Ok(false);
        }
        for entry in fs::read_dir(&locks_dir)? {
            let path = entry?.path();
            let branch = path.file_stem().and_then(|s| s.to_str());
            if path.extension().is_some_and(|e| e == "lock")
                && !branch.is_some_and(is_own)
                && probe_state_lock(&path)?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Inspects WAL, `meta.db`, and lock status read-only without taking the lock or mutating files.
    pub fn inspect(state_dir: &Path) -> Result<JournalStatus> {
        let mut locked = probe_state_lock(&state_dir.join("lock"))?;
        if !locked {
            locked = probe_branch_locks(&state_dir.join("locks"))?;
        }

        let scan = scan_log(state_dir, None, None)?;
        let committed_tx_ids: Vec<TxId> = scan.iter().flat_map(LogScan::committed_txs).collect();

        let db_path = state_dir.join("meta.db");
        let (schema_version, event_count, max_seq, unmaterialized_txs) =
            match fs::symlink_metadata(&db_path) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() || !meta.is_file() {
                        return Err(EpochError::Storage(format!(
                            "meta.db path must be a regular non-symlink file: {}",
                            db_path.display()
                        )));
                    }
                    MetaDb::inspect_read_only(&db_path, &committed_tx_ids)?
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    (None, 0, None, committed_tx_ids.len())
                }
                Err(e) => return Err(EpochError::Io(e)),
            };

        let ids = |f: fn(&ScanReport) -> &Vec<TxId>| {
            scan.iter()
                .flat_map(LogScan::reports)
                .flat_map(f)
                .copied()
                .collect::<Vec<_>>()
        };
        Ok(JournalStatus {
            wal_frames: scan.as_ref().map_or(0, LogScan::frame_count),
            wal_valid_len: scan.as_ref().map_or(0, |s| s.tail.valid_len),
            wal_file_len: scan.as_ref().map_or(0, |s| s.tail.file_len),
            tail: format_tail(scan.as_ref().map_or(TailState::Clean, |s| s.tail.tail)),
            committed_txs: committed_tx_ids.len(),
            incomplete_txs: ids(|r| &r.incomplete_txs),
            invalid_txs: ids(|r| &r.invalid_txs),
            unmaterialized_txs,
            event_count,
            max_seq,
            schema_version,
            locked,
        })
    }

    /// Seeds baseline `tree_entries` from `lower_dir` if the journal has no events and no tree entries on `branch_id`.
    pub fn ensure_baseline_seeded(
        &mut self,
        lower_dir: &Path,
        cas: &CasStore,
        router: &PathRouter,
        branch_id: &BranchId,
    ) -> Result<usize> {
        if !self.db.has_events()? && !self.db.has_any_tree_entries(branch_id)? {
            let entries = seed_workspace_baseline(lower_dir, cas, router, branch_id)?;
            let seeded = self.db.replace_baseline_entries(branch_id, &entries)?;
            if self.format == FormatVersion::V3 {
                self.db.record_unstored_baseline(&entries)?;
            }
            return Ok(seeded);
        }
        Ok(0)
    }

    /// Returns a reference to the materialized [`MetaDb`].
    #[must_use]
    pub fn db(&self) -> &MetaDb {
        &self.db
    }

    /// Returns the next event `Seq` that will be assigned by [`Journal::commit`].
    #[must_use]
    pub const fn next_seq(&self) -> Seq {
        self.next_seq
    }
}

/// Next event sequence to assign, and the one that the log alone would give.
fn next_seq_after(db: &MetaDb, scan: &LogScan) -> Result<(Seq, Seq)> {
    let mut log_next = scan.prior_event_seq + 1;
    for report in scan.reports() {
        log_next = log_next.max(max_event_seq(report)?.map_or(0, |m| m + 1));
    }
    let db_next = db.max_seq()?.map_or(Ok(1), |m| {
        m.checked_add(1)
            .ok_or_else(|| EpochError::Storage("event sequence overflow".into()))
    })?;
    Ok((log_next.max(db_next), log_next))
}

fn compute_next_seq(db: &MetaDb, scan_report: &ScanReport) -> Result<Seq> {
    let max_seq = db.max_seq()?.max(max_event_seq(scan_report)?);
    match max_seq {
        Some(m) => m
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage("event sequence overflow".into())),
        None => Ok(1),
    }
}

fn max_event_seq(report: &ScanReport) -> Result<Option<Seq>> {
    let mut max_seq = None;
    for (_tx_id, payloads) in report.committed_tx_payloads() {
        for payload in payloads {
            let ev = decode_event(&payload)
                .map_err(|e| EpochError::Storage(format!("undecodable WAL event payload: {e}")))?;
            max_seq = max_seq.max(Some(ev.seq));
        }
    }
    Ok(max_seq)
}

fn probe_branch_locks(locks_dir: &Path) -> Result<bool> {
    match fs::symlink_metadata(locks_dir) {
        Ok(m) if m.file_type().is_symlink() || !m.is_dir() => {
            return Err(EpochError::Storage(format!(
                "locks path must be a regular non-symlink directory: {}",
                locks_dir.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(EpochError::Io(e)),
    }
    for entry in fs::read_dir(locks_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("lock") && probe_state_lock(&path)? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(unix)]
type InodeMutexMap = Mutex<HashMap<(u64, u64), Arc<InodeMutex>>>;

#[cfg(unix)]
static COMMIT_INODE_LOCKS: OnceLock<InodeMutexMap> = OnceLock::new();

#[cfg(unix)]
#[derive(Default)]
struct InodeMutex {
    locked: Mutex<bool>,
    cv: Condvar,
}

#[cfg(unix)]
impl InodeMutex {
    fn lock_arc(self: &Arc<Self>) -> InodeLockGuard {
        let mut guard = self.locked.lock().unwrap_or_else(|e| e.into_inner());
        while *guard {
            guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        *guard = true;
        InodeLockGuard {
            mutex: Arc::clone(self),
        }
    }
}

#[cfg(unix)]
struct InodeLockGuard {
    mutex: Arc<InodeMutex>,
}

#[cfg(unix)]
impl Drop for InodeLockGuard {
    fn drop(&mut self) {
        let mut guard = self.mutex.locked.lock().unwrap_or_else(|e| e.into_inner());
        *guard = false;
        self.mutex.cv.notify_one();
    }
}

#[cfg(unix)]
pub(crate) struct CommitLockGuard {
    file: Option<File>,
    _in_proc_guard: InodeLockGuard,
}

#[cfg(not(unix))]
pub(crate) struct CommitLockGuard {
    _file: File,
}

#[cfg(unix)]
impl Drop for CommitLockGuard {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            let _ = fcntl_lock(&file, libc::F_SETLK, libc::F_UNLCK as libc::c_short);
            drop(file);
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn acquire_commit_lock(state_dir: &Path) -> Result<CommitLockGuard> {
    acquire_commit_lock_with_metrics(state_dir, None)
}

#[cfg(not(unix))]
pub(crate) fn try_acquire_commit_read_lock(state_dir: &Path) -> Result<Option<CommitLockGuard>> {
    let lock_path = state_dir.join("wal").join("commit.lock");
    match fs::symlink_metadata(&lock_path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "commit lock path must be a regular non-symlink file: {}",
                lock_path.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(EpochError::Io(e)),
    }

    let file = match OpenOptions::new().read(true).open(&lock_path) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(EpochError::Io(e)),
    };
    if !file.metadata()?.is_file() {
        return Err(EpochError::Storage(format!(
            "commit lock path is not a regular file: {}",
            lock_path.display()
        )));
    }
    file.lock_shared().map_err(EpochError::Io)?;
    Ok(Some(CommitLockGuard { _file: file }))
}

#[cfg(not(unix))]
pub(crate) fn acquire_commit_lock_with_metrics(
    state_dir: &Path,
    metrics: Option<&JournalLockMetrics>,
) -> Result<CommitLockGuard> {
    let wal_dir = state_dir.join("wal");
    fsutil::ensure_private_dir(&wal_dir, DIR_MODE)?;
    let lock_path = wal_dir.join("commit.lock");
    match fs::symlink_metadata(&lock_path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "commit lock path must be a regular non-symlink file: {}",
                lock_path.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(EpochError::Io(e)),
    }

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)?;
    if !file.metadata()?.is_file() {
        return Err(EpochError::Storage(format!(
            "commit lock path is not a regular file: {}",
            lock_path.display()
        )));
    }
    let wait_start = Instant::now();
    file.lock().map_err(EpochError::Io)?;
    if let Some(m) = metrics {
        m.record_wait(wait_start.elapsed());
    }
    Ok(CommitLockGuard { _file: file })
}

#[cfg(unix)]
pub(crate) fn acquire_commit_lock(state_dir: &Path) -> Result<CommitLockGuard> {
    acquire_commit_lock_with_metrics(state_dir, None)
}

#[cfg(unix)]
pub(crate) fn try_acquire_commit_read_lock(state_dir: &Path) -> Result<Option<CommitLockGuard>> {
    use std::os::unix::fs::MetadataExt;

    let lock_path = state_dir.join("wal").join("commit.lock");
    let (dev, ino, inode_mutex) = {
        let map_mutex = COMMIT_INODE_LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
        let mut map = map_mutex.lock().unwrap_or_else(|e| e.into_inner());

        let meta = match fs::symlink_metadata(&lock_path) {
            Ok(m) => {
                if m.file_type().is_symlink() || !m.is_file() {
                    return Err(EpochError::Storage(format!(
                        "commit lock path must be a regular non-symlink file: {}",
                        lock_path.display()
                    )));
                }
                m
            }
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(EpochError::Io(e)),
        };

        let key = (meta.dev(), meta.ino());
        let mutex = Arc::clone(map.entry(key).or_default());
        (key.0, key.1, mutex)
    };

    let in_proc_guard = inode_mutex.lock_arc();

    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let file = match opts.open(&lock_path) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(EpochError::Io(e)),
    };
    let meta = file.metadata()?;
    if !meta.is_file() || (meta.dev(), meta.ino()) != (dev, ino) {
        return Err(EpochError::Storage(format!(
            "commit lock path changed or is not a regular file: {}",
            lock_path.display()
        )));
    }
    fcntl_lock(&file, libc::F_SETLKW, libc::F_RDLCK as libc::c_short)?;

    Ok(Some(CommitLockGuard {
        file: Some(file),
        _in_proc_guard: in_proc_guard,
    }))
}

#[cfg(unix)]
pub(crate) fn acquire_commit_lock_with_metrics(
    state_dir: &Path,
    metrics: Option<&JournalLockMetrics>,
) -> Result<CommitLockGuard> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    let wal_dir = state_dir.join("wal");
    fsutil::ensure_private_dir(&wal_dir, DIR_MODE)?;
    let lock_path = wal_dir.join("commit.lock");

    // Resolve `(st_dev, st_ino)` and obtain the per-inode mutex without leaving any FD open across
    // threads that might hold an `fcntl` record lock (closing any FD to that inode releases locks).
    let (dev, ino, inode_mutex) = {
        let map_mutex = COMMIT_INODE_LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
        let mut map = map_mutex.lock().unwrap_or_else(|e| e.into_inner());

        let meta = match fs::symlink_metadata(&lock_path) {
            Ok(m) => {
                if m.file_type().is_symlink() || !m.is_file() {
                    return Err(EpochError::Storage(format!(
                        "commit lock path must be a regular non-symlink file: {}",
                        lock_path.display()
                    )));
                }
                m
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                let mut create_opts = OpenOptions::new();
                create_opts
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .mode(LOCK_FILE_MODE);
                fsutil::open_nofollow(&mut create_opts);
                match create_opts.open(&lock_path) {
                    Ok(created) => {
                        fsutil::set_file_mode(&created, LOCK_FILE_MODE)?;
                        let m = created.metadata()?;
                        drop(created);
                        fsutil::fsync_dir(&wal_dir)?;
                        m
                    }
                    Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                        let m = fs::symlink_metadata(&lock_path)?;
                        if m.file_type().is_symlink() || !m.is_file() {
                            return Err(EpochError::Storage(format!(
                                "commit lock path must be a regular non-symlink file: {}",
                                lock_path.display()
                            )));
                        }
                        m
                    }
                    Err(err) => return Err(EpochError::Io(err)),
                }
            }
            Err(e) => return Err(EpochError::Io(e)),
        };

        let key = (meta.dev(), meta.ino());
        let mutex = Arc::clone(map.entry(key).or_default());
        (key.0, key.1, mutex)
    };

    let in_proc_start = Instant::now();
    let in_proc_guard = inode_mutex.lock_arc();
    let in_proc_wait = in_proc_start.elapsed();

    let mut opts = OpenOptions::new();
    opts.read(true).write(true);
    fsutil::open_nofollow(&mut opts);
    let file = opts.open(&lock_path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || (meta.dev(), meta.ino()) != (dev, ino) {
        return Err(EpochError::Storage(format!(
            "commit lock path changed or is not a regular file: {}",
            lock_path.display()
        )));
    }
    fsutil::set_file_mode(&file, LOCK_FILE_MODE)?;
    let fcntl_start = Instant::now();
    fcntl_lock(&file, libc::F_SETLKW, libc::F_WRLCK as libc::c_short)?;
    let total_wait = in_proc_wait.saturating_add(fcntl_start.elapsed());
    if let Some(m) = metrics {
        m.record_wait(total_wait);
    }

    Ok(CommitLockGuard {
        file: Some(file),
        _in_proc_guard: in_proc_guard,
    })
}

#[cfg(unix)]
fn fcntl_lock(file: &File, cmd: libc::c_int, l_type: libc::c_short) -> Result<()> {
    use std::os::fd::AsRawFd;
    loop {
        let mut fl = libc::flock {
            l_type,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: 0,
            l_len: 0,
            l_pid: 0,
        };
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), cmd, &mut fl) };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == ErrorKind::Interrupted {
            continue;
        }
        return Err(EpochError::Io(err));
    }
}

fn cleanup_dir_best_effort(dir: &Path) {
    let _ = make_dir_tree_writable(dir);
    let _ = fs::remove_dir_all(dir);
}

fn make_dir_tree_writable(dir: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let cur = meta.permissions().mode() & 0o7777;
        if (cur & 0o700) != 0o700 {
            let _ = fsutil::set_path_mode(dir, cur | 0o700);
        }
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        if fs::symlink_metadata(&p)?.is_dir() {
            let _ = make_dir_tree_writable(&p);
        }
    }
    Ok(())
}

fn format_tail(tail: TailState) -> String {
    match tail {
        TailState::Clean => "clean".to_string(),
        TailState::Torn { offset, reason } => format!("torn@{offset}:{reason:?}"),
        TailState::Corrupt { offset, reason } => format!("corrupt@{offset}:{reason:?}"),
    }
}

#[cfg(unix)]
pub(super) fn acquire_state_lock(lock_path: &Path, state_dir: &Path) -> Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    let existed = match fs::symlink_metadata(lock_path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "lock path must be a regular non-symlink file: {}",
                lock_path.display()
            )));
        }
        Ok(_) => true,
        Err(e) if e.kind() == ErrorKind::NotFound => false,
        Err(e) => return Err(EpochError::Io(e)),
    };

    let mut opts = OpenOptions::new();
    opts.read(true)
        .write(true)
        .create(true)
        .mode(LOCK_FILE_MODE);
    fsutil::open_nofollow(&mut opts);
    let file = opts.open(lock_path)?;
    if !file.metadata()?.is_file() {
        return Err(EpochError::Storage(format!(
            "lock path is not a regular file: {}",
            lock_path.display()
        )));
    }

    flock_nonblocking(&file, libc::LOCK_EX | libc::LOCK_NB).map_err(|err| match err {
        EpochError::Conflict(_) => EpochError::Conflict(LOCK_CONFLICT_MSG.into()),
        other => other,
    })?;

    fsutil::set_file_mode(&file, LOCK_FILE_MODE)?;
    if !existed {
        fsutil::fsync_dir(state_dir)?;
    }
    Ok(file)
}

#[cfg(not(unix))]
pub(super) fn acquire_state_lock(lock_path: &Path, _state_dir: &Path) -> Result<File> {
    match fs::symlink_metadata(lock_path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "lock path must be a regular non-symlink file: {}",
                lock_path.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(EpochError::Io(e)),
    }

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path)?;
    if !file.metadata()?.is_file() {
        return Err(EpochError::Storage(format!(
            "lock path is not a regular file: {}",
            lock_path.display()
        )));
    }
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(EpochError::Conflict(LOCK_CONFLICT_MSG.into())),
        Err(fs::TryLockError::Error(err)) => Err(EpochError::Io(err)),
    }
}

fn probe_state_lock(lock_path: &Path) -> Result<bool> {
    #[cfg(unix)]
    {
        match fs::symlink_metadata(lock_path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(EpochError::Storage(format!(
                    "lock path must be a regular non-symlink file: {}",
                    lock_path.display()
                )));
            }
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(EpochError::Io(e)),
        }

        let mut opts = OpenOptions::new();
        opts.read(true);
        fsutil::open_nofollow(&mut opts);
        let file = match opts.open(lock_path) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(EpochError::Io(e)),
        };
        if !file.metadata()?.is_file() {
            return Err(EpochError::Storage(format!(
                "lock path is not a regular file: {}",
                lock_path.display()
            )));
        }

        match flock_nonblocking(&file, libc::LOCK_EX | libc::LOCK_NB) {
            Ok(()) => {
                use std::os::fd::AsRawFd;
                let _ = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
                Ok(false)
            }
            Err(EpochError::Conflict(_)) => Ok(true),
            Err(err) => Err(err),
        }
    }
    #[cfg(not(unix))]
    {
        match fs::symlink_metadata(lock_path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(EpochError::Storage(format!(
                    "lock path must be a regular non-symlink file: {}",
                    lock_path.display()
                )));
            }
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(EpochError::Io(e)),
        }

        let file = match OpenOptions::new().read(true).open(lock_path) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(EpochError::Io(e)),
        };
        if !file.metadata()?.is_file() {
            return Err(EpochError::Storage(format!(
                "lock path is not a regular file: {}",
                lock_path.display()
            )));
        }

        // Probing with a shared lock never requires write access and still conflicts with the
        // exclusive lock held by `acquire_state_lock`.
        match file.try_lock_shared() {
            Ok(()) => {
                let _ = file.unlock();
                Ok(false)
            }
            Err(fs::TryLockError::WouldBlock) => Ok(true),
            Err(fs::TryLockError::Error(err)) => Err(EpochError::Io(err)),
        }
    }
}

#[cfg(unix)]
fn flock_nonblocking(file: &File, operation: libc::c_int) -> Result<()> {
    use std::os::fd::AsRawFd;
    loop {
        let rc = unsafe { libc::flock(file.as_raw_fd(), operation) };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == ErrorKind::Interrupted {
            continue;
        }
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) || err.kind() == ErrorKind::WouldBlock {
            return Err(EpochError::Conflict(LOCK_CONFLICT_MSG.into()));
        }
        return Err(EpochError::Io(err));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    #[test]
    fn commit_lock_serializes_concurrent_threads() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let barrier = Arc::new(Barrier::new(4));
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..4 {
            let sd = state_dir.clone();
            let bar = Arc::clone(&barrier);
            let act = Arc::clone(&active);
            let max_act = Arc::clone(&max_active);
            handles.push(std::thread::spawn(move || {
                bar.wait();
                for _ in 0..15 {
                    let _guard = acquire_commit_lock(&sd).unwrap();
                    let now = act.fetch_add(1, Ordering::SeqCst) + 1;
                    max_act.fetch_max(now, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(1));
                    act.fetch_sub(1, Ordering::SeqCst);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(max_active.load(Ordering::SeqCst), 1);
        assert!(state_dir.join("wal").join("commit.lock").is_file());
    }

    #[cfg(unix)]
    #[test]
    fn try_acquire_commit_read_lock_has_zero_side_effects_when_absent_or_readonly() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        fs::create_dir_all(&state_dir).unwrap();

        // Missing `wal/` and `wal/commit.lock` -> returns Ok(None) without creating anything.
        assert!(try_acquire_commit_read_lock(&state_dir).unwrap().is_none());
        assert!(!state_dir.join("wal").exists());

        // Create `wal/commit.lock`, lock permissions down to `0400` inside `0500` directories.
        drop(acquire_commit_lock(&state_dir).unwrap());
        let wal_dir = state_dir.join("wal");
        let lock_path = wal_dir.join("commit.lock");
        fs::set_permissions(&lock_path, fs::Permissions::from_mode(0o400)).unwrap();
        fs::set_permissions(&wal_dir, fs::Permissions::from_mode(0o500)).unwrap();
        fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o500)).unwrap();

        let guard = try_acquire_commit_read_lock(&state_dir)
            .unwrap()
            .expect("existing commit.lock should be locked read-only");
        drop(guard);
        assert_eq!(
            fs::metadata(&lock_path).unwrap().permissions().mode() & 0o777,
            0o400
        );

        fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&wal_dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&lock_path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[test]
    fn branch_state_lock_blocks_concurrent_open_and_probes_locked() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let main = BranchId::new("main");
        let feat = BranchId::new("feat");

        assert!(!Journal::is_branch_locked(&state_dir, &main).unwrap());
        assert!(!Journal::is_branch_locked(&state_dir, &feat).unwrap());

        let (j_main, _) = Journal::open(&state_dir).unwrap();
        assert!(Journal::is_branch_locked(&state_dir, &main).unwrap());
        assert!(!Journal::is_branch_locked(&state_dir, &feat).unwrap());
        assert!(Journal::inspect(&state_dir).unwrap().locked);
        assert!(matches!(
            Journal::open(&state_dir),
            Err(EpochError::Conflict(_))
        ));

        let (j_feat, _) = Journal::open_for_branch(&state_dir, &feat).unwrap();
        assert!(Journal::is_branch_locked(&state_dir, &feat).unwrap());
        assert!(matches!(
            Journal::open_for_branch(&state_dir, &feat),
            Err(EpochError::Conflict(_))
        ));

        drop(j_main);
        assert!(!Journal::is_branch_locked(&state_dir, &main).unwrap());
        assert!(Journal::is_branch_locked(&state_dir, &feat).unwrap());
        assert!(Journal::inspect(&state_dir).unwrap().locked);

        drop(j_feat);
        assert!(!Journal::is_branch_locked(&state_dir, &feat).unwrap());
        assert!(!Journal::inspect(&state_dir).unwrap().locked);

        let (_reopened, _) = Journal::open(&state_dir).unwrap();
    }
}
