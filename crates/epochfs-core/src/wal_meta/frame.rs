//! Binary CRC32C WAL frame format, crash-safe scanning, and append-only writer.
//!
//! # Day-1 Binary WAL Frame Layout (`wal.log`)
//!
//! Every frame is little-endian and begins with a fixed 32-byte header followed by `payload_len`
//! payload bytes (`payload_len <= 16 MiB`):
//!
//! ```text
//! Offset Size Field Description
//! ------ ---- ----------- -----------------------------------------------------------------
//! 0x00 4 magic ASCII `b"EPWL"` (`0x4C_57_50_45` as little-endian `u32`)
//! 0x04 1 version Format version, currently `1`
//! 0x05 1 kind Frame kind: `1` Prepare, `2` Payload, `3` Commit, `4` Abort
//! 0x06 2 hdr_check Low 16 bits of `crc32c(hdr[0..6] ++ hdr[8..28])`
//! 0x08 8 seq Strictly increasing per-file physical frame counter (`FrameSeq`)
//! 0x10 8 tx_id Logical transaction identifier (`TxId`)
//! 0x18 4 payload_len Payload byte length (`<= 16 * 1024 * 1024`)
//! 0x1C 4 crc32c CRC32C (Castagnoli) over header bytes `[0..28]` + `payload`
//! 0x20 N payload Raw payload bytes (`N = payload_len`)
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};

use crate::fsutil;
use crate::model::{EpochError, MERGE_META_VERSION, OpKind, Result, TxId, WorkspaceEvent};

use super::sqlite::newer_version_error;

/// Physical per-file WAL frame sequence counter (distinct from `model::Seq`).
pub type FrameSeq = u64;

/// 4-byte frame magic (`b"EPWL"`).
pub const WAL_MAGIC: [u8; 4] = *b"EPWL";
/// Current binary WAL frame format version.
pub const WAL_VERSION: u8 = 1;
/// Fixed binary frame header size in bytes.
pub const HEADER_LEN: usize = 32;
/// Maximum permitted frame payload size (16 MiB).
pub const MAX_PAYLOAD_LEN: usize = 16 * 1024 * 1024;

pub(super) const CRC_HEADER_LEN: usize = 28;
const DIR_MODE: u32 = 0o700;
const FILE_MODE: u32 = 0o600;
const ZERO_SCAN_BUF: usize = 8192;

/// Binary WAL frame kind tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum FrameKind {
    Prepare = 1,
    Payload = 2,
    Commit = 3,
    Abort = 4,
}

impl FrameKind {
    const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            1 => Some(Self::Prepare),
            2 => Some(Self::Payload),
            3 => Some(Self::Commit),
            4 => Some(Self::Abort),
            _ => None,
        }
    }
}

/// Decoded binary WAL frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalFrame {
    pub kind: FrameKind,
    pub seq: FrameSeq,
    pub tx_id: TxId,
    pub payload: Vec<u8>,
}

/// Reason a WAL scan stopped before clean EOF.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TornReason {
    TruncatedHeader,
    TruncatedPayload,
    BadMagic,
    BadVersion,
    HeaderChecksum,
    BadKind,
    CrcMismatch,
    NonMonotonicSeq,
    OversizedPayload,
}

/// Tail integrity state observed when scanning a WAL file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TailState {
    Clean,
    Torn { offset: u64, reason: TornReason },
    Corrupt { offset: u64, reason: TornReason },
}

/// Verified WAL boundary cursor persisted inside `fsck_watermark.json` for `O(delta)` incremental WAL scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WalWatermarkCursor {
    pub valid_len: u64,
    pub last_frame_offset: Option<u64>,
    pub last_frame_seq: Option<FrameSeq>,
    pub max_tx_id: Option<TxId>,
}

/// Summary produced by [`scan`] and returned by [`WalWriter::open`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanReport {
    pub frames: Vec<WalFrame>,
    pub valid_len: u64,
    pub file_len: u64,
    pub tail: TailState,
    pub committed_txs: Vec<TxId>,
    pub incomplete_txs: Vec<TxId>,
    pub invalid_txs: Vec<TxId>,
}

impl ScanReport {
    /// Returns committed transactions' payload slices in the order their `Commit` frames appear.
    #[must_use]
    pub fn committed_tx_payloads(&self) -> Vec<(TxId, Vec<&[u8]>)> {
        if self.committed_txs.is_empty() {
            return Vec::new();
        }
        let mut by_tx: BTreeMap<TxId, Vec<&[u8]>> = self
            .committed_txs
            .iter()
            .map(|&id| (id, Vec::new()))
            .collect();
        for frame in &self.frames {
            if frame.kind == FrameKind::Payload
                && let Some(list) = by_tx.get_mut(&frame.tx_id)
            {
                list.push(&frame.payload);
            }
        }
        self.committed_txs
            .iter()
            .map(|&id| (id, by_tx.remove(&id).unwrap_or_default()))
            .collect()
    }

    /// Computes a [`WalWatermarkCursor`] from this scan report, merging optional prior watermark bounds
    /// when this report came from a delta scan with zero new frames.
    #[must_use]
    pub fn watermark_cursor(&self, prior: Option<WalWatermarkCursor>) -> WalWatermarkCursor {
        if let Some(last) = self.frames.last() {
            let last_len = HEADER_LEN as u64 + last.payload.len() as u64;
            let last_frame_offset = self.valid_len.checked_sub(last_len);
            let scan_max_tx = self.frames.iter().map(|f| f.tx_id).max();
            let max_tx_id = match (prior.and_then(|p| p.max_tx_id), scan_max_tx) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            WalWatermarkCursor {
                valid_len: self.valid_len,
                last_frame_offset,
                last_frame_seq: Some(last.seq),
                max_tx_id,
            }
        } else if let Some(p) = prior
            && p.valid_len == self.valid_len
        {
            p
        } else {
            WalWatermarkCursor {
                valid_len: self.valid_len,
                last_frame_offset: None,
                last_frame_seq: None,
                max_tx_id: None,
            }
        }
    }
}

pub(super) struct ParsedHeader {
    pub(super) kind: FrameKind,
    pub(super) seq: FrameSeq,
    pub(super) tx_id: TxId,
    pub(super) payload_len: usize,
    pub(super) expected_crc: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TxPhase {
    Open,
    Committed,
    Aborted,
    Invalid,
}

/// Scans a WAL file from offset 0 until EOF or the first invalid/torn frame.
pub fn scan(path: impl AsRef<Path>) -> Result<ScanReport> {
    scan_open_file(&mut File::open(path.as_ref())?)
}

/// Attempts an `O(delta)` incremental WAL scan starting at `cursor.valid_len`.
///
/// Returns `Ok(None)` when `file_len < cursor.valid_len` or when the boundary frame check at
/// `cursor.valid_len` fails, signaling that the caller must fall back to a full [`scan`].
pub fn scan_from_watermark(
    path: impl AsRef<Path>,
    cursor: WalWatermarkCursor,
) -> Result<Option<ScanReport>> {
    scan_open_file_from_watermark(&mut File::open(path.as_ref())?, cursor)
}

/// Serializes a [`WorkspaceEvent`] into JSON bytes for a WAL `Payload` frame.
pub fn encode_event(event: &WorkspaceEvent) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(event)?)
}

/// Deserializes a [`WorkspaceEvent`] from a WAL `Payload` frame's bytes.
///
/// An operation or merge encoding that only a later release knows gives a "please upgrade" error.
pub fn decode_event(bytes: &[u8]) -> Result<WorkspaceEvent> {
    let ev: WorkspaceEvent = match serde_json::from_slice(bytes) {
        Ok(ev) => ev,
        Err(err) => {
            #[derive(Deserialize)]
            struct OpOnly {
                op: String,
            }
            if let Ok(OpOnly { op }) = serde_json::from_slice(bytes)
                && serde_json::from_value::<OpKind>(serde_json::Value::String(op.clone())).is_err()
            {
                return Err(newer_version_error(&format!("event with operation '{op}'")));
            }
            return Err(err.into());
        }
    };
    if let Some(merge) = ev.meta.merge.as_ref()
        && merge.version > MERGE_META_VERSION
    {
        return Err(newer_version_error(&format!(
            "merge event with encoding version {}",
            merge.version
        )));
    }
    Ok(ev)
}

/// Offset and raw header of a frame; the header holds its `seq`, `tx_id`, length and content CRC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FrameMark {
    offset: u64,
    header: [u8; HEADER_LEN],
}

/// Frames at the end of the WAL prefix a writer knows. Finding both unchanged on disk shows the
/// prefix was not truncated and regrown. `payload` is needed because a transaction usually ends in
/// an empty `Commit` frame, whose header can recur with different content before it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct KnownTail {
    last: Option<FrameMark>,
    payload: Option<FrameMark>,
}

/// Opaque WAL writer position snapshot used to roll back uncommitted frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalPosition {
    offset: u64,
    next_seq: FrameSeq,
    known_tail: KnownTail,
}

/// Append-only binary WAL writer with torn-tail recovery and corruption refusal on open.
pub struct WalWriter {
    path: PathBuf,
    file: File,
    write_offset: u64,
    next_seq: FrameSeq,
    next_tx_id: TxId,
    known_tail: KnownTail,
    reserved_tx_ids: BTreeSet<TxId>,
    open_txs: BTreeMap<TxId, FrameSeq>,
    force_full_scan: bool,
    poisoned: AtomicBool,
}

impl WalWriter {
    /// Opens or creates a WAL file, repairs a torn tail via truncate + `fsync`, refuses mid-log
    /// corruption without modifying bytes, and returns the writer plus the pre-truncation [`ScanReport`].
    pub fn open(path: impl AsRef<Path>) -> Result<(Self, ScanReport)> {
        let (writer, report, _) = Self::open_with_watermark(path, None)?;
        Ok((writer, report))
    }

    /// Opens or creates a WAL file, optionally accelerating the startup scan from a verified
    /// [`WalWatermarkCursor`]. Returns `(writer, scan_report, used_watermark)`.
    pub fn open_with_watermark(
        path: impl AsRef<Path>,
        watermark: Option<WalWatermarkCursor>,
    ) -> Result<(Self, ScanReport, bool)> {
        let path = path.as_ref().to_path_buf();
        let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
        if let Some(parent) = parent {
            fsutil::ensure_private_dir(parent, DIR_MODE)?;
        }

        let existed = match fs::symlink_metadata(&path) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(EpochError::Storage(format!(
                    "WAL path must be a regular non-symlink file: {}",
                    path.display()
                )));
            }
            Ok(_) => true,
            Err(e) if e.kind() == ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };

        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(FILE_MODE);
        }
        fsutil::open_nofollow(&mut opts);
        let mut file = opts.open(&path)?;
        if !file.metadata()?.is_file() {
            return Err(EpochError::Storage(format!(
                "WAL path is not a regular file: {}",
                path.display()
            )));
        }
        if !existed {
            fsutil::fsync_dir(parent.unwrap_or_else(|| Path::new(".")))?;
        }

        let inc_candidate = match watermark {
            Some(wm)
                if wm.valid_len == 0
                    || (wm.last_frame_offset.is_some()
                        && wm.last_frame_seq.is_some()
                        && wm.max_tx_id.is_some()) =>
            {
                scan_open_file_from_watermark(&mut file, wm)?
            }
            _ => None,
        };

        let (report, used_wm, prior_wm) = match (inc_candidate, watermark) {
            (Some(rep), Some(wm)) => (rep, true, Some(wm)),
            _ => (scan_open_file(&mut file)?, false, None),
        };

        repair_torn_tail(&file, &report)?;
        fsutil::set_file_mode(&file, FILE_MODE)?;

        let cursor = report.watermark_cursor(prior_wm);
        let known_tail = KnownTail::after_scan(&mut file, &report, &cursor, None)?;
        file.seek(SeekFrom::Start(report.valid_len))?;
        let next_seq = checked_next(cursor.last_frame_seq, "frame sequence")?;
        let next_tx_id = checked_next(cursor.max_tx_id, "transaction id")?;

        Ok((
            Self {
                path,
                file,
                write_offset: report.valid_len,
                next_seq,
                next_tx_id,
                known_tail,
                reserved_tx_ids: BTreeSet::new(),
                open_txs: BTreeMap::new(),
                force_full_scan: false,
                poisoned: AtomicBool::new(false),
            },
            report,
            used_wm,
        ))
    }

    /// Returns the current [`WalWatermarkCursor`] reflecting all durable frames in this writer.
    #[must_use]
    pub fn watermark_cursor(&self) -> WalWatermarkCursor {
        WalWatermarkCursor {
            valid_len: self.write_offset,
            last_frame_offset: self.known_tail.last.map(|f| f.offset),
            last_frame_seq: (self.next_seq > 1).then(|| self.next_seq - 1),
            max_tx_id: (self.next_tx_id > 1).then(|| self.next_tx_id - 1),
        }
    }

    /// Returns the filesystem path of the opened WAL file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns `true` if a `sync` or `rollback` failure poisoned this writer.
    #[must_use]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Catches up with frames other writers appended since this writer's last known offset, repairs
    /// a torn tail, updates internal offsets/counters, and returns `None` when nothing changed.
    ///
    /// Must be called with `commit.lock` held. The returned report normally covers only the new
    /// frames, so the cost follows the delta rather than the WAL length. It covers the whole file
    /// when the known prefix can no longer be trusted: the file was truncated or replaced, the last
    /// known frames differ on disk, or a new frame refers to a transaction id from before the delta.
    pub fn sync_external_growth(&mut self) -> Result<Option<ScanReport>> {
        if self.is_poisoned() {
            return Err(poisoned_err());
        }
        let replacement = self.open_replacement()?;
        if replacement.is_none() && !self.force_full_scan {
            let file_len = self.file.metadata()?.len();
            if file_len >= self.write_offset && self.known_tail_intact()? {
                if file_len == self.write_offset {
                    self.file.seek(SeekFrom::Start(self.write_offset))?;
                    return Ok(None);
                }
                if let Some(report) = self.scan_delta(file_len)? {
                    self.adopt_scan(&report, Some(self.known_tail))?;
                    return Ok(Some(report));
                }
            }
        }

        // Stays set until a full scan is adopted, so a failure below is retried from offset 0.
        self.force_full_scan = true;
        if let Some(file) = replacement {
            self.file = file;
        }
        let report = scan_open_file(&mut self.file)?;
        self.adopt_scan(&report, None)?;
        self.force_full_scan = false;
        Ok(Some(report))
    }

    /// Makes the next [`Self::sync_external_growth`] rescan from offset 0, for callers that failed
    /// to process a report it returned: those frames would otherwise never be reported again.
    pub(crate) fn request_full_scan(&mut self) {
        self.force_full_scan = true;
    }

    /// Opens the file now at `self.path` if it is no longer the one this writer holds open.
    #[cfg(unix)]
    fn open_replacement(&self) -> Result<Option<File>> {
        use std::os::unix::fs::MetadataExt;

        let id = |m: &fs::Metadata| (m.dev(), m.ino());
        let on_path = fs::symlink_metadata(&self.path)?;
        if id(&on_path) == id(&self.file.metadata()?) {
            return Ok(None);
        }
        let mut opts = OpenOptions::new();
        opts.read(true).write(true);
        fsutil::open_nofollow(&mut opts);
        let file = opts.open(&self.path)?;
        if !file.metadata()?.is_file() {
            return Err(EpochError::Storage(format!(
                "WAL path is not a regular file: {}",
                self.path.display()
            )));
        }
        Ok(Some(file))
    }

    /// Stable `std` exposes no file identity here; the last-frame check still covers rewrites.
    #[cfg(not(unix))]
    fn open_replacement(&self) -> Result<Option<File>> {
        Ok(None)
    }

    fn known_tail_intact(&mut self) -> Result<bool> {
        let KnownTail { last, payload } = self.known_tail;
        if last.is_none() {
            return Ok(self.write_offset == 0);
        }
        for mark in [last, payload].into_iter().flatten() {
            if FrameMark::read(&mut self.file, mark.offset)? != Some(mark) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Scans frames in `write_offset..file_len`, or returns `None` if classifying them needs the
    /// earlier history: a frame continues, aborts or reuses a transaction id from before the delta.
    fn scan_delta(&mut self, file_len: u64) -> Result<Option<ScanReport>> {
        let known = self.watermark_cursor();
        let report = scan_open_file_from(
            &mut self.file,
            file_len,
            known.valid_len,
            known.last_frame_seq,
        )?;
        let self_contained = report
            .frames
            .iter()
            .all(|f| known.max_tx_id.is_none_or(|max| f.tx_id > max));
        Ok(self_contained.then_some(report))
    }

    /// Repairs a torn tail and moves the writer to the end of `report`, a delta scan that continues
    /// from `prior_tail` or a full scan if that is `None`. Transaction ids never go back, so
    /// ids already recorded in `meta.db` are not reused after an external truncation.
    fn adopt_scan(&mut self, report: &ScanReport, prior_tail: Option<KnownTail>) -> Result<()> {
        repair_torn_tail(&self.file, report)?;
        let prior = self.watermark_cursor();
        let cursor = report.watermark_cursor(Some(prior));
        let known_tail = KnownTail::after_scan(&mut self.file, report, &cursor, prior_tail)?;
        let next_seq = checked_next(cursor.last_frame_seq, "frame sequence")?;
        let next_tx_id = checked_next(cursor.max_tx_id.max(prior.max_tx_id), "transaction id")?;
        self.file.seek(SeekFrom::Start(report.valid_len))?;

        self.write_offset = report.valid_len;
        self.known_tail = known_tail;
        self.next_seq = next_seq;
        self.next_tx_id = next_tx_id;
        self.open_txs.clear();
        self.reserved_tx_ids.clear();
        Ok(())
    }

    /// Snapshots the current write offset and next frame sequence for potential rollback.
    #[must_use]
    pub const fn position(&self) -> WalPosition {
        WalPosition {
            offset: self.write_offset,
            next_seq: self.next_seq,
            known_tail: self.known_tail,
        }
    }

    /// Truncates uncommitted WAL frames back to `pos`, fsyncs, seeks, and restores writer state.
    pub fn rollback(&mut self, pos: WalPosition) -> Result<()> {
        if self.is_poisoned() {
            return Err(poisoned_err());
        }
        if let Err(err) = self.rollback_inner(pos) {
            self.poisoned.store(true, Ordering::Release);
            return Err(err);
        }
        Ok(())
    }

    fn rollback_inner(&mut self, pos: WalPosition) -> Result<()> {
        self.file.set_len(pos.offset)?;
        self.file.sync_all()?;
        self.file.seek(SeekFrom::Start(pos.offset))?;
        self.write_offset = pos.offset;
        self.next_seq = pos.next_seq;
        self.known_tail = pos.known_tail;
        self.open_txs
            .retain(|_, &mut prep_seq| prep_seq < pos.next_seq);
        Ok(())
    }

    /// Allocates and returns the next monotonically increasing transaction id.
    pub fn next_tx_id(&mut self) -> Result<TxId> {
        let id = self.next_tx_id;
        self.next_tx_id = id
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage("WAL transaction id overflow".into()))?;
        self.reserved_tx_ids.insert(id);
        Ok(id)
    }

    /// Appends a single WAL frame without calling `fsync`, returning its assigned [`FrameSeq`].
    pub fn append(&mut self, kind: FrameKind, tx_id: TxId, payload: &[u8]) -> Result<FrameSeq> {
        self.append_frames(&[(kind, tx_id, payload)])
    }

    /// Appends `frames` in order with a single `write_all` (no `fsync`) and returns the last
    /// frame's [`FrameSeq`]; on any validation or write error the writer state is left unchanged.
    pub(crate) fn append_frames(
        &mut self,
        frames: &[(FrameKind, TxId, &[u8])],
    ) -> Result<FrameSeq> {
        if self.is_poisoned() {
            return Err(poisoned_err());
        }
        let saved = (
            self.write_offset,
            self.next_seq,
            self.next_tx_id,
            self.known_tail,
            self.reserved_tx_ids.clone(),
            self.open_txs.clone(),
        );
        let total_len: usize = frames.iter().map(|(_, _, p)| HEADER_LEN + p.len()).sum();
        let mut buf = Vec::with_capacity(total_len);
        let mut last_seq = 0;
        let mut res = Ok(());
        for &(kind, tx_id, payload) in frames {
            match self.stage_frame(kind, tx_id, payload, &mut buf) {
                Ok(seq) => last_seq = seq,
                Err(err) => {
                    res = Err(err);
                    break;
                }
            }
        }
        if res.is_ok() {
            res = self.file.write_all(&buf).map_err(EpochError::from);
        }
        if let Err(err) = res {
            (
                self.write_offset,
                self.next_seq,
                self.next_tx_id,
                self.known_tail,
                self.reserved_tx_ids,
                self.open_txs,
            ) = saved;
            return Err(err);
        }
        Ok(last_seq)
    }

    /// Validates one frame, encodes it into `buf`, and advances in-memory writer state.
    fn stage_frame(
        &mut self,
        kind: FrameKind,
        tx_id: TxId,
        payload: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<FrameSeq> {
        if payload.len() > MAX_PAYLOAD_LEN {
            return Err(EpochError::InvalidArgument(format!(
                "WAL payload length {} exceeds maximum {MAX_PAYLOAD_LEN}",
                payload.len()
            )));
        }

        match kind {
            FrameKind::Prepare => {
                if self.open_txs.contains_key(&tx_id)
                    || (!self.reserved_tx_ids.contains(&tx_id) && tx_id < self.next_tx_id)
                {
                    return Err(EpochError::InvalidArgument(format!(
                        "WAL cannot Prepare tx_id {tx_id}: already open or stale"
                    )));
                }
            }
            FrameKind::Payload | FrameKind::Commit | FrameKind::Abort => {
                if !self.open_txs.contains_key(&tx_id) {
                    return Err(EpochError::InvalidArgument(format!(
                        "WAL cannot append {kind:?} for non-open tx_id {tx_id}"
                    )));
                }
            }
        }

        let next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage("WAL frame sequence overflow".into()))?;
        let next_tx_id = if kind == FrameKind::Prepare && tx_id >= self.next_tx_id {
            tx_id
                .checked_add(1)
                .ok_or_else(|| EpochError::Storage("WAL transaction id overflow".into()))?
        } else {
            self.next_tx_id
        };

        let seq = self.next_seq;
        let frame_off = self.write_offset;
        let encoded = encode_frame(kind, seq, tx_id, payload);
        buf.extend_from_slice(&encoded);
        self.write_offset += encoded.len() as u64;
        self.known_tail.push(kind, frame_off, &encoded);
        self.next_seq = next_seq;
        self.next_tx_id = next_tx_id;
        match kind {
            FrameKind::Prepare => {
                self.reserved_tx_ids.remove(&tx_id);
                self.open_txs.insert(tx_id, seq);
            }
            FrameKind::Payload => {}
            FrameKind::Commit | FrameKind::Abort => {
                self.open_txs.remove(&tx_id);
            }
        }
        Ok(seq)
    }

    /// Flushes OS buffers for this WAL file to durable storage (`fsync`).
    pub fn sync(&self) -> Result<()> {
        if self.is_poisoned() {
            return Err(poisoned_err());
        }
        if let Err(err) = self.file.sync_all() {
            self.poisoned.store(true, Ordering::Release);
            return Err(err.into());
        }
        Ok(())
    }

    /// Appends a `FrameKind::Abort` record for an incomplete transaction discovered during recovery.
    pub(crate) fn abort_incomplete_tx(&mut self, tx_id: TxId) -> Result<FrameSeq> {
        if self.is_poisoned() {
            return Err(poisoned_err());
        }
        let next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage("WAL frame sequence overflow".into()))?;
        let next_after_tx = tx_id
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage("WAL transaction id overflow".into()))?;

        let seq = self.next_seq;
        let frame_off = self.write_offset;
        let encoded = encode_frame(FrameKind::Abort, seq, tx_id, &[]);
        self.file.write_all(&encoded)?;
        self.write_offset += encoded.len() as u64;
        self.known_tail.push(FrameKind::Abort, frame_off, &encoded);
        self.next_seq = next_seq;
        self.next_tx_id = self.next_tx_id.max(next_after_tx);
        self.open_txs.remove(&tx_id);
        self.reserved_tx_ids.remove(&tx_id);
        Ok(seq)
    }

    /// Writes `Prepare`, one `Payload` frame per entry, `Commit`, and calls `fsync`.
    pub fn append_tx(&mut self, payloads: &[Vec<u8>]) -> Result<TxId> {
        if self.is_poisoned() {
            return Err(poisoned_err());
        }
        for payload in payloads {
            if payload.len() > MAX_PAYLOAD_LEN {
                return Err(EpochError::InvalidArgument(format!(
                    "WAL payload length {} exceeds maximum {MAX_PAYLOAD_LEN}",
                    payload.len()
                )));
            }
        }
        let tx_id = self.next_tx_id()?;
        let pos = self.position();
        if let Err(err) = self.append_tx_frames(tx_id, payloads) {
            self.rollback(pos)?;
            return Err(err);
        }
        self.sync()?;
        Ok(tx_id)
    }

    fn append_tx_frames(&mut self, tx_id: TxId, payloads: &[Vec<u8>]) -> Result<()> {
        self.append(FrameKind::Prepare, tx_id, &[])?;
        for payload in payloads {
            self.append(FrameKind::Payload, tx_id, payload)?;
        }
        self.append(FrameKind::Commit, tx_id, &[])?;
        Ok(())
    }
}

impl FrameMark {
    /// Reads the header at `offset`, or returns `None` if the file ends before it is complete.
    fn read(file: &mut File, offset: u64) -> Result<Option<Self>> {
        file.seek(SeekFrom::Start(offset))?;
        let mut header = [0u8; HEADER_LEN];
        Ok(read_exact_or_eof(file, &mut header)?.then_some(Self { offset, header }))
    }
}

impl KnownTail {
    /// Records a frame this writer has just encoded at `offset`.
    fn push(&mut self, kind: FrameKind, offset: u64, encoded: &[u8]) {
        let mut header = [0u8; HEADER_LEN];
        header.copy_from_slice(&encoded[..HEADER_LEN]);
        let mark = FrameMark { offset, header };
        self.last = Some(mark);
        if kind == FrameKind::Payload {
            self.payload = Some(mark);
        }
    }

    /// Tail at `cursor` after `report`; a delta without `Payload` frames keeps the one in `prior`.
    fn after_scan(
        file: &mut File,
        report: &ScanReport,
        cursor: &WalWatermarkCursor,
        prior: Option<Self>,
    ) -> Result<Self> {
        let last = match cursor.last_frame_offset {
            Some(offset) => FrameMark::read(file, offset)?,
            None => None,
        };
        let mut offset = report.valid_len;
        for frame in report.frames.iter().rev() {
            offset -= HEADER_LEN as u64 + frame.payload.len() as u64;
            if frame.kind == FrameKind::Payload {
                let payload = FrameMark::read(file, offset)?;
                return Ok(Self { last, payload });
            }
        }
        let payload = prior.and_then(|p| p.payload);
        Ok(Self { last, payload })
    }
}

/// Truncates a torn tail and `fsync`s; refuses mid-log corruption without modifying bytes.
fn repair_torn_tail(file: &File, report: &ScanReport) -> Result<()> {
    match report.tail {
        TailState::Clean => Ok(()),
        TailState::Torn { .. } => {
            file.set_len(report.valid_len)?;
            file.sync_all()?;
            Ok(())
        }
        TailState::Corrupt { offset, reason } => Err(EpochError::Storage(format!(
            "WAL corrupt at offset {offset}: {reason:?}; refusing to truncate committed history, run `epochfs fsck`"
        ))),
    }
}

fn poisoned_err() -> EpochError {
    EpochError::Storage("WAL writer poisoned; reopen the journal".into())
}

fn checked_next(max_seen: Option<u64>, label: &str) -> Result<u64> {
    match max_seen {
        Some(v) => v
            .checked_add(1)
            .ok_or_else(|| EpochError::Storage(format!("WAL {label} overflow"))),
        None => Ok(1),
    }
}

fn scan_open_file(file: &mut File) -> Result<ScanReport> {
    let file_len = file.metadata()?.len();
    scan_open_file_from(file, file_len, 0, None)
}

fn verify_single_frame_at(
    file: &mut File,
    file_len: u64,
    frame_offset: u64,
) -> Result<Option<(ParsedHeader, u64)>> {
    if frame_offset >= file_len || file_len - frame_offset < HEADER_LEN as u64 {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(frame_offset))?;
    let mut hdr = [0u8; HEADER_LEN];
    if !read_exact_or_eof(file, &mut hdr)? {
        return Ok(None);
    }
    let Ok(parsed) = parse_header(&hdr) else {
        return Ok(None);
    };
    let rem = file_len - frame_offset - HEADER_LEN as u64;
    if rem < parsed.payload_len as u64 {
        return Ok(None);
    }
    let mut payload = vec![0u8; parsed.payload_len];
    if !read_exact_or_eof(file, &mut payload)? {
        return Ok(None);
    }
    if compute_frame_crc(&hdr[..CRC_HEADER_LEN], &payload) != parsed.expected_crc {
        return Ok(None);
    }
    let end_offset = frame_offset + HEADER_LEN as u64 + parsed.payload_len as u64;
    Ok(Some((parsed, end_offset)))
}

fn scan_open_file_from_watermark(
    file: &mut File,
    cursor: WalWatermarkCursor,
) -> Result<Option<ScanReport>> {
    let file_len = file.metadata()?.len();
    if file_len < cursor.valid_len {
        return Ok(None);
    }
    if cursor.valid_len == 0 {
        return scan_open_file_from(file, file_len, 0, None).map(Some);
    }

    let Some(last_off) = cursor.last_frame_offset else {
        return Ok(None);
    };
    if last_off >= cursor.valid_len {
        return Ok(None);
    }
    let Some((parsed, end_off)) = verify_single_frame_at(file, file_len, last_off)? else {
        return Ok(None);
    };
    if end_off != cursor.valid_len {
        return Ok(None);
    }
    if let Some(exp_seq) = cursor.last_frame_seq
        && parsed.seq != exp_seq
    {
        return Ok(None);
    }
    let prev_seq = Some(parsed.seq);

    scan_open_file_from(file, file_len, cursor.valid_len, prev_seq).map(Some)
}

fn scan_open_file_from(
    file: &mut File,
    file_len: u64,
    start_offset: u64,
    initial_prev_seq: Option<FrameSeq>,
) -> Result<ScanReport> {
    file.seek(SeekFrom::Start(start_offset))?;

    let mut frames = Vec::new();
    let mut offset: u64 = start_offset;
    let mut prev_seq: Option<FrameSeq> = initial_prev_seq;
    let mut tail = TailState::Clean;

    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < HEADER_LEN as u64 {
            tail = TailState::Torn {
                offset,
                reason: TornReason::TruncatedHeader,
            };
            break;
        }
        let mut hdr = [0u8; HEADER_LEN];
        if !read_exact_or_eof(file, &mut hdr)? {
            tail = TailState::Torn {
                offset,
                reason: TornReason::TruncatedHeader,
            };
            break;
        }
        let parsed = match parse_header(&hdr) {
            Ok(p) => p,
            Err(reason) => {
                let is_zero =
                    hdr.iter().all(|&b| b == 0) && all_zero_from(file, offset + HEADER_LEN as u64)?;
                tail = classify_bad_tail(offset, reason, is_zero);
                break;
            }
        };
        if remaining - (HEADER_LEN as u64) < parsed.payload_len as u64 {
            tail = TailState::Torn {
                offset,
                reason: TornReason::TruncatedPayload,
            };
            break;
        }
        let mut payload = vec![0u8; parsed.payload_len];
        if !read_exact_or_eof(file, &mut payload)? {
            tail = TailState::Torn {
                offset,
                reason: TornReason::TruncatedPayload,
            };
            break;
        }
        let frame_end = offset + HEADER_LEN as u64 + parsed.payload_len as u64;
        if compute_frame_crc(&hdr[..CRC_HEADER_LEN], &payload) != parsed.expected_crc {
            tail = classify_bad_tail(
                offset,
                TornReason::CrcMismatch,
                all_zero_from(file, frame_end)?,
            );
            break;
        }
        if prev_seq.is_some_and(|prev| parsed.seq <= prev) {
            tail = TailState::Corrupt {
                offset,
                reason: TornReason::NonMonotonicSeq,
            };
            break;
        }
        prev_seq = Some(parsed.seq);
        offset = frame_end;
        frames.push(WalFrame {
            kind: parsed.kind,
            seq: parsed.seq,
            tx_id: parsed.tx_id,
            payload,
        });
    }

    let (committed_txs, incomplete_txs, invalid_txs) = classify_transactions(&frames);
    Ok(ScanReport {
        frames,
        valid_len: offset,
        file_len,
        tail,
        committed_txs,
        incomplete_txs,
        invalid_txs,
    })
}

fn read_exact_or_eof(file: &mut File, buf: &mut [u8]) -> Result<bool> {
    match file.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::UnexpectedEof => Ok(false),
        Err(err) => Err(err.into()),
    }
}

const fn classify_bad_tail(offset: u64, reason: TornReason, all_zero_tail: bool) -> TailState {
    if all_zero_tail {
        TailState::Torn { offset, reason }
    } else {
        TailState::Corrupt { offset, reason }
    }
}

fn all_zero_from(file: &mut File, start: u64) -> Result<bool> {
    file.seek(SeekFrom::Start(start))?;
    let mut buf = [0u8; ZERO_SCAN_BUF];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(true);
        }
        if buf[..n].iter().any(|&b| b != 0) {
            return Ok(false);
        }
    }
}

pub(super) fn parse_header(
    hdr: &[u8; HEADER_LEN],
) -> std::result::Result<ParsedHeader, TornReason> {
    if hdr[0..4] != WAL_MAGIC {
        return Err(TornReason::BadMagic);
    }
    if hdr[4] != WAL_VERSION {
        return Err(TornReason::BadVersion);
    }
    if u16::from_le_bytes(hdr[6..8].try_into().expect("2 bytes")) != compute_hdr_check(hdr) {
        return Err(TornReason::HeaderChecksum);
    }
    let kind = FrameKind::from_u8(hdr[5]).ok_or(TornReason::BadKind)?;
    let payload_len = u32::from_le_bytes(hdr[24..28].try_into().expect("4 bytes")) as usize;
    if payload_len > MAX_PAYLOAD_LEN {
        return Err(TornReason::OversizedPayload);
    }
    Ok(ParsedHeader {
        kind,
        seq: u64::from_le_bytes(hdr[8..16].try_into().expect("8 bytes")),
        tx_id: u64::from_le_bytes(hdr[16..24].try_into().expect("8 bytes")),
        payload_len,
        expected_crc: u32::from_le_bytes(hdr[28..32].try_into().expect("4 bytes")),
    })
}

fn encode_frame(kind: FrameKind, seq: FrameSeq, tx_id: TxId, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(HEADER_LEN + payload.len());
    buf.extend_from_slice(&WAL_MAGIC);
    buf.push(WAL_VERSION);
    buf.push(kind as u8);
    buf.extend_from_slice(&0u16.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&tx_id.to_le_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    let hdr_check = compute_hdr_check(&buf);
    buf[6..8].copy_from_slice(&hdr_check.to_le_bytes());
    let crc = compute_frame_crc(&buf[..CRC_HEADER_LEN], payload);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn compute_hdr_check(hdr: &[u8]) -> u16 {
    let crc = crc32c::crc32c(&hdr[0..6]);
    crc32c::crc32c_append(crc, &hdr[8..CRC_HEADER_LEN]) as u16
}

pub(super) fn compute_frame_crc(header_prefix: &[u8], payload: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(header_prefix), payload)
}

fn classify_transactions(frames: &[WalFrame]) -> (Vec<TxId>, Vec<TxId>, Vec<TxId>) {
    let mut states: BTreeMap<TxId, TxPhase> = BTreeMap::new();
    let mut commit_order: Vec<TxId> = Vec::new();

    for frame in frames {
        let next = match (states.get(&frame.tx_id).copied(), frame.kind) {
            (None, FrameKind::Prepare) => TxPhase::Open,
            (None, _) => TxPhase::Invalid,
            (Some(TxPhase::Open), FrameKind::Payload) => TxPhase::Open,
            (Some(TxPhase::Open), FrameKind::Commit) => {
                commit_order.push(frame.tx_id);
                TxPhase::Committed
            }
            (Some(TxPhase::Open), FrameKind::Abort) => TxPhase::Aborted,
            (Some(TxPhase::Open), FrameKind::Prepare)
            | (Some(TxPhase::Committed | TxPhase::Aborted | TxPhase::Invalid), _) => {
                TxPhase::Invalid
            }
        };
        states.insert(frame.tx_id, next);
    }

    let committed = commit_order
        .into_iter()
        .filter(|id| states.get(id) == Some(&TxPhase::Committed))
        .collect();
    let (mut incomplete, mut invalid) = (Vec::new(), Vec::new());
    for (tx_id, phase) in states {
        match phase {
            TxPhase::Open => incomplete.push(tx_id),
            TxPhase::Invalid => invalid.push(tx_id),
            TxPhase::Committed | TxPhase::Aborted => {}
        }
    }
    (committed, incomplete, invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_encode_and_parse_roundtrip_and_check_order() {
        let raw = encode_frame(FrameKind::Payload, 42, 7, b"abc");
        let hdr: [u8; HEADER_LEN] = raw[..HEADER_LEN].try_into().unwrap();
        let parsed = parse_header(&hdr).unwrap();
        assert_eq!(
            (parsed.kind, parsed.seq, parsed.tx_id, parsed.payload_len),
            (FrameKind::Payload, 42, 7, 3)
        );

        let mut bad_len = hdr;
        bad_len[24..28].copy_from_slice(&(8 * 1024 * 1024u32).to_le_bytes());
        assert_eq!(
            parse_header(&bad_len).err(),
            Some(TornReason::HeaderChecksum)
        );

        let mut bad_kind = hdr;
        bad_kind[5] = 99;
        let hc = compute_hdr_check(&bad_kind);
        bad_kind[6..8].copy_from_slice(&hc.to_le_bytes());
        assert_eq!(parse_header(&bad_kind).err(), Some(TornReason::BadKind));
    }

    #[test]
    fn sequence_and_tx_id_overflow_return_storage_error() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("overflow.log");
        let (mut writer, _) = WalWriter::open(&wal_path).unwrap();
        writer.next_tx_id = u64::MAX;
        assert!(matches!(writer.next_tx_id(), Err(EpochError::Storage(_))));

        writer.next_tx_id = 1;
        writer.next_seq = u64::MAX;
        assert!(matches!(
            writer.append(FrameKind::Prepare, 1, &[]),
            Err(EpochError::Storage(_))
        ));
    }

    #[test]
    fn scan_from_watermark_degrades_when_last_frame_offset_missing_on_nonempty_wal() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wm.log");
        let full_cursor = {
            let (mut writer, _) = WalWriter::open(&wal_path).unwrap();
            writer.append_tx(&[b"frame-payload".to_vec()]).unwrap();
            writer.watermark_cursor()
        };
        assert!(full_cursor.valid_len > 0);
        assert!(full_cursor.last_frame_offset.is_some());

        let incomplete_cursor = WalWatermarkCursor {
            valid_len: full_cursor.valid_len,
            last_frame_offset: None,
            last_frame_seq: full_cursor.last_frame_seq,
            max_tx_id: full_cursor.max_tx_id,
        };
        assert!(
            scan_from_watermark(&wal_path, incomplete_cursor)
                .unwrap()
                .is_none()
        );
        let inc = scan_from_watermark(&wal_path, full_cursor)
            .unwrap()
            .expect("complete cursor must succeed");
        assert_eq!(inc.frames.len(), 0);
        assert_eq!(inc.valid_len, full_cursor.valid_len);
    }
}
