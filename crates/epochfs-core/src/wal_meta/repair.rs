//! Detection of damage inside the committed part of `wal.log`, and rebuilding the log from `meta.db`.
//!
//! `wal.log` is append-only, so a frame that ends before a clean-unmount seal was once verified as
//! committed. Damage there is never a torn tail, whatever [`scan`] would call it, and is reported
//! instead of truncated.
//!
//! The rebuild goes one way only, `meta.db` -> `wal.log`. The reverse is impossible: baseline tree
//! entries, ReadSets, claims, and CAS tombstones exist only in SQLite. The rebuild therefore refuses
//! unless `meta.db` provably holds every transaction the damaged log may have committed.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{BufReader, ErrorKind, Read};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::cas::DEFAULT_LARGE_FILE_THRESHOLD;
use crate::fsutil;
use crate::model::{EpochError, Result, Seq, TxId, WorkspaceEvent};

use super::frame::{
    CRC_HEADER_LEN, FrameCodec, FrameKind, FrameSeq, HEADER_LEN, SegmentId, TailState, TornReason,
    WAL_MAGIC, WalWriter, encode_event, scan,
};
use super::journal::{Journal, acquire_commit_lock};
use super::recovery::{
    FSCK_WATERMARK_FILE, SealEvidence, clean_unmount_seal_evidence, collect_cas_references,
};
use super::segment::{
    LogLayout, Manifest, SegmentHeader, check_successor, scan_sealed, segment_ids, segment_name,
    v2_log_path,
};
use super::snapshot::{metadata_problems, verify_snapshot};
use super::sqlite::{MetaDb, is_newer_version_error};

const DIR_MODE: u32 = 0o700;
const READ_BUF: usize = 1024 * 1024;
const EVENT_PAGE: usize = 4096;
const REBUILD_TMP_NAME: &str = "wal.log.rebuild";

/// First damaged position found in the committed part of `wal.log`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalDamage {
    pub offset: u64,
    pub reason: TornReason,
    /// Damaged file in `wal/v3`; `None` for `wal/wal.log`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
}

impl WalDamage {
    fn file(name: impl Into<String>, err: &EpochError) -> Self {
        let name = name.into();
        // Only the fixed reason is stored; the detail helps whoever runs the check.
        eprintln!("epochfs: {name}: {err}");
        Self {
            offset: 0,
            reason: TornReason::BadFile,
            file: Some(name),
        }
    }
}

impl std::fmt::Display for WalDamage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(file) = &self.file {
            write!(f, "{file} ")?;
        }
        write!(f, "at offset {}: {:?}", self.offset, self.reason)
    }
}

/// Outcome of [`rebuild_damaged_wal`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WalRebuildReport {
    /// Damage found before the rebuild; `None` means the log is intact and nothing was touched.
    pub damage: Option<WalDamage>,
    /// `true` once a verified replacement log is in place.
    pub rebuilt: bool,
    /// What `meta.db` cannot vouch for. Non-empty means the rebuild was refused and changed nothing.
    pub gaps: Vec<String>,
    pub rebuilt_txs: usize,
    pub rebuilt_events: usize,
    /// Directory holding the original `wal.log`, watermark, and seals.
    pub backup_dir: Option<String>,
}

/// Verifies every frame checksum in the log without decoding or retaining payloads; for v3 also the
/// `MANIFEST`, the snapshot, and how the segments continue each other.
///
/// Returns `None` for an intact log and for an ordinary torn tail past all clean-unmount seals.
pub fn detect_wal_damage(state_dir: &Path) -> Result<Option<WalDamage>> {
    detect(state_dir, false)
}

/// Like [`detect_wal_damage`], but limited to what a clean unmount vouched for and the next open
/// would write to: the newest file of the log.
pub(super) fn detect_tail_damage(state_dir: &Path) -> Result<Option<WalDamage>> {
    detect(state_dir, true)
}

fn detect(state_dir: &Path, tail_only: bool) -> Result<Option<WalDamage>> {
    let manifest = match LogLayout::read(state_dir) {
        Ok(LogLayout::V3(m)) => m,
        Ok(LogLayout::V2) => {
            let sealed_len = sealed_len(state_dir, None)?;
            return check_wal_file(&v2_log_path(state_dir), &FrameCodec::V2, sealed_len);
        }
        Ok(LogLayout::Interrupted(_)) => return Ok(None),
        Err(err @ EpochError::Storage(_)) if !is_newer_version_error(&err) => {
            return Ok(Some(WalDamage::file("MANIFEST", &err)));
        }
        Err(err) => return Err(err),
    };
    // A daemon may take a snapshot meanwhile and delete what is being read here.
    let res = detect_v3(state_dir, &manifest, tail_only);
    if !matches!(res, Ok(None))
        && LogLayout::read(state_dir).is_ok_and(|l| l != LogLayout::V3(manifest))
    {
        return detect(state_dir, tail_only);
    }
    res
}

fn detect_v3(state_dir: &Path, manifest: &Manifest, tail_only: bool) -> Result<Option<WalDamage>> {
    let found = |name: String, res: Result<()>| match res {
        Ok(()) => Ok(None),
        Err(err @ (EpochError::Storage(_) | EpochError::NotFound(_)))
            if !is_newer_version_error(&err) =>
        {
            Ok(Some(WalDamage::file(name, &err)))
        }
        Err(err) => Err(err),
    };
    if !tail_only {
        let file = manifest.snapshot.file.clone();
        if let Some(d) = found(file, verify_snapshot(state_dir, manifest))? {
            return Ok(Some(d));
        }
    }
    let ids = match segment_ids(state_dir, manifest) {
        Ok(ids) => ids,
        Err(err) => return found("wal/v3".into(), Err(err)),
    };
    let mut prev: Option<SegmentHeader> = None;
    let skip = if tail_only { ids.len() - 1 } else { 0 };
    for &id in &ids[skip..] {
        let name = segment_name(id.generation);
        let header = match SegmentHeader::read(state_dir, id) {
            Ok(h) => h,
            Err(err) => return found(name, Err(err)),
        };
        if let Some(p) = &prev {
            let check = scan_sealed(state_dir, p)
                .and_then(|_| check_successor(state_dir, p, &header).map(drop));
            if let Some(d) = found(segment_name(p.id.generation), check)? {
                return Ok(Some(d));
            }
        }
        prev = Some(header);
    }
    let Some(last) = prev else { return Ok(None) };
    let sealed_len = sealed_len(state_dir, Some(last.id))?;
    let damage = check_wal_file(&last.path(state_dir), &last.codec(), sealed_len)?;
    Ok(damage.map(|d| WalDamage {
        file: Some(segment_name(last.id.generation)),
        ..d
    }))
}

/// Length of the prefix of one log file that a clean unmount verified; 0 if none did.
fn sealed_len(state_dir: &Path, segment: Option<SegmentId>) -> Result<u64> {
    Ok(clean_unmount_seal_evidence(state_dir)?
        .iter()
        .filter(|e| e.segment == segment)
        .map(|e| e.wal_len)
        .max()
        .unwrap_or(0))
}

fn check_wal_file(path: &Path, codec: &FrameCodec, sealed_len: u64) -> Result<Option<WalDamage>> {
    let missing = |offset| {
        Ok((offset < sealed_len).then_some(WalDamage {
            offset,
            reason: TornReason::TruncatedHeader,
            file: None,
        }))
    };
    let file = match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "WAL path must be a regular non-symlink file: {}",
                path.display()
            )));
        }
        Ok(_) => File::open(path)?,
        Err(e) if e.kind() == ErrorKind::NotFound => return missing(0),
        Err(e) => return Err(EpochError::Io(e)),
    };
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(READ_BUF, file);
    let mut payload = Vec::new();
    let mut prev_seq: Option<FrameSeq> = None;
    let mut offset = codec.first_frame();
    std::io::Seek::seek(&mut reader, std::io::SeekFrom::Start(offset))?;

    while offset < file_len {
        let left = file_len - offset;
        let mut hdr = [0u8; HEADER_LEN];
        let bad = if left < HEADER_LEN as u64 {
            Some((TornReason::TruncatedHeader, true))
        } else {
            reader.read_exact(&mut hdr)?;
            match codec.parse_header(&hdr) {
                Err(reason) => {
                    codec.refuse_newer(&hdr, reason)?;
                    Some((reason, hdr.iter().all(|&b| b == 0)))
                }
                Ok(h) if left - (HEADER_LEN as u64) < h.payload_len as u64 => {
                    Some((TornReason::TruncatedPayload, true))
                }
                Ok(h) => {
                    payload.resize(h.payload_len, 0);
                    reader.read_exact(&mut payload)?;
                    if codec.frame_crc(&hdr[..CRC_HEADER_LEN], &payload) != h.expected_crc {
                        Some((TornReason::CrcMismatch, true))
                    } else if prev_seq.is_some_and(|prev| h.seq <= prev) {
                        Some((TornReason::NonMonotonicSeq, false))
                    } else {
                        prev_seq = Some(h.seq);
                        let end = offset + HEADER_LEN as u64 + h.payload_len as u64;
                        if offset < sealed_len && sealed_len < end {
                            // The sealed length must fall on a frame boundary.
                            return Ok(Some(WalDamage {
                                offset,
                                reason: TornReason::BadMagic,
                                file: None,
                            }));
                        }
                        offset = end;
                        None
                    }
                }
            }
        };
        if let Some((reason, may_be_torn)) = bad {
            // Same rule as `scan`: a bad frame is a torn append only if nothing follows it.
            let truncated = matches!(
                reason,
                TornReason::TruncatedHeader | TornReason::TruncatedPayload
            );
            let torn =
                offset >= sealed_len && may_be_torn && (truncated || rest_is_zero(&mut reader)?);
            return Ok((!torn).then_some(WalDamage {
                offset,
                reason,
                file: None,
            }));
        }
    }
    missing(offset)
}

fn rest_is_zero(reader: &mut impl Read) -> Result<bool> {
    let mut buf = [0u8; 8192];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            return Ok(true);
        }
        if buf[..n].iter().any(|&b| b != 0) {
            return Ok(false);
        }
    }
}

/// Rebuilds a damaged `wal.log` from `meta.db`, or refuses and lists what `meta.db` cannot vouch for.
///
/// Requires every branch to be unmounted ([`EpochError::Conflict`] otherwise). `meta.db` is only
/// read. The original log is copied to `recovery/wal-backup-<ns>/` before being replaced atomically.
pub fn rebuild_damaged_wal(state_dir: &Path) -> Result<WalRebuildReport> {
    if detect_wal_damage(state_dir)?.is_none() {
        return Ok(WalRebuildReport::default());
    }
    // A daemon starting after this probe blocks on `commit.lock` before it opens the log.
    let _commit_lock = acquire_commit_lock(state_dir)?;
    if Journal::any_lock_held(state_dir)? {
        return Err(EpochError::Conflict(
            "wal.log is damaged but a branch is still mounted; unmount all branches, then run `epochfs fsck`".into(),
        ));
    }
    let Some(damage) = detect_wal_damage(state_dir)? else {
        return Ok(WalRebuildReport::default());
    };
    let mut report = WalRebuildReport {
        damage: Some(damage.clone()),
        ..WalRebuildReport::default()
    };

    if damage.file.is_some() {
        return super::snapshot::rebuild_log(state_dir, report);
    }

    let wal = v2_log_path(state_dir);
    let bytes = match fs::read(&wal) {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(EpochError::Io(e)),
    };
    let salvage = salvage_frames(&bytes, &FrameCodec::V2);
    let seals = clean_unmount_seal_evidence(state_dir)?;

    let db = match MetaDb::open_read_only(state_dir.join("meta.db")) {
        Ok(db) => db,
        Err(err) => {
            report.gaps.push(format!("meta.db cannot be opened: {err}"));
            return Ok(report);
        }
    };
    report.gaps = match find_gaps(&db, &salvage, &seals) {
        Ok(gaps) => gaps,
        Err(err) => vec![format!("meta.db cannot be read completely: {err}")],
    };
    if !report.gaps.is_empty() {
        return Ok(report);
    }

    let tmp = state_dir.join("wal").join(REBUILD_TMP_NAME);
    fsutil::remove_if_exists(&tmp)?;
    let written = write_rebuilt_log(&tmp, &db, &salvage, &bytes).and_then(|counts| {
        verify_rebuilt_log(&tmp, &db, counts)?;
        Ok(counts)
    });
    let (txs, events) = match written {
        Ok(counts) => counts,
        Err(err) => {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
    };

    let stale = stale_marker_paths(state_dir)?;
    let backup_dir = back_up_originals(state_dir, &wal, &stale)?;
    fs::rename(&tmp, &wal)?;
    fsutil::fsync_dir(&state_dir.join("wal"))?;
    // Seals and watermarks hold offsets into the old log. A crash before this point leaves them
    // behind; the next `fsck` then sees a mismatch and repeats the rebuild.
    for path in &stale {
        fsutil::remove_if_exists(path)?;
    }

    report.rebuilt = true;
    report.rebuilt_txs = txs;
    report.rebuilt_events = events;
    report.backup_dir = Some(backup_dir.display().to_string());
    Ok(report)
}

pub(super) struct SalvagedFrame {
    offset: usize,
    end: usize,
    pub(super) kind: FrameKind,
    pub(super) seq: FrameSeq,
    pub(super) tx_id: TxId,
}

impl SalvagedFrame {
    pub(super) fn payload<'a>(&self, bytes: &'a [u8]) -> &'a [u8] {
        &bytes[self.offset + HEADER_LEN..self.end]
    }
}

pub(super) struct Salvage {
    pub(super) frames: Vec<SalvagedFrame>,
    /// Byte ranges without a valid frame.
    damaged: Vec<(usize, usize)>,
    /// The last damaged range is an unfinished append rather than corruption.
    torn_tail: bool,
    /// Highest transaction id known from elsewhere.
    max_tx: Option<TxId>,
}

impl Salvage {
    /// No frames, but transaction ids up to `max_tx` are taken.
    pub(super) fn with_max_tx(max_tx: TxId) -> Self {
        Self {
            frames: Vec::new(),
            damaged: Vec::new(),
            torn_tail: false,
            max_tx: (max_tx > 0).then_some(max_tx),
        }
    }
}

fn frame_at(
    bytes: &[u8],
    codec: &FrameCodec,
    offset: usize,
    prev_seq: Option<FrameSeq>,
) -> Option<SalvagedFrame> {
    let hdr: &[u8; HEADER_LEN] = bytes.get(offset..offset + HEADER_LEN)?.try_into().ok()?;
    let h = codec.parse_header(hdr).ok()?;
    let end = offset + HEADER_LEN + h.payload_len;
    let payload = bytes.get(offset + HEADER_LEN..end)?;
    if prev_seq.is_some_and(|prev| h.seq <= prev)
        || codec.frame_crc(&hdr[..CRC_HEADER_LEN], payload) != h.expected_crc
    {
        return None;
    }
    Some(SalvagedFrame {
        offset,
        end,
        kind: h.kind,
        seq: h.seq,
        tx_id: h.tx_id,
    })
}

/// Collects all valid frames, resynchronizing on the next valid frame after each damaged range.
pub(super) fn salvage_frames(bytes: &[u8], codec: &FrameCodec) -> Salvage {
    let mut frames: Vec<SalvagedFrame> = Vec::new();
    let mut damaged = Vec::new();
    let mut offset = usize::try_from(codec.first_frame()).unwrap_or(0);
    while offset < bytes.len() {
        let prev_seq = frames.last().map(|f| f.seq);
        if let Some(frame) = frame_at(bytes, codec, offset, prev_seq) {
            offset = frame.end;
            frames.push(frame);
            continue;
        }
        let next = (offset + 1..bytes.len().saturating_sub(HEADER_LEN - 1)).find(|&at| {
            bytes[at..].starts_with(&WAL_MAGIC) && frame_at(bytes, codec, at, prev_seq).is_some()
        });
        damaged.push((offset, next.unwrap_or(bytes.len())));
        offset = next.unwrap_or(bytes.len());
    }
    let torn_tail = damaged
        .last()
        .is_some_and(|&(start, end)| end == bytes.len() && is_torn_append(&bytes[start..], codec));
    Salvage {
        frames,
        damaged,
        torn_tail,
        max_tx: None,
    }
}

fn is_torn_append(tail: &[u8], codec: &FrameCodec) -> bool {
    let Some(hdr) = tail.first_chunk::<HEADER_LEN>() else {
        return true;
    };
    tail.iter().all(|&b| b == 0)
        || codec.parse_header(hdr).is_ok_and(|h| {
            tail.get(HEADER_LEN + h.payload_len..)
                .is_none_or(|rest| rest.iter().all(|&b| b == 0))
        })
}

/// Lists every reason why `meta.db` might lack something the damaged log had committed.
pub(super) fn find_gaps(
    db: &MetaDb,
    salvage: &Salvage,
    seals: &[SealEvidence],
) -> Result<Vec<String>> {
    let mut gaps = metadata_problems(db)?;
    if gaps.iter().any(|g| g.contains("integrity check")) {
        return Ok(gaps);
    }

    let max_seq = db.max_seq()?.unwrap_or(0);
    let max_tx: Option<i64> = db
        .conn()
        .query_row("SELECT MAX(tx_id) FROM events", [], |r| r.get(0))?;
    let max_tx = max_tx.and_then(|v| u64::try_from(v).ok()).unwrap_or(0);
    if let Some(applied) = db.last_applied_tx()?.filter(|&t| t > max_tx) {
        gaps.push(format!(
            "meta.db applied transactions up to {applied} but its events end at transaction {max_tx}"
        ));
    }

    // Commits that survive in the log but never reached meta.db.
    let mut last_known_offset = None;
    let mut unknown = BTreeSet::new();
    for frame in &salvage.frames {
        if db.tx_exists(frame.tx_id)? {
            last_known_offset = Some(frame.offset);
        } else if frame.kind == FrameKind::Commit && unknown.insert(frame.tx_id) {
            gaps.push(format!(
                "transaction {} is committed in wal.log (offset {}) but missing from meta.db",
                frame.tx_id, frame.offset
            ));
        }
    }

    // A damaged range is covered if a later transaction reached meta.db (seqs have no holes), or if
    // a clean unmount already verified meta.db up to the end of the range.
    let sealed_len = seals
        .iter()
        .filter(|s| s.verified_seq <= max_seq)
        .map(|s| s.wal_len)
        .max()
        .unwrap_or(0);
    let last = salvage.damaged.len().wrapping_sub(1);
    for (i, &(start, end)) in salvage.damaged.iter().enumerate() {
        let covered = last_known_offset.is_some_and(|known| known >= end)
            || end as u64 <= sealed_len
            || (i == last && salvage.torn_tail && start as u64 >= sealed_len);
        if !covered {
            gaps.push(format!(
                "wal.log bytes {start}..{end} are unreadable and may hold transactions newer than meta.db (events end at seq {max_seq})"
            ));
        }
    }

    for seal in seals {
        if seal.verified_seq > max_seq {
            gaps.push(format!(
                "branch '{}' was unmounted at seq {} but meta.db ends at seq {max_seq}",
                seal.branch, seal.verified_seq
            ));
        } else if seal.verified_seq == max_seq
            && db.compute_tree_root(&seal.branch)? != seal.tree_root
        {
            gaps.push(format!(
                "file tree of branch '{}' in meta.db differs from the one recorded at clean unmount",
                seal.branch
            ));
        }
    }

    // Reconstructs every checkpoint from the current tree and compares roots.
    gaps.extend(collect_cas_references(db, DEFAULT_LARGE_FILE_THRESHOLD, false)?.errors);
    Ok(gaps)
}

pub(super) fn write_rebuilt_log(
    tmp: &Path,
    db: &MetaDb,
    salvage: &Salvage,
    bytes: &[u8],
) -> Result<(usize, usize)> {
    let mut unfinished = unfinished_txs(db, salvage)?;
    let (mut wal, _) = WalWriter::open(tmp)?;
    let mut txs = 0usize;
    let mut events = 0usize;
    let mut current: Vec<WorkspaceEvent> = Vec::new();
    let mut after: Seq = 0;

    loop {
        let page = db.events_after(after, EVENT_PAGE)?;
        let done = page.is_empty();
        for ev in page {
            after = ev.seq;
            if current.first().is_some_and(|c| c.tx_id != ev.tx_id) {
                write_tx(&mut wal, &current, &mut unfinished, salvage, bytes)?;
                txs += 1;
                events += current.len();
                current.clear();
            }
            current.push(ev);
        }
        if done {
            break;
        }
    }
    if !current.is_empty() {
        write_tx(&mut wal, &current, &mut unfinished, salvage, bytes)?;
        txs += 1;
        events += current.len();
    }
    for frames in std::mem::take(&mut unfinished).into_values() {
        copy_frames(&mut wal, &frames, salvage, bytes)?;
    }

    // Keep ids of aborted transactions reserved: recovery events refer to them.
    if let Some(max) = salvage
        .frames
        .iter()
        .map(|f| f.tx_id)
        .max()
        .max(salvage.max_tx)
        && wal.watermark_cursor().max_tx_id.is_none_or(|t| t < max)
    {
        wal.append_frames(&[(FrameKind::Prepare, max, &[]), (FrameKind::Abort, max, &[])])?;
    }
    wal.sync()?;
    Ok((txs, events))
}

/// Transactions that were still open: kept so that the next recovery aborts them as usual, which
/// also triggers the rollback of an interrupted restore.
fn unfinished_txs(db: &MetaDb, salvage: &Salvage) -> Result<BTreeMap<TxId, Vec<usize>>> {
    let mut open: BTreeMap<TxId, Vec<usize>> = BTreeMap::new();
    for (i, frame) in salvage.frames.iter().enumerate() {
        match frame.kind {
            FrameKind::Prepare => {
                open.insert(frame.tx_id, vec![i]);
            }
            FrameKind::Seal => {}
            FrameKind::Payload | FrameKind::PayloadPart => {
                if let Some(frames) = open.get_mut(&frame.tx_id) {
                    frames.push(i);
                }
            }
            FrameKind::Commit | FrameKind::Abort => {
                open.remove(&frame.tx_id);
            }
        }
    }
    let mut out = BTreeMap::new();
    for (tx_id, frames) in open {
        if !db.tx_exists(tx_id)? {
            out.insert(tx_id, frames);
        }
    }
    Ok(out)
}

fn write_tx(
    wal: &mut WalWriter,
    events: &[WorkspaceEvent],
    unfinished: &mut BTreeMap<TxId, Vec<usize>>,
    salvage: &Salvage,
    bytes: &[u8],
) -> Result<()> {
    let tx_id = events[0].tx_id;
    while let Some(entry) = unfinished.first_entry().filter(|e| *e.key() < tx_id) {
        copy_frames(wal, &entry.remove(), salvage, bytes)?;
    }
    let payloads = events
        .iter()
        .map(encode_event)
        .collect::<Result<Vec<_>>>()?;
    let mut frames: Vec<(FrameKind, TxId, &[u8])> = Vec::with_capacity(payloads.len() + 2);
    frames.push((FrameKind::Prepare, tx_id, &[]));
    frames.extend(
        payloads
            .iter()
            .map(|p| (FrameKind::Payload, tx_id, p.as_slice())),
    );
    frames.push((FrameKind::Commit, tx_id, &[]));
    wal.append_frames(&frames).map(drop)
}

fn copy_frames(
    wal: &mut WalWriter,
    indices: &[usize],
    salvage: &Salvage,
    bytes: &[u8],
) -> Result<()> {
    let frames: Vec<_> = indices
        .iter()
        .map(|&i| &salvage.frames[i])
        .map(|f| (f.kind, f.tx_id, f.payload(bytes)))
        .collect();
    wal.append_frames(&frames).map(drop)
}

fn verify_rebuilt_log(tmp: &Path, db: &MetaDb, (txs, events): (usize, usize)) -> Result<()> {
    let rep = scan(tmp)?;
    let last_payloads: usize = rep
        .committed_tx_payloads()
        .iter()
        .map(|(_, p)| p.len())
        .sum();
    if rep.tail != TailState::Clean
        || !rep.invalid_txs.is_empty()
        || rep.committed_txs.len() != txs
        || last_payloads != events
        || events as u64 != db.event_count()?
    {
        return Err(EpochError::Storage(format!(
            "rebuilt WAL failed verification ({txs} transactions, {events} events); wal.log was left unchanged"
        )));
    }
    Ok(())
}

pub(super) fn stale_marker_paths(state_dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let watermark = state_dir.join(FSCK_WATERMARK_FILE);
    if fsutil::is_regular_file(&watermark)? {
        out.push(watermark);
    }
    let rec_dir = state_dir.join("recovery");
    if fsutil::is_real_dir(&rec_dir)? {
        for entry in fs::read_dir(&rec_dir)? {
            let path = entry?.path();
            if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".clean_unmount.json"))
                && fsutil::is_regular_file(&path)?
            {
                out.push(path);
            }
        }
    }
    Ok(out)
}

pub(super) fn back_up_originals(
    state_dir: &Path,
    wal: &Path,
    stale: &[PathBuf],
) -> Result<PathBuf> {
    let rec_dir = state_dir.join("recovery");
    fsutil::ensure_private_dir(&rec_dir, DIR_MODE)?;
    let dir = rec_dir.join(format!("wal-backup-{}", fsutil::now_unix_ns()));
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    let wal_exists = fsutil::is_regular_file(wal)?;
    for src in stale
        .iter()
        .map(PathBuf::as_path)
        .chain(wal_exists.then_some(wal))
    {
        let Some(name) = src.file_name() else {
            continue;
        };
        let dst = dir.join(name);
        fs::copy(src, &dst)?;
        fsutil::sync_existing_file(&dst)?;
        if fsutil::hash_path_blake3(src)? != fsutil::hash_path_blake3(&dst)? {
            return Err(EpochError::Storage(format!(
                "backup of {} does not match the original; wal.log was left unchanged",
                src.display()
            )));
        }
    }
    fsutil::fsync_dir(&dir)?;
    fsutil::fsync_dir(&rec_dir)?;
    Ok(dir)
}
