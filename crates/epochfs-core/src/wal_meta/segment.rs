//! v3 log segments and the `MANIFEST` that says which of them are part of the log.
//!
//! See `docs/format-v3.md`. A segment is a [`SEGMENT_HEADER_LEN`]-byte header followed by frames; all
//! but the newest end with a `Seal` frame and never change again. Everything here that writes needs
//! `wal/commit.lock`.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::failpoint;
use crate::fsutil;
use crate::model::{ContentHash, EpochError, Result, Seq, TxId};

use super::frame::{
    CRC_HEADER_LEN, FrameCodec, FrameKind, FrameSeq, HEADER_LEN, LogId, ScanReport, SegmentId,
    TailState, WalWatermarkCursor, WalWriter, scan, scan_file, scan_file_from, scan_from_watermark,
};
use super::sqlite::newer_version_error;

/// Size of a segment header; the first frame starts here.
pub const SEGMENT_HEADER_LEN: u64 = 128;
/// A segment holding at least this many bytes of frames is sealed before the next commit.
pub const SEGMENT_ROTATE_LEN: u64 = 16 * 1024 * 1024;

const HEADER_MAGIC: [u8; 8] = *b"EPOCHSEG";
const FORMAT: u32 = 3;
const HEADER_CRC_AT: usize = SEGMENT_HEADER_LEN as usize - 4;
const SEAL_PAYLOAD_LEN: usize = 56;
const SEAL_FRAME_LEN: u64 = (HEADER_LEN + SEAL_PAYLOAD_LEN) as u64;
const FILE_MODE: u32 = 0o600;
const MANIFEST_NAME: &str = "MANIFEST";
const READER_RETRIES: usize = 20;

/// `<state_dir>/wal/v3`.
pub(super) fn v3_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("wal").join("v3")
}

/// `<state_dir>/wal/wal.log`: the log of a v2 workspace, an empty directory in a v3 one.
pub(super) fn v2_log_path(state_dir: &Path) -> PathBuf {
    state_dir.join("wal").join("wal.log")
}

pub(super) fn manifest_path(state_dir: &Path) -> PathBuf {
    v3_dir(state_dir).join(MANIFEST_NAME)
}

pub(super) fn segment_name(generation: u64) -> String {
    format!("seg-{generation:020}.wal")
}

fn generation_of(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("seg-")?.strip_suffix(".wal")?;
    (digits.len() == 20).then(|| digits.parse().ok()).flatten()
}

/// Length and BLAKE3 of a file that must not change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDigest {
    pub len: u64,
    pub blake3: ContentHash,
}

impl FileDigest {
    pub(super) fn of(path: &Path) -> Result<Self> {
        let (blake3, len) = fsutil::hash_path_blake3(path)?;
        Ok(Self { len, blake3 })
    }
}

/// The snapshot a v3 workspace starts replaying from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub file: String,
    #[serde(flatten)]
    pub digest: FileDigest,
    /// Every event up to this one is in the snapshot.
    pub cut_seq: Seq,
    pub cut_tx: TxId,
}

/// Copy of the v2 files made before a migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2Backup {
    /// Directory below the state directory.
    pub dir: String,
    pub meta_db: FileDigest,
    /// Also identifies the end of the v2 log at the time of the migration.
    pub wal_log: FileDigest,
    /// Content that the backup refers to but `purge` has removed since.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub purged: Vec<ContentHash>,
}

/// What the workspace is going through.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManifestState {
    Active,
    /// Between v2 and v3; `schema_version` tells which side of the commit point.
    Migrating,
    /// Between v3 and v2, keeping all history.
    ConvertingToV2,
    /// Between v3 and v2, going back to the backup.
    RestoringBackup,
}

/// Root of the v3 log, replaced atomically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: u32,
    pub log_id: LogId,
    /// Incremented by every replacement.
    pub epoch: u64,
    pub snapshot: SnapshotRef,
    /// Lowest transaction id and frame sequence that may be used after the cut.
    pub next_tx: TxId,
    pub next_frame_seq: FrameSeq,
    /// First generation to replay; older segments are garbage.
    pub oldest_gen: u64,
    /// Incremented when `meta.db` is rebuilt, so that a process with the old file open notices.
    #[serde(default)]
    pub db_generation: u64,
    #[serde(default)]
    pub required_features: Vec<String>,
    pub state: ManifestState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub v2: Option<V2Backup>,
}

impl Manifest {
    pub(super) fn new(log_id: LogId, snapshot: SnapshotRef, state: ManifestState) -> Self {
        Self {
            format: FORMAT,
            log_id,
            epoch: 1,
            next_tx: snapshot.cut_tx + 1,
            snapshot,
            next_frame_seq: 1,
            oldest_gen: 1,
            db_generation: 0,
            required_features: Vec::new(),
            state,
            v2: None,
        }
    }

    /// Reads and verifies the manifest, `None` if there is none.
    pub(super) fn read(state_dir: &Path) -> Result<Option<Self>> {
        let path = manifest_path(state_dir);
        if !fsutil::is_regular_file(&path)? {
            return Ok(None);
        }
        Self::parse(&fs::read(&path)?).map(Some)
    }

    fn parse(bytes: &[u8]) -> Result<Self> {
        let damaged = || {
            EpochError::Storage(
                "wal/v3/MANIFEST is damaged; unmount all branches and run `epochfs fsck`".into(),
            )
        };
        // The digest line comes last, so that a truncated file never verifies.
        let body_len = bytes
            .strip_suffix(b"\n")
            .and_then(|b| b.iter().rposition(|&c| c == b'\n'))
            .ok_or_else(damaged)?
            + 1;
        let (body, digest) = bytes.split_at(body_len);
        if digest != digest_line(body).as_bytes() {
            return Err(damaged());
        }
        let raw: serde_json::Value = serde_json::from_slice(body).map_err(|_| damaged())?;
        let features = raw["required_features"].as_array();
        if raw["format"].as_u64() != Some(u64::from(FORMAT))
            || features.is_some_and(|f| !f.is_empty())
        {
            return Err(newer_version_error("this workspace"));
        }
        // The digest is right, so whatever does not parse is an encoding this release does not know.
        serde_json::from_value(raw).map_err(|_| newer_version_error("this workspace"))
    }

    /// Replaces the manifest. Success of this call is the commit point of every change to the log.
    pub(super) fn write(&self, state_dir: &Path) -> Result<()> {
        let mut bytes = serde_json::to_vec_pretty(self)?;
        bytes.push(b'\n');
        let digest = digest_line(&bytes);
        bytes.extend_from_slice(digest.as_bytes());
        fsutil::write_private_file_atomic(&manifest_path(state_dir), &bytes, FILE_MODE)
    }

    /// Writes this manifest with the next epoch.
    pub(super) fn replace(mut self, state_dir: &Path) -> Result<Self> {
        self.epoch += 1;
        self.write(state_dir)?;
        Ok(self)
    }
}

fn digest_line(body: &[u8]) -> String {
    format!("blake3:{}\n", ContentHash::of(body).to_hex())
}

/// Which log a workspace uses, without changing anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LogLayout {
    V2,
    V3(Box<Manifest>),
    /// A migration in either direction was interrupted; the next writer finishes or undoes it.
    Interrupted(Box<Manifest>),
}

impl LogLayout {
    pub(super) fn read(state_dir: &Path) -> Result<Self> {
        let Some(manifest) = Manifest::read(state_dir)? else {
            if fsutil::is_real_dir(&v2_log_path(state_dir))? {
                return Err(EpochError::Storage(
                    "wal/v3/MANIFEST is missing; unmount all branches and run `epochfs fsck`"
                        .into(),
                ));
            }
            return Ok(Self::V2);
        };
        let manifest = Box::new(manifest);
        Ok(if manifest.state == ManifestState::Active {
            Self::V3(manifest)
        } else {
            Self::Interrupted(manifest)
        })
    }
}

/// Identifies one version of the manifest file without reading it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ManifestStamp {
    len: u64,
    id: (u64, i64, i64),
}

impl ManifestStamp {
    fn read(state_dir: &Path) -> Result<Option<Self>> {
        let meta = match fs::symlink_metadata(manifest_path(state_dir)) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(EpochError::Io(e)),
        };
        #[cfg(unix)]
        let id = {
            use std::os::unix::fs::MetadataExt;
            (meta.ino(), meta.ctime(), meta.ctime_nsec())
        };
        #[cfg(not(unix))]
        let id = {
            let age = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .unwrap_or_default();
            (0, age.as_secs() as i64, i64::from(age.subsec_nanos()))
        };
        Ok(Some(Self {
            len: meta.len(),
            id,
        }))
    }
}

/// First bytes of a segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SegmentHeader {
    pub(super) id: SegmentId,
    pub(super) first_frame_seq: FrameSeq,
    pub(super) first_tx: TxId,
    pub(super) first_event_seq: Seq,
    /// Generation, file length, and content digest of the previous segment; zero if this one starts
    /// a log or replaces damaged segments.
    pub(super) prev: (u64, u64, [u8; 32]),
}

impl SegmentHeader {
    fn encode(&self) -> [u8; SEGMENT_HEADER_LEN as usize] {
        let mut buf = Vec::with_capacity(SEGMENT_HEADER_LEN as usize);
        buf.extend_from_slice(&HEADER_MAGIC);
        buf.extend_from_slice(&FORMAT.to_le_bytes());
        buf.extend_from_slice(&(SEGMENT_HEADER_LEN as u32).to_le_bytes());
        buf.extend_from_slice(&self.id.log_id.0);
        for v in [
            self.id.generation,
            self.first_frame_seq,
            self.first_tx,
            self.first_event_seq,
            self.prev.0,
            self.prev.1,
        ] {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        buf.extend_from_slice(&self.prev.2);
        buf.resize(HEADER_CRC_AT, 0);
        buf.extend_from_slice(&crc32c::crc32c(&buf).to_le_bytes());
        buf.try_into().expect("header length")
    }

    /// `None` if the bytes are not an intact header.
    fn decode(buf: &[u8; SEGMENT_HEADER_LEN as usize]) -> Result<Option<Self>> {
        let u32_at = |at: usize| u32::from_le_bytes(buf[at..at + 4].try_into().expect("4 bytes"));
        let u64_at = |at: usize| u64::from_le_bytes(buf[at..at + 8].try_into().expect("8 bytes"));
        if buf[0..8] != HEADER_MAGIC
            || u32_at(HEADER_CRC_AT) != crc32c::crc32c(&buf[..HEADER_CRC_AT])
        {
            return Ok(None);
        }
        if u32_at(8) != FORMAT || u64::from(u32_at(12)) != SEGMENT_HEADER_LEN {
            return Err(newer_version_error("a log segment of this workspace"));
        }
        Ok(Some(Self {
            id: SegmentId {
                log_id: LogId(buf[16..32].try_into().expect("16 bytes")),
                generation: u64_at(32),
            },
            first_frame_seq: u64_at(40),
            first_tx: u64_at(48),
            first_event_seq: u64_at(56),
            prev: (
                u64_at(64),
                u64_at(72),
                buf[80..112].try_into().expect("32 bytes"),
            ),
        }))
    }

    pub(super) fn codec(&self) -> FrameCodec {
        FrameCodec::segment(self.id, SEGMENT_HEADER_LEN)
    }

    pub(super) fn path(&self, state_dir: &Path) -> PathBuf {
        v3_dir(state_dir).join(segment_name(self.id.generation))
    }

    /// Creates the file of this segment, replacing a leftover without confirmed data.
    pub(super) fn create(&self, state_dir: &Path) -> Result<()> {
        let dir = v3_dir(state_dir);
        let tmp = dir.join(format!("{}.tmp", segment_name(self.id.generation)));
        fsutil::remove_if_exists(&tmp)?;
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(FILE_MODE);
        }
        let mut file = opts.open(&tmp)?;
        file.write_all(&self.encode())?;
        file.sync_all()?;
        failpoint::hit(failpoint::SEGMENT_TMP_WRITTEN);
        fs::rename(&tmp, self.path(state_dir))?;
        failpoint::hit(failpoint::SEGMENT_RENAMED);
        fsutil::fsync_dir(&dir)
    }

    /// Reads the header of the file at `path` whatever log it belongs to, `None` if it is damaged.
    pub(super) fn read_any(path: &Path) -> Result<Option<Self>> {
        let mut buf = [0u8; SEGMENT_HEADER_LEN as usize];
        match File::open(path)?.read_exact(&mut buf) {
            Ok(()) => Self::decode(&buf),
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => Ok(None),
            Err(e) => Err(EpochError::Io(e)),
        }
    }

    /// Reads the header of the segment `id`.
    pub(super) fn read(state_dir: &Path, id: SegmentId) -> Result<Self> {
        let path = v3_dir(state_dir).join(segment_name(id.generation));
        let damaged = || segment_error(id.generation, "has a damaged header");
        if !fsutil::is_regular_file(&path)? {
            // Kept distinguishable: a reader without a lock may meet a segment being deleted.
            return Err(EpochError::NotFound(format!(
                "log segment {} is missing",
                id.generation
            )));
        }
        match Self::read_any(&path)? {
            Some(h) if h.id == id => Ok(h),
            _ => Err(damaged()),
        }
    }
}

pub(super) fn segment_error(generation: u64, what: &str) -> EpochError {
    EpochError::Storage(format!(
        "log segment {generation} {what}; unmount all branches and run `epochfs fsck`"
    ))
}

/// Content of a `Seal` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Seal {
    /// Last event in this segment or before it.
    pub(super) last_event_seq: Seq,
    /// Highest transaction id used so far.
    pub(super) max_tx: TxId,
    frames: u64,
    /// BLAKE3 of the file up to the `Seal` frame.
    digest: [u8; 32],
    /// Sequence of the `Seal` frame itself.
    frame_seq: FrameSeq,
    file_len: u64,
}

impl Seal {
    fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SEAL_PAYLOAD_LEN);
        for v in [self.last_event_seq, self.max_tx, self.frames] {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        buf.extend_from_slice(&self.digest);
        buf
    }

    fn decode(payload: &[u8], frame_seq: FrameSeq, file_len: u64) -> Option<Self> {
        if payload.len() != SEAL_PAYLOAD_LEN {
            return None;
        }
        let u64_at = |at: usize| u64::from_le_bytes(payload[at..at + 8].try_into().expect("8"));
        Some(Self {
            last_event_seq: u64_at(0),
            max_tx: u64_at(8),
            frames: u64_at(16),
            digest: payload[24..].try_into().ok()?,
            frame_seq,
            file_len,
        })
    }

    /// Reads the seal at the end of a finished segment without looking at the rest of it.
    pub(super) fn read(state_dir: &Path, header: &SegmentHeader) -> Result<Self> {
        let damaged = || segment_error(header.id.generation, "has no valid seal");
        let mut file = File::open(header.path(state_dir))?;
        let file_len = file.metadata()?.len();
        if file_len < SEGMENT_HEADER_LEN + SEAL_FRAME_LEN {
            return Err(damaged());
        }
        file.seek(SeekFrom::Start(file_len - SEAL_FRAME_LEN))?;
        let mut hdr = [0u8; HEADER_LEN];
        let mut payload = [0u8; SEAL_PAYLOAD_LEN];
        file.read_exact(&mut hdr)?;
        file.read_exact(&mut payload)?;
        let codec = header.codec();
        let parsed = match codec.parse_header(&hdr) {
            Ok(h) => h,
            Err(reason) => {
                codec.refuse_newer(&hdr, reason)?;
                return Err(damaged());
            }
        };
        if parsed.kind != FrameKind::Seal
            || parsed.payload_len != SEAL_PAYLOAD_LEN
            || codec.frame_crc(&hdr[..CRC_HEADER_LEN], &payload) != parsed.expected_crc
        {
            return Err(damaged());
        }
        Self::decode(&payload, parsed.seq, file_len).ok_or_else(damaged)
    }

    /// Header of the segment after the one that this seal ends.
    fn next_header(&self, id: SegmentId) -> SegmentHeader {
        SegmentHeader {
            id: SegmentId {
                log_id: id.log_id,
                generation: id.generation + 1,
            },
            first_frame_seq: self.frame_seq + 1,
            first_tx: self.max_tx + 1,
            first_event_seq: self.last_event_seq + 1,
            prev: (id.generation, self.file_len, self.digest),
        }
    }
}

/// Generations on disk from `oldest` on, checked to be without holes.
pub(super) fn live_generations(state_dir: &Path, oldest: u64) -> Result<Vec<u64>> {
    let mut gens = Vec::new();
    for entry in fs::read_dir(v3_dir(state_dir))? {
        if let Some(generation) = entry?.file_name().to_str().and_then(generation_of)
            && generation >= oldest
        {
            gens.push(generation);
        }
    }
    gens.sort_unstable();
    if gens.first() != Some(&oldest) {
        return Err(EpochError::NotFound(format!(
            "log segment {oldest} is missing"
        )));
    }
    if let Some(pair) = gens.windows(2).find(|w| w[1] != w[0] + 1) {
        return Err(EpochError::NotFound(format!(
            "log segment {} is missing",
            pair[0] + 1
        )));
    }
    Ok(gens)
}

/// Ids of all segments from `manifest.oldest_gen` on.
pub(super) fn segment_ids(state_dir: &Path, manifest: &Manifest) -> Result<Vec<SegmentId>> {
    Ok(live_generations(state_dir, manifest.oldest_gen)?
        .into_iter()
        .map(|generation| SegmentId {
            log_id: manifest.log_id,
            generation,
        })
        .collect())
}

/// Checks that `next` was created as the successor of the finished segment `header`.
pub(super) fn check_successor(
    state_dir: &Path,
    header: &SegmentHeader,
    next: &SegmentHeader,
) -> Result<Seal> {
    let seal = Seal::read(state_dir, header)?;
    if *next != seal.next_header(header.id) {
        return Err(segment_error(
            next.id.generation,
            "does not continue the one before",
        ));
    }
    Ok(seal)
}

/// Fully scans a finished segment, also comparing its digest.
pub(super) fn scan_sealed(state_dir: &Path, header: &SegmentHeader) -> Result<ScanReport> {
    let generation = header.id.generation;
    let seal = Seal::read(state_dir, header)?;
    let path = header.path(state_dir);
    let report = scan_file(&path, &header.codec())?;
    if report.tail != TailState::Clean || !report.is_sealed() {
        let what = format!("is damaged ({:?})", report.tail);
        return Err(segment_error(generation, &what));
    }
    if report.frames.len() as u64 != seal.frames + 1
        || !report.incomplete_txs.is_empty()
        || !report.invalid_txs.is_empty()
        || digest_prefix(&path, seal.file_len - SEAL_FRAME_LEN)? != seal.digest
    {
        return Err(segment_error(generation, "does not match its seal"));
    }
    Ok(report)
}

fn digest_prefix(path: &Path, len: u64) -> Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    let mut reader = File::open(path)?.take(len);
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        match reader.read(&mut buf)? {
            0 => return Ok(*hasher.finalize().as_bytes()),
            n => hasher.update(&buf[..n]),
        };
    }
}

/// Result of reading the log: finished segments that had to be replayed, then the newest file.
pub(super) struct LogScan {
    pub(super) sealed: Vec<ScanReport>,
    pub(super) tail: ScanReport,
    /// `tail` starts at the given cursor instead of at the first frame.
    pub(super) used_cursor: bool,
    /// Last event sequence before `tail`'s segment; 0 for v2.
    pub(super) prior_event_seq: Seq,
}

impl LogScan {
    pub(super) fn reports(&self) -> impl Iterator<Item = &ScanReport> {
        self.sealed.iter().chain(std::iter::once(&self.tail))
    }

    pub(super) fn frame_count(&self) -> usize {
        self.reports().map(|r| r.frames.len()).sum()
    }

    pub(super) fn committed_txs(&self) -> impl Iterator<Item = TxId> + '_ {
        self.reports().flat_map(|r| r.committed_txs.iter().copied())
    }
}

/// Reads the log without changing it, `None` if there is no log yet.
///
/// Finished segments are read only if `materialized` (the highest event in `meta.db`) does not cover
/// them. `cursor` allows skipping verified frames of the newest file.
pub(super) fn scan_log(
    state_dir: &Path,
    materialized: Option<Seq>,
    cursor: Option<WalWatermarkCursor>,
) -> Result<Option<LogScan>> {
    let mut retries = READER_RETRIES;
    loop {
        let res = match LogLayout::read(state_dir)? {
            LogLayout::V2 => return scan_v2(state_dir, cursor),
            LogLayout::V3(m) => scan_v3(state_dir, &m, materialized, cursor),
            LogLayout::Interrupted(m) => return Err(interrupted_error(m.state)),
        };
        match res {
            // A reader does not always hold a lock, and a snapshot may delete segments meanwhile.
            Err(EpochError::NotFound(_)) if retries > 0 => {
                retries -= 1;
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            Err(EpochError::NotFound(msg)) => {
                return Err(EpochError::Storage(format!(
                    "{msg}; unmount all branches and run `epochfs fsck`"
                )));
            }
            other => return other.map(Some),
        }
    }
}

pub(super) fn interrupted_error(state: ManifestState) -> EpochError {
    let what = match state {
        ManifestState::Migrating => "a migration to format 3",
        _ => "a conversion back to format 2",
    };
    EpochError::Conflict(format!(
        "{what} was interrupted; run `epochfs migrate` again or mount the workspace to finish it"
    ))
}

fn scan_v2(state_dir: &Path, cursor: Option<WalWatermarkCursor>) -> Result<Option<LogScan>> {
    let path = v2_log_path(state_dir);
    match fs::symlink_metadata(&path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            return Err(EpochError::Storage(format!(
                "WAL path must be a regular non-symlink file: {}",
                path.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(EpochError::Io(e)),
    }
    let delta = match cursor {
        Some(c) => scan_from_watermark(&path, c)?,
        None => None,
    };
    let used_cursor = delta.is_some();
    Ok(Some(LogScan {
        sealed: Vec::new(),
        tail: match delta {
            Some(r) => r,
            None => scan(&path)?,
        },
        used_cursor,
        prior_event_seq: 0,
    }))
}

fn scan_v3(
    state_dir: &Path,
    manifest: &Manifest,
    materialized: Option<Seq>,
    cursor: Option<WalWatermarkCursor>,
) -> Result<LogScan> {
    let (sealed, header) = scan_finished(state_dir, manifest, materialized)?;
    let path = header.path(state_dir);
    let delta = match cursor {
        Some(c) => scan_file_from(&path, &header.codec(), c)?,
        None => None,
    };
    let used_cursor = delta.is_some();
    Ok(LogScan {
        sealed,
        tail: match delta {
            Some(r) => r,
            None => scan_file(&path, &header.codec())?,
        },
        used_cursor,
        prior_event_seq: header.first_event_seq - 1,
    })
}

/// Checks the chain of finished segments and scans those that `materialized` does not cover. Returns
/// their reports and the header of the newest segment.
fn scan_finished(
    state_dir: &Path,
    manifest: &Manifest,
    materialized: Option<Seq>,
) -> Result<(Vec<ScanReport>, SegmentHeader)> {
    let ids = segment_ids(state_dir, manifest)?;
    let mut header = SegmentHeader::read(state_dir, ids[0])?;
    if header.first_event_seq != manifest.snapshot.cut_seq + 1 {
        return Err(segment_error(
            manifest.oldest_gen,
            "does not continue the snapshot",
        ));
    }
    let mut reports = Vec::new();
    for &id in &ids[1..] {
        let next = SegmentHeader::read(state_dir, id)?;
        let seal = check_successor(state_dir, &header, &next)?;
        if materialized.unwrap_or(0) < seal.last_event_seq {
            reports.push(scan_sealed(state_dir, &header)?);
        }
        header = next;
    }
    Ok((reports, header))
}

/// The open end of a v3 log, next to the [`WalWriter`] of its newest segment.
pub(super) struct SegmentedLog {
    pub(super) manifest: Manifest,
    stamp: Option<ManifestStamp>,
    pub(super) header: SegmentHeader,
}

/// What [`SegmentedLog::open`] found.
pub(super) struct OpenedLog {
    pub(super) log: SegmentedLog,
    pub(super) wal: WalWriter,
    pub(super) scan: LogScan,
}

/// Result of comparing the manifest with the one a [`SegmentedLog`] was opened with.
pub(super) enum LogChange {
    None,
    /// The segment being written was superseded by a snapshot; reopen the log.
    Reopen(Box<Manifest>),
}

impl SegmentedLog {
    /// Opens the newest segment for writing, repairing a torn tail and creating the successor of a
    /// segment that was sealed right before a crash.
    pub(super) fn open(
        state_dir: &Path,
        manifest: Manifest,
        materialized: Option<Seq>,
        cursor: Option<WalWatermarkCursor>,
    ) -> Result<OpenedLog> {
        let stamp = ManifestStamp::read(state_dir)?;
        let (mut sealed, mut header) =
            scan_finished(state_dir, &manifest, materialized).map_err(|e| match e {
                EpochError::NotFound(msg) => EpochError::Storage(format!(
                    "{msg}; unmount all branches and run `epochfs fsck`"
                )),
                other => other,
            })?;
        let (mut wal, mut tail, mut used_cursor) = open_segment(state_dir, &header, cursor)?;
        if tail.is_sealed() {
            let next = Seal::read(state_dir, &header)?.next_header(header.id);
            next.create(state_dir)?;
            header = next;
            if used_cursor {
                // Whoever needs the frames before the cursor gets them from this report.
                used_cursor = false;
            }
            sealed.push(tail);
            (wal, tail, _) = open_segment(state_dir, &header, None)?;
        }
        let prior_event_seq = header.first_event_seq - 1;
        Ok(OpenedLog {
            log: Self {
                manifest,
                stamp,
                header,
            },
            wal,
            scan: LogScan {
                sealed,
                tail,
                used_cursor,
                prior_event_seq,
            },
        })
    }

    /// Notices snapshots, rebuilds of `meta.db`, and format changes by other processes. One `lstat`
    /// if nothing happened.
    pub(super) fn check_manifest(&mut self, state_dir: &Path) -> Result<LogChange> {
        let stamp = ManifestStamp::read(state_dir)?;
        if stamp == self.stamp {
            return Ok(LogChange::None);
        }
        let changed = || {
            EpochError::Conflict(
                "the workspace format was changed by another process; reopen the workspace".into(),
            )
        };
        let manifest = Manifest::read(state_dir)?.ok_or_else(changed)?;
        if manifest.log_id != self.manifest.log_id
            || manifest.db_generation != self.manifest.db_generation
            || manifest.state != ManifestState::Active
        {
            return Err(changed());
        }
        if manifest.oldest_gen > self.header.id.generation {
            return Ok(LogChange::Reopen(Box::new(manifest)));
        }
        self.manifest = manifest;
        self.stamp = stamp;
        Ok(LogChange::None)
    }

    /// Bytes of finished segments; files that vanish meanwhile count as 0.
    pub(super) fn sealed_len(&self, state_dir: &Path) -> u64 {
        (self.manifest.oldest_gen..self.header.id.generation)
            .filter_map(|g| fs::metadata(v3_dir(state_dir).join(segment_name(g))).ok())
            .map(|m| m.len())
            .sum()
    }

    /// After `wal` reported a sealed segment: opens the next one, creating it if the sealing process
    /// did not get that far. The report covers the whole new segment.
    pub(super) fn advance(&mut self, state_dir: &Path, wal: &mut WalWriter) -> Result<ScanReport> {
        let next = Seal::read(state_dir, &self.header)?.next_header(self.header.id);
        if fsutil::is_regular_file(&next.path(state_dir))? {
            if SegmentHeader::read(state_dir, next.id)? != next {
                return Err(segment_error(
                    next.id.generation,
                    "does not continue the one before",
                ));
            }
        } else {
            next.create(state_dir)?;
        }
        let (writer, report, _) = open_segment(state_dir, &next, None)?;
        *wal = writer;
        self.header = next;
        Ok(report)
    }

    /// Seals the current segment and starts the next one. `next_event_seq` is the lowest event
    /// sequence not used yet. Needs [`WalWriter::is_quiescent`].
    pub(super) fn rotate(
        &mut self,
        state_dir: &Path,
        wal: &mut WalWriter,
        next_event_seq: Seq,
    ) -> Result<()> {
        let pos = wal.position();
        let (frame_seq, next_tx) = wal.next_ids();
        let len = wal.watermark_cursor().valid_len;
        let seal = Seal {
            last_event_seq: next_event_seq - 1,
            max_tx: next_tx - 1,
            frames: count_frames(wal.path(), &self.header.codec())?,
            digest: digest_prefix(wal.path(), len)?,
            frame_seq,
            file_len: len + SEAL_FRAME_LEN,
        };
        if let Err(err) = wal.append_seal(&seal.encode()) {
            wal.rollback(pos)?;
            return Err(err);
        }
        failpoint::hit(failpoint::SEGMENT_SEAL_WRITTEN);
        wal.sync()?;
        failpoint::hit(failpoint::SEGMENT_SEALED);
        let next = seal.next_header(self.header.id);
        next.create(state_dir)?;
        (*wal, _, _) = open_segment(state_dir, &next, None)?;
        self.header = next;
        Ok(())
    }
}

fn open_segment(
    state_dir: &Path,
    header: &SegmentHeader,
    cursor: Option<WalWatermarkCursor>,
) -> Result<(WalWriter, ScanReport, bool)> {
    WalWriter::open_with_codec(
        &header.path(state_dir),
        header.codec(),
        (header.first_frame_seq, header.first_tx),
        cursor,
    )
}

/// Counts frames by walking their headers; the checksums are verified when the segment is read.
fn count_frames(path: &Path, codec: &FrameCodec) -> Result<u64> {
    let mut reader = std::io::BufReader::new(File::open(path)?);
    let len = reader.get_ref().metadata()?.len();
    let mut offset = reader.seek(SeekFrom::Start(SEGMENT_HEADER_LEN))?;
    let mut frames = 0;
    while offset < len {
        let mut hdr = [0u8; HEADER_LEN];
        reader.read_exact(&mut hdr)?;
        let parsed = codec.parse_header(&hdr).map_err(|reason| {
            EpochError::Storage(format!(
                "log segment damaged at offset {offset}: {reason:?}"
            ))
        })?;
        reader.seek_relative(parsed.payload_len as i64)?;
        offset += HEADER_LEN as u64 + parsed.payload_len as u64;
        frames += 1;
    }
    Ok(frames)
}
