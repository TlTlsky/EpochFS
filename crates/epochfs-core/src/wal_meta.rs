//! Day 1–2 & Day 7 (§7.1): Binary CRC32C WAL frames, SQLite WAL index (`meta.db`), crash recovery, and `fsck`.
//!
//! # Day-1 Binary WAL Frame Layout (`wal.log`)
//!
//! Every frame is little-endian and begins with a fixed 32-byte header followed by `payload_len`
//! payload bytes (`payload_len <= 16 MiB`):
//!
//! ```text
//! Offset  Size  Field        Description
//! ------  ----  -----------  ---------------------------------------------------------------
//! 0x00       4  magic        ASCII `b"EPWL"` (`0x4C_57_50_45` as little-endian `u32`)
//! 0x04       1  version      Format version, currently `1`
//! 0x05       1  kind         Frame kind: `1` Prepare, `2` Payload, `3` Commit, `4` Abort
//! 0x06       2  reserved     Must be `0`
//! 0x08       8  seq          Strictly increasing per-file frame sequence number (`Seq`)
//! 0x10       8  tx_id        Logical transaction identifier (`TxId`)
//! 0x18       4  payload_len  Payload byte length (`<= 16 * 1024 * 1024`)
//! 0x1C       4  crc32c       CRC32C (Castagnoli) over header bytes `[0..28]` + `payload`
//! 0x20       N  payload      Raw payload bytes (`N = payload_len`)
//! ```
//!
//! [`scan`] reads frames from offset 0 until EOF or the first corrupt/torn frame, returning all
//! valid preceding frames, `valid_len`, `tail` status, and committed vs. incomplete transactions.
//! [`WalWriter::open`] creates missing directories (`0700`) and file (`0600`), truncates any torn
//! tail back to `valid_len` with `fsync`, and resumes `seq` / `tx_id` numbering after the last
//! valid frame.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::model::{EpochError, Result, Seq, TxId, WorkspaceEvent};

/// 4-byte frame magic (`b"EPWL"`).
pub const WAL_MAGIC: [u8; 4] = *b"EPWL";

/// Current binary WAL frame format version.
pub const WAL_VERSION: u8 = 1;

/// Fixed binary frame header size in bytes.
pub const HEADER_LEN: usize = 32;

/// Number of header bytes covered by the frame CRC32C (`magic` through `payload_len`).
const CRC_HEADER_LEN: usize = 28;

/// Maximum permitted frame payload size (16 MiB).
pub const MAX_PAYLOAD_LEN: usize = 16 * 1024 * 1024;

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
    pub seq: Seq,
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
    CrcMismatch,
    NonMonotonicSeq,
    OversizedPayload,
}

/// Tail integrity state observed when scanning a WAL file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TailState {
    Clean,
    Torn { offset: u64, reason: TornReason },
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
}

struct ParsedHeader {
    kind_raw: u8,
    reserved: u16,
    seq: Seq,
    tx_id: TxId,
    payload_len: usize,
    expected_crc: u32,
}

#[derive(Default)]
struct TxTracker {
    saw_prepare: bool,
    saw_commit: bool,
    saw_abort: bool,
}

/// Scans a WAL file from offset 0 until EOF or the first invalid/torn frame.
pub fn scan(path: impl AsRef<Path>) -> Result<ScanReport> {
    let mut file = File::open(path.as_ref())?;
    scan_open_file(&mut file)
}

/// Serializes a [`WorkspaceEvent`] into JSON bytes for a WAL `Payload` frame.
pub fn encode_event(event: &WorkspaceEvent) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(event)?)
}

/// Deserializes a [`WorkspaceEvent`] from a WAL `Payload` frame's bytes.
pub fn decode_event(bytes: &[u8]) -> Result<WorkspaceEvent> {
    Ok(serde_json::from_slice(bytes)?)
}

/// Append-only binary WAL writer with torn-tail recovery on open.
pub struct WalWriter {
    path: PathBuf,
    file: File,
    next_seq: Seq,
    next_tx_id: TxId,
}

impl WalWriter {
    /// Opens or creates a WAL file, repairs any torn tail via truncate + `fsync`, and returns the
    /// writer alongside the pre-truncation [`ScanReport`].
    pub fn open(path: impl AsRef<Path>) -> Result<(Self, ScanReport)> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            ensure_dir_0700(parent)?;
        }

        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&path)?;

        let report = scan_open_file(&mut file)?;
        if matches!(report.tail, TailState::Torn { .. }) {
            file.set_len(report.valid_len)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(report.valid_len))?;

        let next_seq = report.frames.last().map_or(1, |f| f.seq + 1);
        let next_tx_id = report
            .frames
            .iter()
            .map(|f| f.tx_id)
            .max()
            .map_or(1, |m| m + 1);

        let writer = Self {
            path,
            file,
            next_seq,
            next_tx_id,
        };
        Ok((writer, report))
    }

    /// Returns the filesystem path of the opened WAL file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Allocates and returns the next monotonically increasing transaction id.
    pub fn next_tx_id(&mut self) -> TxId {
        let id = self.next_tx_id;
        self.next_tx_id += 1;
        id
    }

    /// Appends a single WAL frame without calling `fsync`, returning its assigned `Seq`.
    pub fn append(&mut self, kind: FrameKind, tx_id: TxId, payload: &[u8]) -> Result<Seq> {
        if payload.len() > MAX_PAYLOAD_LEN {
            return Err(EpochError::InvalidArgument(format!(
                "WAL payload length {} exceeds maximum {MAX_PAYLOAD_LEN}",
                payload.len()
            )));
        }

        let seq = self.next_seq;
        let frame_bytes = encode_frame(kind, seq, tx_id, payload);
        self.file.write_all(&frame_bytes)?;

        self.next_seq += 1;
        if tx_id >= self.next_tx_id {
            self.next_tx_id = tx_id + 1;
        }
        Ok(seq)
    }

    /// Flushes OS buffers for this WAL file to durable storage (`fsync`).
    pub fn sync(&self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
    }

    /// Writes `Prepare`, one `Payload` frame per entry, `Commit`, and calls `fsync`.
    pub fn append_tx(&mut self, payloads: &[Vec<u8>]) -> Result<TxId> {
        for payload in payloads {
            if payload.len() > MAX_PAYLOAD_LEN {
                return Err(EpochError::InvalidArgument(format!(
                    "WAL payload length {} exceeds maximum {MAX_PAYLOAD_LEN}",
                    payload.len()
                )));
            }
        }

        let tx_id = self.next_tx_id();
        self.append(FrameKind::Prepare, tx_id, &[])?;
        for payload in payloads {
            self.append(FrameKind::Payload, tx_id, payload)?;
        }
        self.append(FrameKind::Commit, tx_id, &[])?;
        self.sync()?;
        Ok(tx_id)
    }
}

fn scan_open_file(file: &mut File) -> Result<ScanReport> {
    let file_len = file.metadata()?.len();
    file.seek(SeekFrom::Start(0))?;

    let mut frames = Vec::new();
    let mut offset: u64 = 0;
    let mut prev_seq: Option<Seq> = None;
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
        if let Err(err) = file.read_exact(&mut hdr) {
            if err.kind() == ErrorKind::UnexpectedEof {
                tail = TailState::Torn {
                    offset,
                    reason: TornReason::TruncatedHeader,
                };
                break;
            }
            return Err(err.into());
        }

        let parsed = match parse_header(&hdr) {
            Ok(parsed) => parsed,
            Err(reason) => {
                tail = TailState::Torn { offset, reason };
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
        if let Err(err) = file.read_exact(&mut payload) {
            if err.kind() == ErrorKind::UnexpectedEof {
                tail = TailState::Torn {
                    offset,
                    reason: TornReason::TruncatedPayload,
                };
                break;
            }
            return Err(err.into());
        }

        let actual_crc = compute_frame_crc(&hdr[..CRC_HEADER_LEN], &payload);
        if actual_crc != parsed.expected_crc {
            tail = TailState::Torn {
                offset,
                reason: TornReason::CrcMismatch,
            };
            break;
        }

        let Some(kind) = FrameKind::from_u8(parsed.kind_raw) else {
            tail = TailState::Torn {
                offset,
                reason: TornReason::BadVersion,
            };
            break;
        };
        if parsed.reserved != 0 {
            tail = TailState::Torn {
                offset,
                reason: TornReason::BadVersion,
            };
            break;
        }

        if prev_seq.is_some_and(|prev| parsed.seq <= prev) {
            tail = TailState::Torn {
                offset,
                reason: TornReason::NonMonotonicSeq,
            };
            break;
        }

        prev_seq = Some(parsed.seq);
        offset += HEADER_LEN as u64 + parsed.payload_len as u64;
        frames.push(WalFrame {
            kind,
            seq: parsed.seq,
            tx_id: parsed.tx_id,
            payload,
        });
    }

    let (committed_txs, incomplete_txs) = classify_transactions(&frames);
    Ok(ScanReport {
        frames,
        valid_len: offset,
        file_len,
        tail,
        committed_txs,
        incomplete_txs,
    })
}

fn parse_header(hdr: &[u8; HEADER_LEN]) -> std::result::Result<ParsedHeader, TornReason> {
    if hdr[0..4] != WAL_MAGIC {
        return Err(TornReason::BadMagic);
    }
    if hdr[4] != WAL_VERSION {
        return Err(TornReason::BadVersion);
    }

    let payload_len = u32::from_le_bytes(hdr[24..28].try_into().expect("4 bytes")) as usize;
    if payload_len > MAX_PAYLOAD_LEN {
        return Err(TornReason::OversizedPayload);
    }

    Ok(ParsedHeader {
        kind_raw: hdr[5],
        reserved: u16::from_le_bytes(hdr[6..8].try_into().expect("2 bytes")),
        seq: u64::from_le_bytes(hdr[8..16].try_into().expect("8 bytes")),
        tx_id: u64::from_le_bytes(hdr[16..24].try_into().expect("8 bytes")),
        payload_len,
        expected_crc: u32::from_le_bytes(hdr[28..32].try_into().expect("4 bytes")),
    })
}

fn encode_frame(kind: FrameKind, seq: Seq, tx_id: TxId, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(HEADER_LEN + payload.len());
    buf.extend_from_slice(&WAL_MAGIC);
    buf.push(WAL_VERSION);
    buf.push(kind as u8);
    buf.extend_from_slice(&0u16.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&tx_id.to_le_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    let crc = compute_frame_crc(&buf[..CRC_HEADER_LEN], payload);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn compute_frame_crc(header_prefix: &[u8], payload: &[u8]) -> u32 {
    let crc = crc32c::crc32c(header_prefix);
    crc32c::crc32c_append(crc, payload)
}

fn classify_transactions(frames: &[WalFrame]) -> (Vec<TxId>, Vec<TxId>) {
    let mut txs: BTreeMap<TxId, TxTracker> = BTreeMap::new();
    for frame in frames {
        let entry = txs.entry(frame.tx_id).or_default();
        match frame.kind {
            FrameKind::Prepare => entry.saw_prepare = true,
            FrameKind::Payload => {}
            FrameKind::Commit => entry.saw_commit = true,
            FrameKind::Abort => entry.saw_abort = true,
        }
    }

    let mut committed = Vec::new();
    let mut incomplete = Vec::new();
    for (tx_id, state) in txs {
        if state.saw_prepare && state.saw_commit && !state.saw_abort {
            committed.push(tx_id);
        } else if state.saw_prepare && !state.saw_commit && !state.saw_abort {
            incomplete.push(tx_id);
        }
    }
    (committed, incomplete)
}

fn ensure_dir_0700(dir: &Path) -> Result<()> {
    if dir.as_os_str().is_empty() || dir.exists() {
        return Ok(());
    }
    if let Some(parent) = dir.parent() {
        ensure_dir_0700(parent)?;
    }
    match fs::create_dir(dir) {
        Ok(()) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        ActorId, BranchId, ConflictStatus, ContentHash, EventMeta, EvidenceSource, FileKind,
        FileState, InodeId, OpKind, RelPath, SessionId, ToolContext, TrustLevel,
    };
    use tempfile::tempdir;

    fn sample_event(seq: Seq, tx_id: TxId, path: &str, body: &[u8]) -> WorkspaceEvent {
        let hash = ContentHash::of(body);
        WorkspaceEvent {
            seq,
            tx_id,
            timestamp_ns: 1_700_000_000_000_000_000 + seq as i64,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s1"),
            tool: ToolContext {
                tool_name: "write_file".into(),
                pid: 4321,
                ppid: 1000,
                exe_basename: "language_server".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Write,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new(path).unwrap(),
            dst_path: None,
            inode_id: InodeId(100 + seq),
            before_state: FileState::default(),
            after_state: FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: body.len() as u64,
                mode: 0o644,
                content_hash: Some(hash),
            },
            meta: EventMeta {
                coalesced_count: 1,
                conflict_status: ConflictStatus::None,
                audit_reason: None,
                git_head_before: Some("abc123".into()),
                git_head_after: Some("abc123".into()),
            },
        }
    }

    #[test]
    fn empty_file_scans_clean_with_zero_frames() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        File::create(&wal_path).unwrap();

        let report = scan(&wal_path).unwrap();
        assert!(report.frames.is_empty());
        assert_eq!(report.valid_len, 0);
        assert_eq!(report.file_len, 0);
        assert_eq!(report.tail, TailState::Clean);
        assert!(report.committed_txs.is_empty());
        assert!(report.incomplete_txs.is_empty());
    }

    #[test]
    fn committed_tx_roundtrip_with_workspace_events() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal/wal.log");

        let (mut writer, init_report) = WalWriter::open(&wal_path).unwrap();
        assert_eq!(init_report.tail, TailState::Clean);
        assert!(init_report.frames.is_empty());

        let ev1 = sample_event(1, 1, "src/lib.rs", b"pub fn one() {}");
        let ev2 = sample_event(2, 1, "src/main.rs", b"fn main() {}");
        let payloads = vec![encode_event(&ev1).unwrap(), encode_event(&ev2).unwrap()];

        let tx_id = writer.append_tx(&payloads).unwrap();
        assert_eq!(tx_id, 1);

        let report = scan(&wal_path).unwrap();
        assert_eq!(report.tail, TailState::Clean);
        assert_eq!(report.valid_len, report.file_len);
        assert_eq!(report.frames.len(), 4);
        assert_eq!(report.committed_txs, vec![1]);
        assert!(report.incomplete_txs.is_empty());

        assert_eq!(report.frames[0].kind, FrameKind::Prepare);
        assert_eq!(report.frames[1].kind, FrameKind::Payload);
        assert_eq!(report.frames[2].kind, FrameKind::Payload);
        assert_eq!(report.frames[3].kind, FrameKind::Commit);

        assert_eq!(decode_event(&report.frames[1].payload).unwrap(), ev1);
        assert_eq!(decode_event(&report.frames[2].payload).unwrap(), ev2);
    }

    #[test]
    fn torn_tail_every_cut_point_inside_last_frame() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

        let ev1 = sample_event(1, 1, "a.txt", b"alpha");
        writer.append_tx(&[encode_event(&ev1).unwrap()]).unwrap();
        let last_start = fs::metadata(&wal_path).unwrap().len();

        let last_payload = b"final-frame-payload-bytes-for-every-cut-test";
        let tx2 = writer.next_tx_id();
        writer
            .append(FrameKind::Payload, tx2, last_payload)
            .unwrap();
        writer.sync().unwrap();

        let full_bytes = fs::read(&wal_path).unwrap();
        let full_len = full_bytes.len() as u64;
        let expected_valid_frames = 3; // Prepare + Payload + Commit of tx1
        assert_eq!(
            full_len - last_start,
            (HEADER_LEN + last_payload.len()) as u64
        );

        let copy_path = dir.path().join("torn_copy.log");
        for cut in (last_start + 1)..full_len {
            fs::write(&copy_path, &full_bytes[..cut as usize]).unwrap();
            let report = scan(&copy_path).unwrap();
            assert_eq!(
                report.frames.len(),
                expected_valid_frames,
                "cut={cut} should keep n-1 frames"
            );
            assert_eq!(report.valid_len, last_start, "cut={cut}");
            assert_eq!(report.file_len, cut, "cut={cut}");
            let expected_reason = if cut - last_start < HEADER_LEN as u64 {
                TornReason::TruncatedHeader
            } else {
                TornReason::TruncatedPayload
            };
            assert_eq!(
                report.tail,
                TailState::Torn {
                    offset: last_start,
                    reason: expected_reason,
                },
                "cut={cut}"
            );
        }
    }

    #[test]
    fn flipped_payload_byte_reports_crc_mismatch_at_frame_offset() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

        let tx1 = writer.next_tx_id();
        writer.append(FrameKind::Prepare, tx1, &[]).unwrap();
        let frame2_offset = fs::metadata(&wal_path).unwrap().len();
        writer
            .append(FrameKind::Payload, tx1, b"hello world payload")
            .unwrap();
        writer.append(FrameKind::Commit, tx1, &[]).unwrap();
        writer.sync().unwrap();

        let mut bytes = fs::read(&wal_path).unwrap();
        let payload_byte_idx = frame2_offset as usize + HEADER_LEN + 5;
        bytes[payload_byte_idx] ^= 0x5A;
        fs::write(&wal_path, &bytes).unwrap();

        let report = scan(&wal_path).unwrap();
        assert_eq!(report.frames.len(), 1);
        assert_eq!(report.valid_len, frame2_offset);
        assert_eq!(
            report.tail,
            TailState::Torn {
                offset: frame2_offset,
                reason: TornReason::CrcMismatch,
            }
        );
    }

    #[test]
    fn prepare_without_commit_is_incomplete_and_abort_is_neither() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

        let tx1 = writer.append_tx(&[b"committed".to_vec()]).unwrap();

        let tx2 = writer.next_tx_id();
        writer.append(FrameKind::Prepare, tx2, &[]).unwrap();
        writer.append(FrameKind::Payload, tx2, b"dangling").unwrap();

        let tx3 = writer.next_tx_id();
        writer.append(FrameKind::Prepare, tx3, &[]).unwrap();
        writer
            .append(FrameKind::Payload, tx3, b"rolled-back")
            .unwrap();
        writer.append(FrameKind::Abort, tx3, &[]).unwrap();
        writer.sync().unwrap();

        let report = scan(&wal_path).unwrap();
        assert_eq!(report.tail, TailState::Clean);
        assert_eq!(report.committed_txs, vec![tx1]);
        assert_eq!(report.incomplete_txs, vec![tx2]);
    }

    #[test]
    fn reopen_after_torn_tail_truncates_and_continues_monotonic_seq() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("nested/wal/wal.log");
        let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

        let ev1 = sample_event(1, 1, "src/lib.rs", b"v1");
        let tx1 = writer.append_tx(&[encode_event(&ev1).unwrap()]).unwrap();
        let valid_end = fs::metadata(&wal_path).unwrap().len();
        drop(writer);

        // Append torn bytes after valid frames.
        let mut raw = fs::read(&wal_path).unwrap();
        raw.extend_from_slice(&encode_frame(FrameKind::Prepare, 4, 2, b"partial-tail")[..15]);
        fs::write(&wal_path, &raw).unwrap();

        let (mut reopened, open_report) = WalWriter::open(&wal_path).unwrap();
        assert_eq!(open_report.valid_len, valid_end);
        assert_eq!(
            open_report.tail,
            TailState::Torn {
                offset: valid_end,
                reason: TornReason::TruncatedHeader,
            }
        );
        assert_eq!(fs::metadata(&wal_path).unwrap().len(), valid_end);

        let ev2 = sample_event(4, 2, "src/lib.rs", b"v2");
        let tx2 = reopened.append_tx(&[encode_event(&ev2).unwrap()]).unwrap();
        assert!(tx2 > tx1);

        let final_report = scan(&wal_path).unwrap();
        assert_eq!(final_report.tail, TailState::Clean);
        assert_eq!(final_report.committed_txs, vec![tx1, tx2]);
        assert_eq!(final_report.frames.len(), 6);
        for pair in final_report.frames.windows(2) {
            assert!(pair[1].seq > pair[0].seq);
        }
    }

    #[test]
    fn detects_bad_magic_bad_version_oversized_and_non_monotonic_seq() {
        let dir = tempdir().unwrap();
        let p = dir.path().join("corrupt.log");

        // Bad magic
        let mut f1 = encode_frame(FrameKind::Prepare, 1, 1, &[]);
        f1[0] = b'X';
        fs::write(&p, &f1).unwrap();
        assert_eq!(
            scan(&p).unwrap().tail,
            TailState::Torn {
                offset: 0,
                reason: TornReason::BadMagic
            }
        );

        // Bad version
        let mut f2 = encode_frame(FrameKind::Prepare, 1, 1, &[]);
        f2[4] = 99;
        fs::write(&p, &f2).unwrap();
        assert_eq!(
            scan(&p).unwrap().tail,
            TailState::Torn {
                offset: 0,
                reason: TornReason::BadVersion
            }
        );

        // Oversized payload
        let mut f3 = encode_frame(FrameKind::Payload, 1, 1, &[]);
        let huge = (MAX_PAYLOAD_LEN as u32) + 1;
        f3[24..28].copy_from_slice(&huge.to_le_bytes());
        fs::write(&p, &f3).unwrap();
        assert_eq!(
            scan(&p).unwrap().tail,
            TailState::Torn {
                offset: 0,
                reason: TornReason::OversizedPayload
            }
        );

        // Non-monotonic seq (with valid CRC)
        let mut seq_bad = encode_frame(FrameKind::Prepare, 5, 1, &[]);
        let f4 = encode_frame(FrameKind::Commit, 5, 1, &[]);
        let offset_f4 = seq_bad.len() as u64;
        seq_bad.extend_from_slice(&f4);
        fs::write(&p, &seq_bad).unwrap();
        assert_eq!(
            scan(&p).unwrap().tail,
            TailState::Torn {
                offset: offset_f4,
                reason: TornReason::NonMonotonicSeq
            }
        );
    }

    #[cfg(unix)]
    #[test]
    fn open_creates_parent_dir_0700_and_file_0600() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempdir().unwrap();
        let wal_dir = dir.path().join("state/wal");
        let wal_path = wal_dir.join("wal.log");

        let (_writer, _report) = WalWriter::open(&wal_path).unwrap();
        let dir_mode = fs::metadata(&wal_dir).unwrap().permissions().mode() & 0o777;
        let file_mode = fs::metadata(&wal_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }
}
