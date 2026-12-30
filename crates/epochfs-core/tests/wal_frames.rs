use std::borrow::Cow;
use std::fs::{self, File};

use epochfs_core::model::{
    ActorId, BranchId, ConflictStatus, ContentHash, EpochError, EventMeta, EvidenceSource,
    FileKind, FileState, InodeId, OpKind, RelPath, Seq, SessionId, ToolContext, TrustLevel, TxId,
    WorkspaceEvent,
};
use epochfs_core::wal_meta::{
    FrameKind, FrameSeq, HEADER_LEN, MAX_PAYLOAD_LEN, ScanReport, TailState, TornReason, WAL_MAGIC,
    WAL_VERSION, WalWriter, decode_event, encode_event, scan,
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
            ..EventMeta::default()
        },
    }
}

fn raw_frame(
    kind: u8,
    seq: FrameSeq,
    tx_id: TxId,
    payload_len_field: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(HEADER_LEN + payload.len());
    buf.extend_from_slice(&WAL_MAGIC);
    buf.push(WAL_VERSION);
    buf.push(kind);
    buf.extend_from_slice(&0u16.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&tx_id.to_le_bytes());
    buf.extend_from_slice(&payload_len_field.to_le_bytes());
    let hc = hdr_checksum(&buf);
    buf[6..8].copy_from_slice(&hc.to_le_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&buf[..28]), payload);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn hdr_checksum(hdr: &[u8]) -> u16 {
    let c = crc32c::crc32c(&hdr[0..6]);
    crc32c::crc32c_append(c, &hdr[8..28]) as u16
}

#[test]
fn empty_file_scans_clean_with_zero_frames() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    File::create(&wal_path).unwrap();

    let report: ScanReport = scan(&wal_path).unwrap();
    assert!(report.frames.is_empty());
    assert_eq!(report.valid_len, 0);
    assert_eq!(report.file_len, 0);
    assert_eq!(report.tail, TailState::Clean);
    assert!(report.committed_txs.is_empty());
    assert!(report.incomplete_txs.is_empty());
    assert!(report.invalid_txs.is_empty());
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
    assert!(report.invalid_txs.is_empty());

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
    let tx2 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx2, &[]).unwrap();
    let tx2_payload_start = fs::metadata(&wal_path).unwrap().len();
    writer
        .append(FrameKind::Payload, tx2, last_payload)
        .unwrap();
    writer.sync().unwrap();

    let full_bytes = fs::read(&wal_path).unwrap();
    let full_len = full_bytes.len() as u64;
    let expected_valid_frames = 4; // tx1 (Prepare, Payload, Commit) + tx2 Prepare
    assert_eq!(
        full_len - tx2_payload_start,
        (HEADER_LEN + last_payload.len()) as u64
    );
    assert!(tx2_payload_start > last_start);

    let copy_path = dir.path().join("torn_copy.log");
    for cut in (tx2_payload_start + 1)..full_len {
        fs::write(&copy_path, &full_bytes[..cut as usize]).unwrap();
        let report = scan(&copy_path).unwrap();
        assert_eq!(
            report.frames.len(),
            expected_valid_frames,
            "cut={cut} should keep n-1 frames"
        );
        assert_eq!(report.valid_len, tx2_payload_start, "cut={cut}");
        assert_eq!(report.file_len, cut, "cut={cut}");
        let expected_reason = if cut - tx2_payload_start < HEADER_LEN as u64 {
            TornReason::TruncatedHeader
        } else {
            TornReason::TruncatedPayload
        };
        assert_eq!(
            report.tail,
            TailState::Torn {
                offset: tx2_payload_start,
                reason: expected_reason,
            },
            "cut={cut}"
        );
    }
}

#[test]
fn last_frame_crc_mismatch_is_torn_and_open_truncates() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let tx1 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx1, &[]).unwrap();
    let frame2_offset = fs::metadata(&wal_path).unwrap().len();
    writer
        .append(FrameKind::Payload, tx1, b"hello world payload")
        .unwrap();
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

    let (_reopened, open_report) = WalWriter::open(&wal_path).unwrap();
    assert_eq!(open_report.tail, report.tail);
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), frame2_offset);
}

#[test]
fn mid_log_crc_mismatch_is_corrupt_and_open_refuses_without_modifying() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let tx1 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx1, &[]).unwrap();
    let frame2_offset = fs::metadata(&wal_path).unwrap().len();
    writer
        .append(FrameKind::Payload, tx1, b"middle-frame-of-tx1")
        .unwrap();
    writer.append(FrameKind::Commit, tx1, &[]).unwrap();
    writer.append_tx(&[b"committed-after".to_vec()]).unwrap();
    writer.sync().unwrap();

    let mut bytes = fs::read(&wal_path).unwrap();
    bytes[frame2_offset as usize + HEADER_LEN + 3] ^= 0x42;
    fs::write(&wal_path, &bytes).unwrap();

    let report = scan(&wal_path).unwrap();
    assert_eq!(report.frames.len(), 1);
    assert_eq!(report.valid_len, frame2_offset);
    assert_eq!(
        report.tail,
        TailState::Corrupt {
            offset: frame2_offset,
            reason: TornReason::CrcMismatch,
        }
    );

    let err = match WalWriter::open(&wal_path) {
        Ok(_) => panic!("expected open to refuse corrupt WAL"),
        Err(e) => e,
    };
    assert!(matches!(err, EpochError::Storage(_)));
    assert_eq!(fs::read(&wal_path).unwrap(), bytes);
}

#[test]
fn mid_log_flipped_payload_len_is_corrupt_header_checksum() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let frame1_offset = 0u64;
    writer.append_tx(&[b"tx1-payload".to_vec()]).unwrap();
    let frame2_offset = fs::metadata(&wal_path).unwrap().len();
    // tx1 has Prepare (32 bytes) at 0, Payload at 32. Corrupt Payload's payload_len to 8 MiB.
    let mut bytes = fs::read(&wal_path).unwrap();
    let payload_frame_offset = HEADER_LEN;
    let eight_mib = (8 * 1024 * 1024u32).to_le_bytes();
    bytes[payload_frame_offset + 24..payload_frame_offset + 28].copy_from_slice(&eight_mib);
    fs::write(&wal_path, &bytes).unwrap();
    let _ = (frame1_offset, frame2_offset);

    let report = scan(&wal_path).unwrap();
    assert_eq!(report.frames.len(), 1);
    assert_eq!(report.valid_len, HEADER_LEN as u64);
    assert_eq!(
        report.tail,
        TailState::Corrupt {
            offset: HEADER_LEN as u64,
            reason: TornReason::HeaderChecksum,
        }
    );

    let err = match WalWriter::open(&wal_path) {
        Ok(_) => panic!("expected open to refuse corrupt header checksum"),
        Err(e) => e,
    };
    assert!(matches!(err, EpochError::Storage(_)));
    assert_eq!(fs::read(&wal_path).unwrap(), bytes);
}

#[test]
fn valid_frames_plus_zero_tail_is_torn_and_open_truncates() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    writer
        .append_tx(&[b"committed-before-zeros".to_vec()])
        .unwrap();
    let valid_len = fs::metadata(&wal_path).unwrap().len();
    drop(writer);

    let mut raw = fs::read(&wal_path).unwrap();
    raw.extend_from_slice(&vec![0u8; 4096]);
    fs::write(&wal_path, &raw).unwrap();

    let report = scan(&wal_path).unwrap();
    assert_eq!(report.valid_len, valid_len);
    assert_eq!(
        report.tail,
        TailState::Torn {
            offset: valid_len,
            reason: TornReason::BadMagic,
        }
    );

    let (_reopened, open_report) = WalWriter::open(&wal_path).unwrap();
    assert_eq!(open_report.valid_len, valid_len);
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), valid_len);
    assert_eq!(scan(&wal_path).unwrap().tail, TailState::Clean);
}

#[test]
fn prepare_without_commit_is_incomplete_and_abort_is_neither() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let tx1 = writer.append_tx(&[b"committed".to_vec()]).unwrap();

    let tx2 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx2, &[]).unwrap();
    writer.append(FrameKind::Payload, tx2, b"dangling").unwrap();

    let tx3 = writer.next_tx_id().unwrap();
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
    assert!(report.invalid_txs.is_empty());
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
    raw.extend_from_slice(&raw_frame(FrameKind::Prepare as u8, 4, 2, 12, b"partial-tail")[..15]);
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
fn detects_bad_magic_bad_version_bad_kind_oversized_and_non_monotonic_seq() {
    let dir = tempdir().unwrap();
    let p = dir.path().join("corrupt.log");

    // Bad magic
    let mut f1 = raw_frame(FrameKind::Prepare as u8, 1, 1, 0, &[]);
    f1[0] = b'X';
    fs::write(&p, &f1).unwrap();
    assert_eq!(
        scan(&p).unwrap().tail,
        TailState::Corrupt {
            offset: 0,
            reason: TornReason::BadMagic
        }
    );

    // Bad version
    let mut f2 = raw_frame(FrameKind::Prepare as u8, 1, 1, 0, &[]);
    f2[4] = 99;
    fs::write(&p, &f2).unwrap();
    assert_eq!(
        scan(&p).unwrap().tail,
        TailState::Corrupt {
            offset: 0,
            reason: TornReason::BadVersion
        }
    );

    // Bad kind (with valid hdr_check)
    let f_kind = raw_frame(99, 1, 1, 0, &[]);
    fs::write(&p, &f_kind).unwrap();
    assert_eq!(
        scan(&p).unwrap().tail,
        TailState::Corrupt {
            offset: 0,
            reason: TornReason::BadKind
        }
    );

    // Oversized payload (with valid hdr_check)
    let huge = (MAX_PAYLOAD_LEN as u32) + 1;
    let f3 = raw_frame(FrameKind::Payload as u8, 1, 1, huge, &[]);
    fs::write(&p, &f3).unwrap();
    assert_eq!(
        scan(&p).unwrap().tail,
        TailState::Corrupt {
            offset: 0,
            reason: TornReason::OversizedPayload
        }
    );

    // Non-monotonic seq (with valid CRC)
    let mut seq_bad = raw_frame(FrameKind::Prepare as u8, 5, 1, 0, &[]);
    let f4 = raw_frame(FrameKind::Commit as u8, 5, 1, 0, &[]);
    let offset_f4 = seq_bad.len() as u64;
    seq_bad.extend_from_slice(&f4);
    fs::write(&p, &seq_bad).unwrap();
    assert_eq!(
        scan(&p).unwrap().tail,
        TailState::Corrupt {
            offset: offset_f4,
            reason: TornReason::NonMonotonicSeq
        }
    );
}

#[test]
fn protocol_violations_and_writer_state_machine() {
    let dir = tempdir().unwrap();

    // Scanner protocol violations: Payload without Prepare (tx 1), Payload after Commit (tx 2).
    let bad_log = dir.path().join("proto.log");
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&raw_frame(FrameKind::Payload as u8, 1, 1, 3, b"bad"));
    bytes.extend_from_slice(&raw_frame(FrameKind::Prepare as u8, 2, 2, 0, &[]));
    bytes.extend_from_slice(&raw_frame(FrameKind::Payload as u8, 3, 2, 2, b"ok"));
    bytes.extend_from_slice(&raw_frame(FrameKind::Commit as u8, 4, 2, 0, &[]));
    bytes.extend_from_slice(&raw_frame(FrameKind::Payload as u8, 5, 2, 5, b"after"));
    bytes.extend_from_slice(&raw_frame(FrameKind::Prepare as u8, 6, 3, 0, &[]));
    bytes.extend_from_slice(&raw_frame(FrameKind::Payload as u8, 7, 3, 4, b"good"));
    bytes.extend_from_slice(&raw_frame(FrameKind::Commit as u8, 8, 3, 0, &[]));
    fs::write(&bad_log, &bytes).unwrap();

    let report = scan(&bad_log).unwrap();
    assert_eq!(report.tail, TailState::Clean);
    assert_eq!(report.committed_txs, vec![3]);
    assert_eq!(report.invalid_txs, vec![1, 2]);
    assert!(report.incomplete_txs.is_empty());

    // Writer state machine enforcement.
    let wal_path = dir.path().join("writer_sm.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();
    assert!(matches!(
        writer.append(FrameKind::Commit, 99, &[]),
        Err(EpochError::InvalidArgument(_))
    ));
    let tx = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx, &[]).unwrap();
    assert!(matches!(
        writer.append(FrameKind::Prepare, tx, &[]),
        Err(EpochError::InvalidArgument(_))
    ));
    writer.append(FrameKind::Payload, tx, b"p").unwrap();
    // Leave tx incomplete on disk, reopen, and verify Commit on incomplete tx fails.
    let incomplete_tx = writer.next_tx_id().unwrap();
    writer
        .append(FrameKind::Prepare, incomplete_tx, &[])
        .unwrap();
    writer.sync().unwrap();
    drop(writer);

    let (mut reopened, reopen_report) = WalWriter::open(&wal_path).unwrap();
    assert_eq!(reopen_report.incomplete_txs, vec![tx, incomplete_tx]);
    assert!(matches!(
        reopened.append(FrameKind::Commit, incomplete_tx, &[]),
        Err(EpochError::InvalidArgument(_))
    ));
}

#[test]
fn committed_tx_payloads_returns_commit_order_across_interleaved_txs() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("interleaved.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let tx1 = writer.next_tx_id().unwrap();
    let tx2 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx1, &[]).unwrap();
    writer.append(FrameKind::Prepare, tx2, &[]).unwrap();
    writer.append(FrameKind::Payload, tx2, b"tx2-a").unwrap();
    writer.append(FrameKind::Payload, tx1, b"tx1-a").unwrap();
    writer.append(FrameKind::Payload, tx2, b"tx2-b").unwrap();
    writer.append(FrameKind::Commit, tx2, &[]).unwrap();
    writer.append(FrameKind::Payload, tx1, b"tx1-b").unwrap();
    writer.append(FrameKind::Commit, tx1, &[]).unwrap();
    writer.sync().unwrap();

    let report = scan(&wal_path).unwrap();
    assert_eq!(report.committed_txs, vec![tx2, tx1]);
    let payloads = report.committed_tx_payloads();
    assert_eq!(
        payloads,
        vec![
            (
                tx2,
                vec![
                    Cow::Borrowed(b"tx2-a".as_slice()),
                    Cow::Borrowed(b"tx2-b".as_slice())
                ]
            ),
            (
                tx1,
                vec![
                    Cow::Borrowed(b"tx1-a".as_slice()),
                    Cow::Borrowed(b"tx1-b".as_slice())
                ]
            ),
        ]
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

#[cfg(unix)]
#[test]
fn symlinked_wal_rejected_and_existing_perms_converge() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempdir().unwrap();
    let target = dir.path().join("real.log");
    fs::write(&target, b"").unwrap();
    let sym_wal = dir.path().join("wal.log");
    symlink(&target, &sym_wal).unwrap();

    assert!(matches!(
        WalWriter::open(&sym_wal),
        Err(EpochError::Storage(_))
    ));

    let perm_dir = dir.path().join("existing_wal_dir");
    fs::create_dir(&perm_dir).unwrap();
    fs::set_permissions(&perm_dir, fs::Permissions::from_mode(0o755)).unwrap();
    let existing_wal = perm_dir.join("wal.log");
    fs::write(&existing_wal, b"").unwrap();
    fs::set_permissions(&existing_wal, fs::Permissions::from_mode(0o644)).unwrap();

    let (_writer, _) = WalWriter::open(&existing_wal).unwrap();
    let dir_mode = fs::metadata(&perm_dir).unwrap().permissions().mode() & 0o777;
    let file_mode = fs::metadata(&existing_wal).unwrap().permissions().mode() & 0o777;
    assert_eq!(dir_mode, 0o700);
    assert_eq!(file_mode, 0o600);
}

#[test]
fn wal_writer_rollback_truncates_uncommitted_frames_and_restores_state() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let tx1 = writer.append_tx(&[b"committed-1".to_vec()]).unwrap();
    let pos_after_tx1 = writer.position();
    let len_after_tx1 = fs::metadata(&wal_path).unwrap().len();

    let tx2 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx2, &[]).unwrap();
    writer
        .append(FrameKind::Payload, tx2, b"rolled-back-payload")
        .unwrap();
    assert!(fs::metadata(&wal_path).unwrap().len() > len_after_tx1);

    writer.rollback(pos_after_tx1).unwrap();
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), len_after_tx1);
    assert_eq!(writer.position(), pos_after_tx1);

    let after_rb = scan(&wal_path).unwrap();
    assert_eq!(after_rb.tail, TailState::Clean);
    assert!(after_rb.incomplete_txs.is_empty());
    assert_eq!(after_rb.committed_txs, vec![tx1]);

    // Subsequent append_tx works with monotonic seqs and clean WAL.
    let tx3 = writer.append_tx(&[b"committed-2".to_vec()]).unwrap();
    assert!(tx3 > tx2);

    let final_report = scan(&wal_path).unwrap();
    assert_eq!(final_report.tail, TailState::Clean);
    assert!(final_report.incomplete_txs.is_empty());
    assert_eq!(final_report.committed_txs, vec![tx1, tx3]);
    for pair in final_report.frames.windows(2) {
        assert!(pair[1].seq > pair[0].seq);
    }
}

#[test]
fn wal_writer_rollback_retains_earlier_open_tx_and_drops_later_open_tx() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");
    let (mut writer, _) = WalWriter::open(&wal_path).unwrap();

    let tx1 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx1, &[]).unwrap();
    let pos_mid = writer.position();

    let tx2 = writer.next_tx_id().unwrap();
    writer.append(FrameKind::Prepare, tx2, &[]).unwrap();
    writer.append(FrameKind::Payload, tx2, b"tx2-data").unwrap();

    writer.rollback(pos_mid).unwrap();
    // tx2 was dropped from open_txs; tx1 remains open and can still commit.
    assert!(matches!(
        writer.append(FrameKind::Commit, tx2, &[]),
        Err(EpochError::InvalidArgument(_))
    ));
    writer.append(FrameKind::Payload, tx1, b"tx1-data").unwrap();
    writer.append(FrameKind::Commit, tx1, &[]).unwrap();
    writer.sync().unwrap();

    let report = scan(&wal_path).unwrap();
    assert_eq!(report.tail, TailState::Clean);
    assert_eq!(report.committed_txs, vec![tx1]);
    assert!(report.incomplete_txs.is_empty());
}
