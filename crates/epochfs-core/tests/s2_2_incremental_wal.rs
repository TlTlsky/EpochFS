//! S2-2: before each commit a writer scans only the frames other writers appended since its last
//! known offset, and falls back to a full scan when the prefix it knows is no longer on disk.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EpochError, EventMeta, EvidenceSource, FileKind, FileState,
    InodeId, OpKind, RelPath, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::wal_meta::{FrameKind, Journal, TailState, WalWriter, encode_event, scan};
use tempfile::tempdir;

fn event(branch: &str, path: &str) -> WorkspaceEvent {
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("agent:test"),
        session_id: SessionId::new("s"),
        tool: ToolContext {
            tool_name: "edit_file".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "t".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Create,
        branch_id: BranchId::new(branch),
        rel_path: RelPath::new(path).unwrap(),
        dst_path: None,
        inode_id: InodeId(7),
        before_state: FileState::default(),
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: 1,
            mode: 0o644,
            content_hash: Some(ContentHash::of(path.as_bytes())),
        },
        meta: EventMeta::default(),
    }
}

fn payload(tag: &str) -> Vec<Vec<u8>> {
    vec![tag.as_bytes().to_vec()]
}

fn open(path: &Path) -> WalWriter {
    WalWriter::open(path).unwrap().0
}

fn append_raw(path: &Path, bytes: &[u8]) {
    let mut f = OpenOptions::new().append(true).open(path).unwrap();
    f.write_all(bytes).unwrap();
}

/// A WAL with some history, a writer that knows all of it, and the bytes of one further tx.
fn known_prefix_and_next_tx(dir: &Path) -> (PathBuf, WalWriter, Vec<u8>) {
    let path = dir.join("wal.log");
    let mut a = open(&path);
    for i in 0..5 {
        a.append_tx(&payload(&format!("history-{i}"))).unwrap();
    }
    let copy = dir.join("other.log");
    fs::copy(&path, &copy).unwrap();
    let known = fs::metadata(&copy).unwrap().len() as usize;
    open(&copy).append_tx(&payload("external")).unwrap();
    (path, a, fs::read(&copy).unwrap()[known..].to_vec())
}

#[test]
fn alternating_writers_only_scan_the_delta() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("wal.log");
    let mut a = open(&path);
    let mut b = open(&path);
    for i in 0..50 {
        for w in [&mut a, &mut b] {
            let report = w.sync_external_growth().unwrap();
            // One external tx is Prepare + Payload + Commit, however long the WAL already is.
            assert!(report.map_or(0, |r| r.frames.len()) <= 3, "round {i}");
            w.append_tx(&payload("x")).unwrap();
            assert!(w.sync_external_growth().unwrap().is_none());
        }
    }
    let full = scan(&path).unwrap();
    assert_eq!(full.tail, TailState::Clean);
    assert_eq!(full.committed_txs, (1..=100).collect::<Vec<_>>());
    assert!(full.invalid_txs.is_empty());
}

#[test]
fn partial_external_write_is_repaired_like_a_full_scan_at_every_cut() {
    let dir = tempdir().unwrap();
    let (_, _, next) = known_prefix_and_next_tx(dir.path());
    for cut in 0..=next.len() {
        let case = tempdir().unwrap();
        let (path, mut a, next) = known_prefix_and_next_tx(case.path());
        append_raw(&path, &next[..cut]);
        let reference = case.path().join("reference.log");
        fs::copy(&path, &reference).unwrap();
        let (_, full) = WalWriter::open(&reference).unwrap();

        let delta = a.sync_external_growth().unwrap();
        assert_eq!(delta.is_none(), cut == 0);
        if let Some(delta) = delta {
            assert_eq!(delta.tail, full.tail, "cut {cut}");
            assert_eq!(delta.valid_len, full.valid_len, "cut {cut}");
            assert_eq!(delta.incomplete_txs, full.incomplete_txs, "cut {cut}");
        }
        assert_eq!(fs::read(&path).unwrap(), fs::read(&reference).unwrap());

        let tx = a.append_tx(&payload("after")).unwrap();
        let end = scan(&path).unwrap();
        assert_eq!(end.tail, TailState::Clean, "cut {cut}");
        assert!(end.committed_txs.contains(&tx) && end.invalid_txs.is_empty());
    }
}

#[test]
fn zero_tail_is_torn_but_damaged_delta_is_corrupt_and_untouched() {
    let dir = tempdir().unwrap();
    let (path, mut a, _) = known_prefix_and_next_tx(dir.path());
    let known = fs::metadata(&path).unwrap().len();
    append_raw(&path, &[0u8; 100]);
    let report = a.sync_external_growth().unwrap().unwrap();
    assert!(matches!(report.tail, TailState::Torn { offset, .. } if offset == known));
    assert_eq!(fs::metadata(&path).unwrap().len(), known);

    let dir = tempdir().unwrap();
    let (path, mut a, mut next) = known_prefix_and_next_tx(dir.path());
    next[32] ^= 0xff;
    append_raw(&path, &next);
    let before = fs::read(&path).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            a.sync_external_growth(),
            Err(EpochError::Storage(msg)) if msg.contains("WAL corrupt")
        ));
    }
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(matches!(
        scan(&path).unwrap().tail,
        TailState::Corrupt { .. }
    ));
}

#[test]
fn truncated_wal_falls_back_to_full_scan() {
    // Regrown shorter, to exactly the known length, and longer than it.
    for regrow in [0usize, 1, 3] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let mut a = open(&path);
        let mut lens = Vec::new();
        for i in 0..4 {
            a.append_tx(&payload(&format!("old-{i}"))).unwrap();
            lens.push(fs::metadata(&path).unwrap().len());
        }
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(lens[2])
            .unwrap();
        let mut b = open(&path);
        for i in 0..regrow {
            b.append_tx(&payload(&format!("new-{i}"))).unwrap();
        }
        if regrow == 1 {
            assert_eq!(fs::metadata(&path).unwrap().len(), lens[3]);
        }
        let report = a.sync_external_growth().unwrap().expect("must rescan");
        assert_eq!(report.frames.len(), (3 + regrow) * 3);
        // Tx ids already handed out before the truncation are not reused.
        assert_eq!(
            a.append_tx(&payload("next")).unwrap().max(5),
            5.max(3 + regrow as u64 + 1)
        );
        assert_eq!(scan(&path).unwrap().tail, TailState::Clean);
    }
}

#[cfg(unix)]
#[test]
fn replaced_wal_is_reopened_and_missing_wal_is_refused() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("wal.log");
    let mut a = open(&path);
    a.append_tx(&payload("one")).unwrap();
    // Same bytes under a new inode, so length and last frame both match the old file.
    let tmp = dir.path().join("rebuilt");
    fs::copy(&path, &tmp).unwrap();
    fs::rename(&tmp, &path).unwrap();
    assert_eq!(a.sync_external_growth().unwrap().unwrap().frames.len(), 3);
    a.append_tx(&payload("two")).unwrap();
    assert_eq!(scan(&path).unwrap().committed_txs, vec![1, 2]);

    fs::remove_file(&path).unwrap();
    assert!(a.sync_external_growth().is_err());
}

#[test]
fn frames_for_a_tx_from_before_the_delta_are_classified_with_full_history() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("wal.log");
    {
        let mut dead = open(&path);
        dead.append(FrameKind::Prepare, 1, &[]).unwrap();
        dead.append(FrameKind::Payload, 1, b"p").unwrap();
    }
    let mut a = open(&path);
    // Recovery in another process aborts the orphan: seq 3, tx 1.
    let abort = {
        let other = dir.path().join("abort.log");
        let mut w = open(&other);
        w.append(FrameKind::Prepare, 1, &[]).unwrap();
        w.append(FrameKind::Payload, 1, b"p").unwrap();
        let at = fs::metadata(&other).unwrap().len() as usize;
        w.append(FrameKind::Abort, 1, &[]).unwrap();
        fs::read(&other).unwrap()[at..].to_vec()
    };
    append_raw(&path, &abort);
    let report = a.sync_external_growth().unwrap().unwrap();
    assert_eq!(report, scan(&path).unwrap());
    assert!(report.invalid_txs.is_empty() && report.incomplete_txs.is_empty());
}

#[test]
fn external_tx_is_not_lost_when_meta_db_was_busy() {
    let dir = tempdir().unwrap();
    let state = dir.path().join("state");
    let (mut a, _) = Journal::open(&state).unwrap();
    a.commit(vec![event("main", "a0")]).unwrap();

    // A writer that died between the WAL fsync and the SQLite insert.
    let mut ev = event("main", "orphan");
    ev.seq = 2;
    ev.tx_id = 2;
    open(&state.join("wal/wal.log"))
        .append_tx(&[encode_event(&ev).unwrap()])
        .unwrap();

    let blocker = rusqlite::Connection::open(state.join("meta.db")).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(a.commit(vec![event("main", "a1")]).is_err());
    blocker.execute_batch("ROLLBACK").unwrap();

    let receipt = a.commit(vec![event("main", "a2")]).unwrap();
    assert_eq!(receipt.seqs, vec![3]);
    let paths: Vec<_> = a
        .db()
        .events_after(0, 10)
        .unwrap()
        .into_iter()
        .map(|e| e.rel_path.as_str().to_owned())
        .collect();
    assert_eq!(paths, ["a0", "orphan", "a2"]);
}

const CHILD_STATE: &str = "EPOCHFS_S2_2_CHILD_STATE";

/// Not a test on its own: the process that `sigkilled_writer_leaves_a_usable_journal` kills.
#[test]
fn child_commits_until_killed() {
    let Some(state) = std::env::var_os(CHILD_STATE) else {
        return;
    };
    let (mut j, _) =
        Journal::open_for_branch(PathBuf::from(state), &BranchId::new("feat")).unwrap();
    let mut i = 0u64;
    loop {
        let batch = (0..20)
            .map(|k| vec![event("feat", &format!("f{i}-{k}"))])
            .collect();
        j.commit_batch(batch).unwrap();
        println!("committed");
        i += 1;
    }
}

#[cfg(unix)]
#[test]
fn sigkilled_writer_leaves_a_usable_journal() {
    use std::collections::BTreeSet;
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    let dir = tempdir().unwrap();
    let state = dir.path().join("state");
    let (mut a, _) = Journal::open(&state).unwrap();
    let mut own = 0usize;
    for round in 0u64..24 {
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "child_commits_until_killed", "--nocapture"])
            .env(CHILD_STATE, &state)
            .env_remove("EPOCHFS_FAILPOINT")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        // Every third round dies exactly between the payload and commit frames.
        let at_failpoint = round % 3 == 0;
        if at_failpoint {
            cmd.env(
                "EPOCHFS_FAILPOINT",
                format!("before_wal_commit@{}", 25 + round),
            );
        }
        let mut child = cmd.spawn().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(lines.any(|l| l.unwrap().contains("committed")));
        for i in 0..5 {
            a.commit(vec![event("main", &format!("m{round}-{i}"))])
                .unwrap();
            own += 1;
        }
        if !at_failpoint {
            std::thread::sleep(std::time::Duration::from_micros(round * 137));
            child.kill().unwrap();
        }
        assert!(!child.wait().unwrap().success());
        a.commit(vec![event("main", &format!("m{round}-end"))])
            .unwrap();
        own += 1;
    }

    let full = scan(state.join("wal/wal.log")).unwrap();
    assert_eq!(full.tail, TailState::Clean);
    assert!(full.invalid_txs.is_empty());
    assert!(
        !full.incomplete_txs.is_empty(),
        "failpoint rounds leave open txs"
    );
    let events = a.db().events_after(0, usize::MAX).unwrap();
    let in_db: BTreeSet<_> = events.iter().map(|e| e.tx_id).collect();
    assert_eq!(in_db, full.committed_txs.iter().copied().collect());
    let seqs: Vec<_> = events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=events.len() as u64).collect::<Vec<_>>());
    let main = BranchId::new("main");
    assert_eq!(events.iter().filter(|e| e.branch_id == main).count(), own);
}

/// Prints p50/p95 of alternating two-branch commits per WAL size. Run with
/// `cargo test --release -p epochfs-core --test s2_2_incremental_wal -- --ignored --nocapture`.
#[test]
#[ignore = "benchmark"]
fn bench_alternating_commits_by_wal_size() {
    const SAMPLES: usize = 400;
    let root = std::env::var_os("EPOCHFS_BENCH_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
    let dir = tempfile::tempdir_in(root).unwrap();
    let state = dir.path().join("state");
    let (mut a, _) = Journal::open(&state).unwrap();
    let (mut b, _) = Journal::open_for_branch(&state, &BranchId::new("feat")).unwrap();
    let wal = state.join("wal/wal.log");
    let len = || fs::metadata(&wal).unwrap().len();
    for target in [100_000u64, 2_000_000, 5_000_000, 12_000_000] {
        while len() < target {
            let batch = (0..100).map(|i| vec![event("main", &format!("fill{}", i % 50))]);
            a.commit_batch(
                batch
                    .take(((target - len()) / 700 + 1).min(100) as usize)
                    .collect(),
            )
            .unwrap();
        }
        b.commit(vec![event("feat", "warm")]).unwrap();
        let start_len = len();
        let mut us = Vec::with_capacity(SAMPLES);
        for i in 0..SAMPLES {
            let (j, br) = if i % 2 == 0 {
                (&mut a, "main")
            } else {
                (&mut b, "feat")
            };
            let ev = event(br, &format!("s{}", i % 10));
            let t = std::time::Instant::now();
            j.commit(vec![ev]).unwrap();
            us.push(t.elapsed().as_micros());
        }
        us.sort_unstable();
        println!(
            "wal {:.2}->{:.2} MB  n={SAMPLES}  p50={} us  p95={} us",
            start_len as f64 / 1e6,
            len() as f64 / 1e6,
            us[SAMPLES / 2],
            us[SAMPLES * 95 / 100]
        );
    }
}
