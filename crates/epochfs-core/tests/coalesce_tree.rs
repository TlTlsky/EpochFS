use std::fs;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::{DraftEvent, PathRoute, PathRouter, WriteCoalescer};
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EventMeta, EvidenceSource, FileKind, FileState, InodeId,
    OpKind, RelPath, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::version::{HistoryFilter, collect_workspace_stats, seed_workspace_baseline};
use epochfs_core::wal_meta::{Journal, MetaDb};
#[cfg(unix)]
use epochfs_core::wal_meta::{WalWriter, encode_event};
use rusqlite::Connection;
use tempfile::tempdir;

fn test_tool() -> ToolContext {
    ToolContext {
        tool_name: "edit_file".into(),
        pid: 4242,
        ppid: 1000,
        exe_basename: "agent".into(),
    }
}

fn file_state(data: &[u8], mode: u32) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: data.len() as u64,
        mode,
        content_hash: Some(ContentHash::of(data)),
    }
}

fn dir_state(mode: u32) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::Dir),
        size: 0,
        mode,
        content_hash: None,
    }
}

fn make_draft(
    op: OpKind,
    rel_path: &str,
    actor: &str,
    session: &str,
    before_state: FileState,
    after_state: FileState,
    timestamp_ns: i64,
) -> DraftEvent {
    DraftEvent {
        timestamp_ns,
        actor_id: ActorId::new(actor),
        session_id: SessionId::new(session),
        tool: test_tool(),
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new(rel_path).unwrap(),
        dst_path: None,
        inode_id: InodeId(100),
        before_state,
        after_state,
        meta: EventMeta::default(),
    }
}

fn make_event(
    op: OpKind,
    branch: &str,
    rel_path: &str,
    dst_path: Option<&str>,
    before_state: FileState,
    after_state: FileState,
) -> WorkspaceEvent {
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-s1"),
        tool: test_tool(),
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: BranchId::new(branch),
        rel_path: RelPath::new(rel_path).unwrap(),
        dst_path: dst_path.map(|p| RelPath::new(p).unwrap()),
        inode_id: InodeId(101),
        before_state,
        after_state,
        meta: EventMeta::default(),
    }
}

#[test]
fn path_router_git_defaults_and_epochfsignore() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join(".epochfsignore"),
        "\n# build artifacts\n  dist/ \n*.log\nsecret.env\ngen/**/*.rs\n.epochfsignore\n",
    )
    .unwrap();

    let router = PathRouter::load(dir.path()).unwrap();
    assert!(router.rules().iter().any(|r| r == "**/target/**"));
    assert!(router.rules().iter().any(|r| r == "dist/"));

    assert_eq!(router.route(&RelPath::root()), PathRoute::Tracked);
    assert_eq!(
        router.route(&RelPath::new(".git").unwrap()),
        PathRoute::GitProtected
    );
    assert_eq!(
        router.route(&RelPath::new(".git/index.lock").unwrap()),
        PathRoute::GitProtected
    );
    assert_eq!(
        router.route(&RelPath::new(".git/objects/ab/cdef").unwrap()),
        PathRoute::GitProtected
    );

    // .gitignore and .epochfsignore itself must remain Tracked.
    assert_eq!(
        router.route(&RelPath::new(".gitignore").unwrap()),
        PathRoute::Tracked
    );
    assert_eq!(
        router.route(&RelPath::new(".epochfsignore").unwrap()),
        PathRoute::Tracked
    );

    // Default bypass rules and group_prefix.
    assert_eq!(
        router.route(&RelPath::new("target/debug/deps/foo.d").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "**/target/**".into(),
            group_prefix: RelPath::new("target").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("target").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "**/target/**".into(),
            group_prefix: RelPath::new("target").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("target_other/lib.rs").unwrap()),
        PathRoute::Tracked
    );
    assert_eq!(
        router.route(&RelPath::new("src/main.o").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.o".into(),
            group_prefix: RelPath::new("src").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("top.d").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.d".into(),
            group_prefix: RelPath::new("top.d").unwrap(),
        }
    );

    // Custom .epochfsignore rules.
    assert_eq!(
        router.route(&RelPath::new("dist").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "dist/".into(),
            group_prefix: RelPath::new("dist").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("dist/bundle.js").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "dist/".into(),
            group_prefix: RelPath::new("dist").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("logs/run.log").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.log".into(),
            group_prefix: RelPath::new("logs").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("secret.env").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "secret.env".into(),
            group_prefix: RelPath::new("secret.env").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("sub/secret.env").unwrap()),
        PathRoute::Tracked
    );
    assert_eq!(
        router.route(&RelPath::new("gen/a/b/out.rs").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "gen/**/*.rs".into(),
            group_prefix: RelPath::new("gen").unwrap(),
        }
    );

    // Reload picks up rule edits.
    fs::write(dir.path().join(".epochfsignore"), "*.tmp\n").unwrap();
    let mut router = router;
    router.reload(dir.path()).unwrap();
    assert_eq!(
        router.route(&RelPath::new("dist/bundle.js").unwrap()),
        PathRoute::Tracked
    );
    assert_eq!(
        router.route(&RelPath::new("scratch.tmp").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.tmp".into(),
            group_prefix: RelPath::new("scratch.tmp").unwrap(),
        }
    );
}

#[test]
fn write_coalescer_folding_max_age_cross_actor_prefix_and_bypass() {
    // Zero-window emits immediately without buffering.
    let mut immediate = WriteCoalescer::new(Duration::ZERO);
    let t0 = Instant::now();
    let ev = immediate.submit_write(
        make_draft(
            OpKind::Write,
            "a.rs",
            "agent:a",
            "s1",
            file_state(b"v1", 0o644),
            file_state(b"v2", 0o644),
            1,
        ),
        t0,
    );
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].meta.coalesced_count, 1);
    assert_eq!(immediate.pending_count(), 0);
    let bypass_imm = immediate.record_bypass_write(
        BranchId::new("main"),
        RelPath::new("target").unwrap(),
        ActorId::new("agent:a"),
        SessionId::new("s1"),
        test_tool(),
        TrustLevel::L3,
        EvidenceSource::MountView,
        2,
        "target/**",
        t0,
    );
    assert_eq!(bypass_imm.len(), 1);
    assert_eq!(bypass_imm[0].op, OpKind::BypassWrite);
    assert_eq!(
        bypass_imm[0].meta.audit_reason.as_deref(),
        Some("bypass:target/**")
    );

    // Burst folding preserves Create + earliest before_state, respects 5*window cap.
    let win = Duration::from_millis(200);
    let mut coal = WriteCoalescer::new(win);
    assert_eq!(coal.window(), win);

    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Create,
                "src/lib.rs",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"1", 0o644),
                10,
            ),
            t0,
        )
        .is_empty()
    );
    assert_eq!(coal.pending_count(), 1);
    assert_eq!(coal.next_deadline(), Some(t0 + win));

    // Fold Write every 150ms: deadlines slide until capped at t0 + 1000ms (5 * 200ms).
    for step in 1..=6 {
        let now = t0 + Duration::from_millis(150 * step);
        let body = format!("step-{step}");
        let flushed = coal.submit_write(
            make_draft(
                OpKind::Write,
                "src/lib.rs",
                "agent:a",
                "s1",
                file_state(b"prev", 0o644),
                file_state(body.as_bytes(), 0o644),
                10 + step as i64,
            ),
            now,
        );
        assert!(
            flushed.is_empty(),
            "step {step} at {:?} should still fold",
            now - t0
        );
    }
    // Capped deadline is t0 + 1000ms; at t0 + 1000ms a new write must flush the folded Create!
    assert_eq!(coal.next_deadline(), Some(t0 + win * 5));
    let flushed = coal.submit_write(
        make_draft(
            OpKind::Write,
            "src/lib.rs",
            "agent:a",
            "s1",
            file_state(b"step-6", 0o644),
            file_state(b"step-7", 0o644),
            17,
        ),
        t0 + win * 5,
    );
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].op, OpKind::Create);
    assert!(!flushed[0].before_state.exists);
    assert_eq!(
        flushed[0].after_state.content_hash,
        Some(ContentHash::of(b"step-6"))
    );
    assert_eq!(flushed[0].meta.coalesced_count, 7);

    // Same actor/session external access check does NOT flush; different actor/session DOES.
    assert!(
        coal.on_external_access(
            &BranchId::new("main"),
            &RelPath::new("src/lib.rs").unwrap(),
            &ActorId::new("agent:a"),
            &SessionId::new("s1"),
        )
        .is_empty()
    );
    let ext = coal.on_external_access(
        &BranchId::new("main"),
        &RelPath::new("src/lib.rs").unwrap(),
        &ActorId::new("agent:b"),
        &SessionId::new("s2"),
    );
    assert_eq!(ext.len(), 1);
    assert_eq!(ext[0].op, OpKind::Write);
    assert_eq!(coal.pending_count(), 0);

    // Cross-actor submit_write flushes previous buffered write and buffers new one.
    let t1 = t0 + Duration::from_secs(2);
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Write,
                "dir/a.txt",
                "agent:a",
                "s1",
                file_state(b"0", 0o644),
                file_state(b"1", 0o644),
                20,
            ),
            t1,
        )
        .is_empty()
    );
    let cross = coal.submit_write(
        make_draft(
            OpKind::Write,
            "dir/a.txt",
            "agent:a",
            "s2",
            file_state(b"1", 0o644),
            file_state(b"2", 0o644),
            21,
        ),
        t1 + Duration::from_millis(20),
    );
    assert_eq!(cross.len(), 1);
    assert_eq!(cross[0].session_id.as_str(), "s1");

    // Prefix flush preserves FIFO arrival order and leaves unrelated prefixes buffered.
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Write,
                "dir_other/z.txt",
                "agent:a",
                "s1",
                file_state(b"x", 0o644),
                file_state(b"y", 0o644),
                22,
            ),
            t1 + Duration::from_millis(30),
        )
        .is_empty()
    );
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Write,
                "dir/b.txt",
                "agent:a",
                "s1",
                file_state(b"m", 0o644),
                file_state(b"n", 0o644),
                23,
            ),
            t1 + Duration::from_millis(40),
        )
        .is_empty()
    );

    let pref = coal.flush_path_or_prefix(&BranchId::new("main"), &RelPath::new("dir").unwrap());
    assert_eq!(
        pref.iter().map(|e| e.rel_path.as_str()).collect::<Vec<_>>(),
        vec!["dir/a.txt", "dir/b.txt"]
    );
    assert_eq!(coal.pending_count(), 1);

    // BypassWrite aggregation & drain_expired.
    for i in 0..3 {
        assert!(
            coal.record_bypass_write(
                BranchId::new("main"),
                RelPath::new("target").unwrap(),
                ActorId::new("agent:a"),
                SessionId::new("s1"),
                test_tool(),
                TrustLevel::L3,
                EvidenceSource::MountView,
                30 + i,
                "target/**",
                t1 + Duration::from_millis(50 + i as u64 * 10),
            )
            .is_empty()
        );
    }
    assert_eq!(coal.pending_count(), 2);
    let expired = coal.drain_expired(t1 + Duration::from_millis(230));
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].rel_path.as_str(), "dir_other/z.txt");

    let rest = coal.drain_all();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].op, OpKind::BypassWrite);
    assert_eq!(rest[0].meta.coalesced_count, 3);
    assert_eq!(rest[0].inode_id, InodeId(0));
    assert_eq!(rest[0].before_state, FileState::default());
    assert_eq!(rest[0].after_state, FileState::default());
    assert_eq!(coal.pending_count(), 0);
}

#[cfg(unix)]
#[test]
fn baseline_seeding_tree_updates_special_chars_exchange_and_crash_replay() {
    use std::os::unix::fs::symlink;

    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join("src")).unwrap();
    fs::create_dir_all(lower.join(".git/objects")).unwrap();
    fs::create_dir_all(lower.join("target/debug")).unwrap();

    fs::write(lower.join("src/lib.rs"), b"pub fn hi() {}\n").unwrap();
    fs::write(lower.join(".epochfsignore"), b"*.tmp\n").unwrap();
    fs::write(lower.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(lower.join("target/debug/out.o"), b"obj").unwrap();
    fs::write(lower.join(".epochfs-promote.123"), b"tmp").unwrap();
    symlink("src/lib.rs", lower.join("lib_link")).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let branch = BranchId::new("main");

    let baseline = seed_workspace_baseline(&lower, &cas, &router, &branch).unwrap();
    let paths: Vec<&str> = baseline.iter().map(|e| e.rel_path.as_str()).collect();
    assert_eq!(
        paths,
        vec![".epochfsignore", "lib_link", "src", "src/lib.rs"]
    );
    assert_eq!(baseline[0].updated_seq, 0);
    assert_eq!(baseline[1].kind, FileKind::Symlink);
    assert_eq!(
        baseline[1].content_hash,
        Some(ContentHash::of(b"src/lib.rs"))
    );
    assert_eq!(baseline[2].kind, FileKind::Dir);
    assert_eq!(baseline[2].content_hash, None);
    assert!(cas.contains(&baseline[3].content_hash.unwrap()));

    let (mut journal, _) = Journal::open(&state).unwrap();
    assert_eq!(
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap(),
        4
    );
    // Second call is a no-op because baseline already exists.
    assert_eq!(
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap(),
        0
    );

    let root_0 = journal.db().compute_tree_root(&branch).unwrap();
    assert_ne!(root_0, ContentHash::of(b""));

    // Create directories with SQL LIKE/GLOB special characters (% and _) + sibling aXb_1.
    let mut exchange_ev = make_event(
        OpKind::Rename,
        "main",
        "dir_1",
        Some("dir_2"),
        dir_state(0o755),
        dir_state(0o755),
    );
    exchange_ev.meta.audit_reason = Some("rename_exchange".into());

    let events = vec![
        make_event(
            OpKind::Mkdir,
            "main",
            "a%b_1",
            None,
            FileState::default(),
            dir_state(0o755),
        ),
        make_event(
            OpKind::Create,
            "main",
            "a%b_1/inner%1.txt",
            None,
            FileState::default(),
            file_state(b"inner", 0o644),
        ),
        make_event(
            OpKind::Mkdir,
            "main",
            "aXb_1",
            None,
            FileState::default(),
            dir_state(0o755),
        ),
        make_event(
            OpKind::Create,
            "main",
            "aXb_1/sibling.txt",
            None,
            FileState::default(),
            file_state(b"sib", 0o644),
        ),
        make_event(
            OpKind::Rename,
            "main",
            "a%b_1",
            Some("renamed_dir"),
            FileState::default(),
            dir_state(0o755),
        ),
        make_event(
            OpKind::Rmdir,
            "main",
            "renamed_dir",
            None,
            dir_state(0o755),
            FileState::default(),
        ),
        make_event(
            OpKind::Mkdir,
            "main",
            "dir_1",
            None,
            FileState::default(),
            dir_state(0o755),
        ),
        make_event(
            OpKind::Create,
            "main",
            "dir_1/one.txt",
            None,
            FileState::default(),
            file_state(b"one", 0o644),
        ),
        make_event(
            OpKind::Mkdir,
            "main",
            "dir_2",
            None,
            FileState::default(),
            dir_state(0o755),
        ),
        make_event(
            OpKind::Create,
            "main",
            "dir_2/two.txt",
            None,
            FileState::default(),
            file_state(b"two", 0o644),
        ),
        exchange_ev,
    ];

    journal.commit(events.clone()).unwrap();

    // Verify aXb_1 survived Rmdir of renamed_dir and dir_1 <-> dir_2 swapped cleanly!
    assert!(
        journal
            .db()
            .get_tree_entry(&branch, &RelPath::new("aXb_1/sibling.txt").unwrap())
            .unwrap()
            .is_some()
    );
    assert!(
        journal
            .db()
            .get_tree_entry(&branch, &RelPath::new("renamed_dir").unwrap())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        journal
            .db()
            .get_tree_entry(&branch, &RelPath::new("dir_1/two.txt").unwrap())
            .unwrap()
            .unwrap()
            .content_hash,
        Some(ContentHash::of(b"two"))
    );
    assert_eq!(
        journal
            .db()
            .get_tree_entry(&branch, &RelPath::new("dir_2/one.txt").unwrap())
            .unwrap()
            .unwrap()
            .content_hash,
        Some(ContentHash::of(b"one"))
    );
    assert!(
        journal
            .db()
            .get_tree_entry(&branch, &RelPath::new("dir_1/one.txt").unwrap())
            .unwrap()
            .is_none()
    );

    let expected_root = journal.db().compute_tree_root(&branch).unwrap();
    let expected_entries = journal.db().list_tree_entries(&branch).unwrap();
    drop(journal);

    // Crash replay parity: build a fresh state dir where WAL events are committed to WAL only,
    // then Journal::open replays them onto the same baseline and produces identical tree + root.
    let crash_state = tmp.path().join("crash_state");
    let crash_cas = CasStore::open(&crash_state, CasConfig::default()).unwrap();
    let (mut crash_j, _) = Journal::open(&crash_state).unwrap();
    crash_j
        .ensure_baseline_seeded(&lower, &crash_cas, &router, &branch)
        .unwrap();
    drop(crash_j);

    let (mut raw_wal, _) = WalWriter::open(crash_state.join("wal/wal.log")).unwrap();
    let mut payloads = Vec::with_capacity(events.len());
    for (seq, mut ev) in (1u64..).zip(events) {
        ev.seq = seq;
        ev.tx_id = 1;
        payloads.push(encode_event(&ev).unwrap());
    }
    raw_wal.append_tx(&payloads).unwrap();
    drop(raw_wal);

    let (replayed_j, report) = Journal::open(&crash_state).unwrap();
    assert_eq!(report.replayed_txs, 1);
    assert_eq!(
        replayed_j.db().compute_tree_root(&branch).unwrap(),
        expected_root
    );
    assert_eq!(
        replayed_j.db().list_tree_entries(&branch).unwrap(),
        expected_entries
    );
}

#[test]
fn live_read_only_history_and_stats_while_journal_holds_lock() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();

    // Missing meta.db returns zeroed stats with empty tree root.
    let empty_stats = collect_workspace_stats(&state, &BranchId::new("main")).unwrap();
    assert_eq!(empty_stats.total_events, 0);
    assert_eq!(empty_stats.coalescing_ratio, 1.0);
    assert_eq!(empty_stats.tree_root, ContentHash::of(b""));

    // Seed one baseline file ("base.txt", 10 bytes) with content reused by a later Create ("dup.txt", 10 bytes).
    let shared_bytes = b"0123456789";
    fs::write(lower.join("base.txt"), shared_bytes).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let branch = BranchId::new("main");

    let (mut journal, _) = Journal::open(&state).unwrap();
    assert_eq!(
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap(),
        1
    );

    // Put shared_bytes + unique_bytes into CAS.
    let out_dup = cas.put_bytes(shared_bytes).unwrap();
    assert!(out_dup.deduped);
    let unique_bytes = b"hello-world!";
    let out_uniq = cas.put_bytes(unique_bytes).unwrap();
    assert!(!out_uniq.deduped);

    let mut ev1 = make_event(
        OpKind::Create,
        "main",
        "dup.txt",
        None,
        FileState::default(),
        file_state(shared_bytes, 0o644),
    );
    ev1.actor_id = ActorId::new("agent:a");
    ev1.session_id = SessionId::new("s1");
    ev1.meta.coalesced_count = 1;

    let mut ev2 = make_event(
        OpKind::Write,
        "main",
        "dup.txt",
        None,
        file_state(shared_bytes, 0o644),
        file_state(unique_bytes, 0o644),
    );
    ev2.actor_id = ActorId::new("agent:b");
    ev2.session_id = SessionId::new("s2");
    ev2.meta.coalesced_count = 4;

    let mut ev3 = make_event(
        OpKind::Rename,
        "main",
        "dup.txt",
        Some("final.txt"),
        FileState::default(),
        file_state(unique_bytes, 0o644),
    );
    ev3.actor_id = ActorId::new("agent:b");
    ev3.session_id = SessionId::new("s2");

    let mut ev4 = make_event(
        OpKind::BypassWrite,
        "main",
        "target",
        None,
        FileState::default(),
        FileState::default(),
    );
    ev4.actor_id = ActorId::new("agent:a");
    ev4.session_id = SessionId::new("s1");
    ev4.meta.coalesced_count = 7;

    journal.commit(vec![ev1, ev2, ev3, ev4]).unwrap();

    // Hold Journal (and its flock) open while querying read-only!
    // Also verify a pending SQLite lock wouldn't crash open_read_only; here Journal has released its tx.
    let ro = MetaDb::open_read_only(state.join("meta.db")).unwrap();

    let all_hist = ro.query_history(&HistoryFilter::default()).unwrap();
    assert_eq!(
        all_hist.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![4, 3, 2, 1]
    );

    let limited = ro
        .query_history(&HistoryFilter {
            limit: 2,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        limited.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![4, 3]
    );

    // Path filter matches both rel_path and dst_path.
    let final_hist = ro
        .query_history(&HistoryFilter {
            path: Some(RelPath::new("final.txt").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(final_hist.len(), 1);
    assert_eq!(final_hist[0].seq, 3);

    let dup_hist = ro
        .query_history(&HistoryFilter {
            actor: Some("agent:b".into()),
            session: Some("s2".into()),
            path: Some(RelPath::new("dup.txt").unwrap()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        dup_hist.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![3, 2]
    );

    let stats = collect_workspace_stats(&state, &branch).unwrap();
    assert_eq!(stats.branch_id, "main");
    assert_eq!(stats.total_events, 4);
    assert_eq!(stats.write_events, 2);
    assert_eq!(stats.raw_write_ops, 5);
    assert!((stats.coalescing_ratio - 2.5).abs() < 1e-9);
    assert_eq!(stats.bypass_events, 1);
    assert_eq!(stats.bypass_raw_ops, 7);
    assert_eq!(stats.tree_entries, 2); // base.txt (10B) + final.txt (12B)
    assert_eq!(stats.tree_logical_bytes, 22);
    assert_eq!(stats.tree_root, ro.compute_tree_root(&branch).unwrap());
    assert_eq!(stats.cas_objects, 2); // shared_bytes + unique_bytes
    assert_eq!(stats.cas_physical_bytes, 22);
    // cas_logical_bytes = base.txt (10, updated_seq=0) + ev1 (10) + ev2 (12) = 32
    assert_eq!(stats.cas_logical_bytes, 32);
    assert!((stats.cas_dedup_ratio - (1.0 - 22.0 / 32.0)).abs() < 1e-9);

    // Confirm a second writer connection is still blocked by Journal's flock, while open_read_only succeeded.
    assert!(Journal::open(&state).is_err());
    // Also ensure Connection::open_with_flags read-only didn't touch meta.db lock semantics.
    drop(ro);
    let _check_conn = Connection::open(state.join("meta.db")).unwrap();
}

#[test]
fn path_router_root_and_nested_default_bypass_dirs() {
    let dir = tempdir().unwrap();
    let router = PathRouter::load(dir.path()).unwrap();

    let cases = [
        ("target", "**/target/**", "target"),
        ("target/debug/app", "**/target/**", "target"),
        ("crates/a/target", "**/target/**", "crates/a/target"),
        (
            "crates/a/target/debug/lib.rlib",
            "**/target/**",
            "crates/a/target",
        ),
        (
            "node_modules/pkg/index.js",
            "**/node_modules/**",
            "node_modules",
        ),
        (
            "apps/web/node_modules/x.js",
            "**/node_modules/**",
            "apps/web/node_modules",
        ),
        ("__pycache__/mod.pyc", "**/__pycache__/**", "__pycache__"),
        (
            "pkg/__pycache__/a.pyc",
            "**/__pycache__/**",
            "pkg/__pycache__",
        ),
        (
            ".pytest_cache/README.md",
            "**/.pytest_cache/**",
            ".pytest_cache",
        ),
        (
            "tests/.pytest_cache/v/cache",
            "**/.pytest_cache/**",
            "tests/.pytest_cache",
        ),
        ("src/main.o", "*.o", "src"),
        ("a/b/c.d", "*.d", "a"),
    ];

    for (path, expected_rule, expected_prefix) in cases {
        assert_eq!(
            router.route(&RelPath::new(path).unwrap()),
            PathRoute::Bypassed {
                matched_rule: expected_rule.into(),
                group_prefix: RelPath::new(expected_prefix).unwrap(),
            },
            "unexpected route for {path}"
        );
    }

    for tracked in [
        "crates/a/src/lib.rs",
        "crates/a/target_other/lib.rs",
        "pkg/src_pycache/a.py",
        "apps/web/node_modules_bak/x.js",
    ] {
        assert_eq!(
            router.route(&RelPath::new(tracked).unwrap()),
            PathRoute::Tracked,
            "expected Tracked for {tracked}"
        );
    }

    // Verify baseline seeding also skips nested bypass directories while keeping sibling source files.
    let lower = dir.path().join("lower");
    let state = dir.path().join("state");
    fs::create_dir_all(lower.join("crates/a/src")).unwrap();
    fs::create_dir_all(lower.join("crates/a/target/debug")).unwrap();
    fs::create_dir_all(lower.join("pkg/__pycache__")).unwrap();
    fs::write(lower.join("crates/a/src/lib.rs"), b"pub fn a() {}\n").unwrap();
    fs::write(lower.join("crates/a/target/debug/lib.rlib"), b"rlib").unwrap();
    fs::write(lower.join("pkg/__pycache__/a.pyc"), b"pyc").unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let baseline = seed_workspace_baseline(&lower, &cas, &router, &BranchId::new("main")).unwrap();
    let seeded_paths: Vec<&str> = baseline.iter().map(|e| e.rel_path.as_str()).collect();
    assert_eq!(
        seeded_paths,
        vec![
            "crates",
            "crates/a",
            "crates/a/src",
            "crates/a/src/lib.rs",
            "pkg",
        ]
    );
}

#[test]
fn cas_logical_bytes_includes_mutated_and_deleted_baseline_files() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(&lower).unwrap();

    let b_same = b"baseline-001"; // 12B
    let b_diff = b"baseline-002"; // 12B
    let b_del = b"baseline-del03"; // 14B
    let b_victim = b"victim-file"; // 11B
    let b_keep = b"keep-bytes"; // 10B

    fs::write(lower.join("same.txt"), b_same).unwrap();
    fs::write(lower.join("diff.txt"), b_diff).unwrap();
    fs::write(lower.join("del.txt"), b_del).unwrap();
    fs::write(lower.join("victim.txt"), b_victim).unwrap();
    fs::write(lower.join("keep.txt"), b_keep).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let branch = BranchId::new("main");

    let (mut journal, _) = Journal::open(&state).unwrap();
    assert_eq!(
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap(),
        5
    );

    // 1. Overwrite same.txt with identical bytes (deduped in CAS), then overwrite again with new bytes.
    assert!(cas.put_bytes(b_same).unwrap().deduped);
    let same_v2 = b"updated-same-v2"; // 15B
    assert!(!cas.put_bytes(same_v2).unwrap().deduped);

    // 2. Truncate diff.txt to new bytes.
    let diff_v2 = b"new"; // 3B
    assert!(!cas.put_bytes(diff_v2).unwrap().deduped);

    // 3. Create mover.txt (5B) and rename over untouched baseline victim.txt.
    let mover_bytes = b"mover"; // 5B
    assert!(!cas.put_bytes(mover_bytes).unwrap().deduped);

    let events = vec![
        make_event(
            OpKind::Write,
            "main",
            "same.txt",
            None,
            file_state(b_same, 0o644),
            file_state(b_same, 0o644),
        ),
        make_event(
            OpKind::Write,
            "main",
            "same.txt",
            None,
            file_state(b_same, 0o644),
            file_state(same_v2, 0o644),
        ),
        make_event(
            OpKind::Truncate,
            "main",
            "diff.txt",
            None,
            file_state(b_diff, 0o644),
            file_state(diff_v2, 0o644),
        ),
        make_event(
            OpKind::Unlink,
            "main",
            "del.txt",
            None,
            file_state(b_del, 0o644),
            FileState::default(),
        ),
        make_event(
            OpKind::Create,
            "main",
            "mover.txt",
            None,
            FileState::default(),
            file_state(mover_bytes, 0o644),
        ),
        make_event(
            OpKind::Rename,
            "main",
            "mover.txt",
            Some("victim.txt"),
            file_state(b_victim, 0o644),
            file_state(mover_bytes, 0o644),
        ),
    ];
    journal.commit(events).unwrap();

    let stats = collect_workspace_stats(&state, &branch).unwrap();
    // physical: 12 (b_same) + 12 (b_diff) + 14 (b_del) + 11 (b_victim) + 10 (b_keep) + 15 (same_v2) + 3 (diff_v2) + 5 (mover) = 82
    assert_eq!(stats.cas_physical_bytes, 82);
    // logical:
    // keep.txt (10, updated_seq=0)
    // + same.txt baseline (12) + Write1 (12) + Write2 (15) = 39
    // + diff.txt baseline (12) + Truncate (3) = 15
    // + del.txt baseline (14)
    // + mover.txt Create (5) + victim.txt overwritten baseline (11) = 16
    // total = 94
    assert_eq!(stats.cas_logical_bytes, 94);
    assert!(stats.cas_logical_bytes >= stats.cas_physical_bytes);
    assert!(stats.cas_dedup_ratio > 0.0);
    assert!((stats.cas_dedup_ratio - (1.0 - 82.0 / 94.0)).abs() < 1e-9);
}

#[test]
fn cas_logical_bytes_includes_chmodded_baseline_files() {
    let tmp = tempdir().unwrap();
    let lower = tmp.path().join("lower");
    let state = tmp.path().join("state");
    fs::create_dir_all(lower.join("sub")).unwrap();

    let b_only = b"chmod-baseline-bytes"; // 20B
    let b_tw = b"chmod-then-write"; // 16B
    let b_tw_v2 = b"updated-after-chmod!!"; // 21B

    fs::write(lower.join("chmod_only.txt"), b_only).unwrap();
    fs::write(lower.join("sub/chmod_then_write.txt"), b_tw).unwrap();

    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    let branch = BranchId::new("main");

    let (mut journal, _) = Journal::open(&state).unwrap();
    assert_eq!(
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &branch)
            .unwrap(),
        3
    );

    assert!(!cas.put_bytes(b_tw_v2).unwrap().deduped);

    let events = vec![
        make_event(
            OpKind::Chmod,
            "main",
            "chmod_only.txt",
            None,
            file_state(b_only, 0o644),
            file_state(b_only, 0o755),
        ),
        make_event(
            OpKind::Chmod,
            "main",
            "chmod_only.txt",
            None,
            file_state(b_only, 0o755),
            file_state(b_only, 0o600),
        ),
        make_event(
            OpKind::Chmod,
            "main",
            "sub",
            None,
            dir_state(0o755),
            dir_state(0o700),
        ),
        make_event(
            OpKind::Chmod,
            "main",
            "sub/chmod_then_write.txt",
            None,
            file_state(b_tw, 0o644),
            file_state(b_tw, 0o755),
        ),
        make_event(
            OpKind::Write,
            "main",
            "sub/chmod_then_write.txt",
            None,
            file_state(b_tw, 0o755),
            file_state(b_tw_v2, 0o755),
        ),
    ];
    journal.commit(events).unwrap();

    let stats = collect_workspace_stats(&state, &branch).unwrap();
    // physical: 20 (b_only) + 16 (b_tw) + 21 (b_tw_v2) = 57
    assert_eq!(stats.cas_physical_bytes, 57);
    // logical: 20 (chmod_only baseline counted once) + 16 (chmod_then_write baseline counted once) + 21 (Write) = 57
    assert_eq!(stats.cas_logical_bytes, 57);
    assert!(stats.cas_logical_bytes >= stats.cas_physical_bytes);
}

#[test]
fn submit_write_after_create_absorbs_create_unit_only_when_folding_into_buffered_create() {
    let win = Duration::from_millis(200);
    let t0 = Instant::now();

    // 1. Same-window Create(1) + submit_write_after_create(Write, ops=1) -> coalesced_count == 1;
    // then submit_write(Write, ops=1) -> coalesced_count == 2.
    let mut coal = WriteCoalescer::new(win);
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Create,
                "new.txt",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"", 0o644),
                1,
            ),
            t0,
        )
        .is_empty()
    );

    assert!(
        coal.submit_write_after_create(
            make_draft(
                OpKind::Write,
                "new.txt",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"hi\n", 0o644),
                2,
            ),
            t0 + Duration::from_millis(20),
        )
        .is_empty()
    );
    let mut snapshot = coal.drain_all();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].op, OpKind::Create);
    assert_eq!(snapshot[0].meta.coalesced_count, 1);
    assert_eq!(
        snapshot[0].after_state.content_hash,
        Some(ContentHash::of(b"hi\n"))
    );

    // Re-run full sequence without draining between writes: Create(1) -> after_create(1) -> write(1) == 2.
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Create,
                "new.txt",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"", 0o644),
                10,
            ),
            t0,
        )
        .is_empty()
    );
    assert!(
        coal.submit_write_after_create(
            make_draft(
                OpKind::Write,
                "new.txt",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"hi\n", 0o644),
                11,
            ),
            t0 + Duration::from_millis(20),
        )
        .is_empty()
    );
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Write,
                "new.txt",
                "agent:a",
                "s1",
                file_state(b"hi\n", 0o644),
                file_state(b"hi\nmore\n", 0o644),
                12,
            ),
            t0 + Duration::from_millis(40),
        )
        .is_empty()
    );
    snapshot = coal.drain_all();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].op, OpKind::Create);
    assert_eq!(snapshot[0].meta.coalesced_count, 2);
    assert_eq!(
        snapshot[0].after_state.content_hash,
        Some(ContentHash::of(b"hi\nmore\n"))
    );

    // 2. Same-window Create(1) + submit_write_after_create(Write, ops=4) -> coalesced_count == 4.
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Create,
                "burst.txt",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"", 0o644),
                20,
            ),
            t0,
        )
        .is_empty()
    );
    let mut burst_write = make_draft(
        OpKind::Write,
        "burst.txt",
        "agent:a",
        "s1",
        FileState::default(),
        file_state(b"1234", 0o644),
        21,
    );
    burst_write.meta.coalesced_count = 4;
    assert!(
        coal.submit_write_after_create(burst_write, t0 + Duration::from_millis(30))
            .is_empty()
    );
    let burst = coal.drain_all();
    assert_eq!(burst.len(), 1);
    assert_eq!(burst[0].op, OpKind::Create);
    assert_eq!(burst[0].meta.coalesced_count, 4);

    // 3. Cross-window: Create expires and flushes first, then submit_write_after_create(Write, ops=1)
    // emits two separate events (Create(1) and Write(1)) without losing write count.
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Create,
                "delayed.txt",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"", 0o644),
                30,
            ),
            t0,
        )
        .is_empty()
    );
    let flushed_create = coal.drain_expired(t0 + win);
    assert_eq!(flushed_create.len(), 1);
    assert_eq!(flushed_create[0].op, OpKind::Create);
    assert_eq!(flushed_create[0].meta.coalesced_count, 1);

    assert!(
        coal.submit_write_after_create(
            make_draft(
                OpKind::Write,
                "delayed.txt",
                "agent:a",
                "s1",
                file_state(b"", 0o644),
                file_state(b"late", 0o644),
                31,
            ),
            t0 + win + Duration::from_millis(10),
        )
        .is_empty()
    );
    let flushed_write = coal.drain_all();
    assert_eq!(flushed_write.len(), 1);
    assert_eq!(flushed_write[0].op, OpKind::Write);
    assert_eq!(flushed_write[0].meta.coalesced_count, 1);

    // Also verify expired Create still in buffer when submit_write_after_create arrives flushes Create(1) and buffers Write(1).
    assert!(
        coal.submit_write(
            make_draft(
                OpKind::Create,
                "expired_in_buf.txt",
                "agent:a",
                "s1",
                FileState::default(),
                file_state(b"", 0o644),
                40,
            ),
            t0,
        )
        .is_empty()
    );
    let displaced = coal.submit_write_after_create(
        make_draft(
            OpKind::Write,
            "expired_in_buf.txt",
            "agent:a",
            "s1",
            file_state(b"", 0o644),
            file_state(b"after", 0o644),
            41,
        ),
        t0 + win,
    );
    assert_eq!(displaced.len(), 1);
    assert_eq!(displaced[0].op, OpKind::Create);
    assert_eq!(displaced[0].meta.coalesced_count, 1);
    let remaining = coal.drain_all();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].op, OpKind::Write);
    assert_eq!(remaining[0].meta.coalesced_count, 1);
}

#[test]
fn path_router_no_bypass_and_reload_preserves_bypass_enabled() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join(".epochfsignore"),
        "dist/\n*.log\nsecret:*.secret\n",
    )
    .unwrap();

    let mut router = PathRouter::load_with_bypass(dir.path(), false).unwrap();
    assert!(!router.bypass_enabled());
    assert_eq!(
        router.rules(),
        &["*.epochfs-conflict.*", ".epochfs-conflict.*"]
    );

    // .git remains GitProtected; .epochfsignore remains Tracked.
    assert_eq!(
        router.route(&RelPath::new(".git").unwrap()),
        PathRoute::GitProtected
    );
    assert_eq!(
        router.route(&RelPath::new(".git/HEAD").unwrap()),
        PathRoute::GitProtected
    );
    assert_eq!(
        router.route(&RelPath::new(".epochfsignore").unwrap()),
        PathRoute::Tracked
    );

    // Sensitive rules (default + secret:) remain Bypassed.
    assert_eq!(
        router.route(&RelPath::new(".env").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "secret:.env".into(),
            group_prefix: RelPath::new(".env").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("keys/api.secret").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "secret:*.secret".into(),
            group_prefix: RelPath::new("keys/api.secret").unwrap(),
        }
    );

    // Internal sidecar rules remain Bypassed.
    assert_eq!(
        router.route(&RelPath::new("src/main.rs.epochfs-conflict.1").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.epochfs-conflict.*".into(),
            group_prefix: RelPath::new("src").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new(".epochfs-conflict.2").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.epochfs-conflict.*".into(),
            group_prefix: RelPath::new(".epochfs-conflict.2").unwrap(),
        }
    );

    // Build/cache defaults and non-secret .epochfsignore rules are Tracked when bypass_enabled == false.
    for tracked_path in [
        "target/debug/deps/foo.d",
        "target",
        "node_modules/pkg/index.js",
        "py/__pycache__/mod.pyc",
        ".pytest_cache/v/cache/nodeids",
        "src/main.o",
        "top.d",
        "dist/bundle.js",
        "logs/run.log",
    ] {
        assert_eq!(
            router.route(&RelPath::new(tracked_path).unwrap()),
            PathRoute::Tracked,
            "expected {tracked_path} to be Tracked with bypass_enabled=false"
        );
    }

    // reload() MUST preserve bypass_enabled == false while picking up new secret: rules.
    fs::write(
        dir.path().join(".epochfsignore"),
        "*.tmp\nsecret:tokens/*.txt\n",
    )
    .unwrap();
    router.reload(dir.path()).unwrap();
    assert!(!router.bypass_enabled());
    assert_eq!(
        router.route(&RelPath::new("scratch.tmp").unwrap()),
        PathRoute::Tracked
    );
    assert_eq!(
        router.route(&RelPath::new("target/app").unwrap()),
        PathRoute::Tracked
    );
    assert_eq!(
        router.route(&RelPath::new("tokens/auth.txt").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "secret:tokens/*.txt".into(),
            group_prefix: RelPath::new("tokens/auth.txt").unwrap(),
        }
    );

    // set_bypass_enabled(true) re-enables build/cache defaults and non-secret .epochfsignore lines.
    router.set_bypass_enabled(dir.path(), true).unwrap();
    assert!(router.bypass_enabled());
    assert_eq!(
        router.route(&RelPath::new("target/app").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "**/target/**".into(),
            group_prefix: RelPath::new("target").unwrap(),
        }
    );
    assert_eq!(
        router.route(&RelPath::new("scratch.tmp").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.tmp".into(),
            group_prefix: RelPath::new("scratch.tmp").unwrap(),
        }
    );
    router.reload(dir.path()).unwrap();
    assert!(router.bypass_enabled());
}

#[test]
fn path_router_fast_path_equivalence_for_defaults_and_extensions() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join(".epochfsignore"),
        "*.log\n**/custom_cache/**\ndist/\ngen/**/*.rs\nexact.txt\n",
    )
    .unwrap();
    let router = PathRouter::load(dir.path()).unwrap();

    let cases = [
        (
            "target",
            PathRoute::Bypassed {
                matched_rule: "**/target/**".into(),
                group_prefix: RelPath::new("target").unwrap(),
            },
        ),
        (
            "crates/a/target/debug/target/libfoo.rlib",
            PathRoute::Bypassed {
                matched_rule: "**/target/**".into(),
                group_prefix: RelPath::new("crates/a/target").unwrap(),
            },
        ),
        ("target_other/src/lib.rs", PathRoute::Tracked),
        (
            "web/node_modules/react/index.js",
            PathRoute::Bypassed {
                matched_rule: "**/node_modules/**".into(),
                group_prefix: RelPath::new("web/node_modules").unwrap(),
            },
        ),
        (
            "pkg/__pycache__/a.pyc",
            PathRoute::Bypassed {
                matched_rule: "**/__pycache__/**".into(),
                group_prefix: RelPath::new("pkg/__pycache__").unwrap(),
            },
        ),
        (
            ".pytest_cache/README.md",
            PathRoute::Bypassed {
                matched_rule: "**/.pytest_cache/**".into(),
                group_prefix: RelPath::new(".pytest_cache").unwrap(),
            },
        ),
        (
            "build/foo.o",
            PathRoute::Bypassed {
                matched_rule: "*.o".into(),
                group_prefix: RelPath::new("build").unwrap(),
            },
        ),
        (
            "foo.d",
            PathRoute::Bypassed {
                matched_rule: "*.d".into(),
                group_prefix: RelPath::new("foo.d").unwrap(),
            },
        ),
        (
            "dir.o/main.rs",
            PathRoute::Bypassed {
                matched_rule: "*.o".into(),
                group_prefix: RelPath::new("dir.o").unwrap(),
            },
        ),
        (
            "logs/sub/out.log",
            PathRoute::Bypassed {
                matched_rule: "*.log".into(),
                group_prefix: RelPath::new("logs").unwrap(),
            },
        ),
        (
            "a/custom_cache/item",
            PathRoute::Bypassed {
                matched_rule: "**/custom_cache/**".into(),
                group_prefix: RelPath::new("a/custom_cache").unwrap(),
            },
        ),
        (
            "dist/app.js",
            PathRoute::Bypassed {
                matched_rule: "dist/".into(),
                group_prefix: RelPath::new("dist").unwrap(),
            },
        ),
        (
            "gen/x/y/mod.rs",
            PathRoute::Bypassed {
                matched_rule: "gen/**/*.rs".into(),
                group_prefix: RelPath::new("gen").unwrap(),
            },
        ),
        (
            "exact.txt",
            PathRoute::Bypassed {
                matched_rule: "exact.txt".into(),
                group_prefix: RelPath::new("exact.txt").unwrap(),
            },
        ),
        ("sub/exact.txt", PathRoute::Tracked),
    ];

    for (path, expected) in cases {
        assert_eq!(
            router.route(&RelPath::new(path).unwrap()),
            expected,
            "route mismatch for {path}"
        );
    }
}

#[test]
fn inode_table_btree_prefix_collect_handles_hyphenated_siblings() {
    use epochfs_core::runtime::SharedInodeTable;
    use std::path::Path;

    let inodes = SharedInodeTable::new();
    let dir_ino = inodes.get_or_alloc("a/b".into());
    let child_ino = inodes.get_or_alloc("a/b/c".into());
    let hyphen_ino = inodes.get_or_alloc("a/b-other/d".into());
    let under_ino = inodes.get_or_alloc("a/b_other/e".into());

    let mut collected = inodes.collect_prefix_entries(Path::new("a/b"));
    collected.sort_by_key(|(ino, _)| *ino);
    assert_eq!(
        collected,
        vec![
            (dir_ino, std::path::PathBuf::from("a/b")),
            (child_ino, std::path::PathBuf::from("a/b/c")),
        ]
    );

    let removed = inodes.remove_path_or_subtree(Path::new("a/b"));
    assert_eq!(removed, vec![dir_ino, child_ino]);
    assert!(!inodes.is_live(dir_ino));
    assert!(!inodes.is_live(child_ino));
    assert!(inodes.is_live(hyphen_ino));
    assert!(inodes.is_live(under_ino));
}

mod wht02_deferred_cas_tests {
    use std::ffi::OsStr;
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use epochfs_core::cas::{CasConfig, CasStore};
    use epochfs_core::coalesce::PathRouter;
    use epochfs_core::intercept::{
        InterceptConfig, SetattrSpec, SharedInterceptRuntime, ViewSessionCore, open_flags,
    };
    use epochfs_core::model::{
        ActorId, BranchId, ConflictMode, ConflictStatusFilter, ContentHash, EvidenceSource, OpKind,
        RelPath, Result as CoreResult, SessionId, ToolContext, TrustLevel,
    };
    use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
    use epochfs_core::runtime::ROOT_INODE_ID;
    use epochfs_core::version::{HistoryFilterExt, RestoreOptions};
    use epochfs_core::wal_meta::Journal;
    use epochfs_core::wal_meta::recovery::{FsckMode, RecoveryOptions, recover_branch};
    use tempfile::tempdir;

    struct ViewMappedProbe;

    impl AttributionProbe for ViewMappedProbe {
        fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let (actor, session) = match view_id {
                "sess-b" => ("agent:claude", "sess-b"),
                _ => ("agent:antigravity", "sess-a"),
            };
            Ok(AttributedIdentity {
                actor_id: ActorId::new(actor),
                session_id: SessionId::new(session),
                tool: ToolContext {
                    tool_name: format!("writer-{pid}"),
                    pid,
                    ppid: 1,
                    exe_basename: "writer".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

    fn generate_4kib_blocks(count: usize, seed: u64) -> Vec<Vec<u8>> {
        let mut state = seed;
        (0..count)
            .map(|idx| {
                let mut block = vec![0u8; 4096];
                // Embed block index header + SplitMix64 stream so all 100 blocks are unique.
                block[..8].copy_from_slice(&(idx as u64).to_le_bytes());
                for chunk in block[8..].as_chunks_mut::<8>().0 {
                    state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
                    let mut z = state;
                    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                    z ^= z >> 31;
                    *chunk = z.to_le_bytes();
                }
                block
            })
            .collect()
    }

    fn count_cas_blobs(cas_dir: &Path) -> usize {
        if !cas_dir.exists() {
            return 0;
        }
        let mut total = 0usize;
        for entry in fs::read_dir(cas_dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str == "tmp" || name_str.len() != 2 {
                continue;
            }
            let p = entry.path();
            if p.is_dir() {
                total += fs::read_dir(p)
                    .unwrap()
                    .filter(|e| e.as_ref().unwrap().path().is_file())
                    .count();
            }
        }
        total
    }

    fn count_pending_files(deferred_dir: &Path) -> usize {
        if !deferred_dir.exists() {
            return 0;
        }
        fs::read_dir(deferred_dir)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .and_then(|s| s.to_str())
                    == Some("pending")
            })
            .count()
    }

    fn setup_intercept(
        root: &Path,
        coalesce_window: Duration,
        seed_files: &[(&str, &[u8])],
    ) -> (
        std::path::PathBuf,
        std::path::PathBuf,
        CasStore,
        Arc<SharedInterceptRuntime>,
    ) {
        let lower_dir = root.join("lower");
        let state_dir = root.join("state");
        fs::create_dir_all(&lower_dir).unwrap();
        for (rel, bytes) in seed_files {
            let abs = lower_dir.join(rel);
            if let Some(p) = abs.parent() {
                fs::create_dir_all(p).unwrap();
            }
            fs::write(&abs, bytes).unwrap();
        }
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch = BranchId::new("main");
        let (mut journal, _) = Journal::open_for_branch(&state_dir, &branch).unwrap();
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
            .unwrap();
        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas.clone(),
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id: branch,
                coalesce_window,
            },
            Arc::new(ViewMappedProbe),
        )
        .unwrap();
        (lower_dir, state_dir, cas, shared)
    }

    fn overwrite_file_once(
        view: &mut ViewSessionCore,
        pid: u32,
        ino: u64,
        payload: &[u8],
        do_fsync: bool,
    ) {
        let (fh, _) = view
            .open_existing(pid, 1000, ino, open_flags::O_WRONLY | open_flags::O_TRUNC)
            .unwrap();
        let written = view.write_handle(pid, fh, 0, payload).unwrap();
        assert_eq!(written as usize, payload.len());
        if do_fsync {
            view.fsync_handle(pid, 1000, fh, false).unwrap();
        }
        view.flush_handle(pid, 1000, fh).unwrap();
        view.release_handle(pid, 1000, fh).unwrap();
    }

    #[test]
    fn deferred_cas_100x4kib_20ms_coalescing_vs_zero_window_and_cp50_restore() {
        let blocks = generate_4kib_blocks(100, 2026_1226);
        let initial_seed = vec![0xAAu8; 4096];

        // 1. Control group (`--coalesce-ms 0`): every close writes immediately to CAS + WAL.
        let tmp_zero = tempdir().unwrap();
        let (lower_zero, state_zero, cas_zero, shared_zero) = setup_intercept(
            tmp_zero.path(),
            Duration::ZERO,
            &[("burst.bin", &initial_seed)],
        );
        {
            let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_zero), "sess-a");
            let attr = view
                .lookup_op(ROOT_INODE_ID, OsStr::new("burst.bin"))
                .unwrap();
            for (idx, block) in blocks.iter().enumerate() {
                overwrite_file_once(&mut view, 101, attr.ino, block, idx + 1 == blocks.len());
            }
        }
        shared_zero.shutdown();
        let zero_cas_count = count_cas_blobs(cas_zero.cas_dir());
        assert_eq!(
            zero_cas_count, 101,
            "0ms control should persist seed + 100 distinct CAS objects"
        );
        assert_eq!(
            fs::read(lower_zero.join("burst.bin")).unwrap(),
            blocks[99],
            "0ms control final bytes"
        );
        let _ = state_zero;

        // 2. Experimental group (`--coalesce-ms 200`): 100 x 4KiB saves at 20ms intervals, final fsync.
        let tmp_coal = tempdir().unwrap();
        let (lower_coal, state_coal, cas_coal, shared_coal) = setup_intercept(
            tmp_coal.path(),
            Duration::from_millis(200),
            &[("burst.bin", &initial_seed)],
        );
        let deferred_dir = shared_coal.staging().deferred_dir().to_path_buf();
        {
            let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_coal), "sess-a");
            let attr = view
                .lookup_op(ROOT_INODE_ID, OsStr::new("burst.bin"))
                .unwrap();
            for (idx, block) in blocks.iter().enumerate() {
                let is_last = idx + 1 == blocks.len();
                overwrite_file_once(&mut view, 101, attr.ino, block, is_last);
                // `lower_dir` must reflect the new 4KiB payload immediately after every non-fsync close.
                assert_eq!(
                    fs::read(lower_coal.join("burst.bin")).unwrap(),
                    *block,
                    "lower_dir must immediately expose save #{}",
                    idx + 1
                );
                if idx == 0 {
                    // Right after save #1 (non-fsync), its hash is NOT in CAS yet and 1 .pending snapshot exists.
                    assert!(
                        !cas_coal.contains(&ContentHash::of(block)),
                        "save #1 must remain deferred out of CAS immediately after non-fsync close"
                    );
                    assert_eq!(count_pending_files(&deferred_dir), 1);
                } else if idx == 1 {
                    // Save #2 superseded save #1 within 20ms: save #1 was NEVER written to CAS!
                    assert!(
                        !cas_coal.contains(&ContentHash::of(&blocks[0])),
                        "superseded save #1 must NEVER be written to CAS"
                    );
                    assert_eq!(count_pending_files(&deferred_dir), 1);
                }
                if !is_last {
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }

        assert_eq!(
            count_pending_files(&deferred_dir),
            0,
            "final fsync must solidify and remove all .pending files"
        );
        let coal_cas_count = count_cas_blobs(cas_coal.cas_dir());
        assert!(
            coal_cas_count <= 8 && coal_cas_count < zero_cas_count / 10,
            "200ms deferred CAS should write far fewer CAS objects than 0ms ({coal_cas_count} vs {zero_cas_count})"
        );
        assert!(
            !cas_coal.contains(&ContentHash::of(&blocks[0])),
            "superseded intermediate save #1 must still be absent from CAS after completion"
        );
        assert!(
            cas_coal.contains(&ContentHash::of(&blocks[99])),
            "final fsynced save #100 must be persisted in CAS"
        );

        let events = shared_coal
            .engine()
            .with_journal_mut(false, |j| {
                j.db().query_history_ext(&HistoryFilterExt {
                    branch: Some("main".into()),
                    op: Some(OpKind::Write),
                    limit: 200,
                    ..Default::default()
                })
            })
            .unwrap();
        let total_coalesced: u32 = events.iter().map(|e| e.meta.coalesced_count).sum();
        assert_eq!(
            total_coalesced, 100,
            "coalesced_count across folded events must sum to 100 saves"
        );
        shared_coal.shutdown();
        drop(shared_coal);

        // Offline fsck with content verification proves zero dangling CAS references.
        {
            let branch = BranchId::new("main");
            let router = PathRouter::load(&lower_coal).unwrap();
            let (mut j, open_rep) = Journal::open_for_branch(&state_coal, &branch).unwrap();
            let rep = recover_branch(
                &mut j,
                &open_rep,
                &state_coal,
                &lower_coal,
                &branch,
                &cas_coal,
                &router,
                &RecoveryOptions {
                    mode: FsckMode::OfflineRepair,
                    verify_content: true,
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(rep.ok, "fsck errors: {:?}", rep.errors);
            assert_eq!(rep.dangling_refs, 0);
        }

        // 3. Checkpoint `cp-50` after save #50, continue saves #51..#100, restore `cp-50` -> exact 4096B match!
        let tmp_cp = tempdir().unwrap();
        let (lower_cp, state_cp, cas_cp, shared_cp) = setup_intercept(
            tmp_cp.path(),
            Duration::from_millis(200),
            &[("burst.bin", &initial_seed)],
        );
        {
            let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared_cp), "sess-a");
            let attr = view
                .lookup_op(ROOT_INODE_ID, OsStr::new("burst.bin"))
                .unwrap();
            for (idx, block) in blocks.iter().enumerate() {
                let save_no = idx + 1;
                overwrite_file_once(&mut view, 101, attr.ino, block, save_no == 100);
                if save_no == 50 {
                    let cp = shared_cp
                        .create_checkpoint_live(
                            "cp-50",
                            Some("after save 50".into()),
                            Some((ActorId::new("agent:antigravity"), SessionId::new("sess-a"))),
                        )
                        .unwrap();
                    assert_eq!(cp.name, "cp-50");
                    assert!(
                        cas_cp.contains(&ContentHash::of(&blocks[49])),
                        "checkpoint cp-50 barrier must immediately solidify save #50 into CAS"
                    );
                } else if save_no < 100 {
                    thread::sleep(Duration::from_millis(5));
                }
            }
            assert_eq!(fs::read(lower_cp.join("burst.bin")).unwrap(), blocks[99]);

            let restore_rep = shared_cp
                .restore_live(RestoreOptions {
                    rev: "cp-50".into(),
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(restore_rep.target_rev, "cp-50");
            assert_eq!(
                fs::read(lower_cp.join("burst.bin")).unwrap(),
                blocks[49],
                "restoring cp-50 must match save #50 byte-for-byte (4096/4096)"
            );
        }
        shared_cp.shutdown();
        drop(shared_cp);
        {
            let branch = BranchId::new("main");
            let router = PathRouter::load(&lower_cp).unwrap();
            let (mut j, open_rep) = Journal::open_for_branch(&state_cp, &branch).unwrap();
            let rep = recover_branch(
                &mut j,
                &open_rep,
                &state_cp,
                &lower_cp,
                &branch,
                &cas_cp,
                &router,
                &RecoveryOptions {
                    mode: FsckMode::OfflineRepair,
                    verify_content: true,
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(rep.ok, "cp-50 restore fsck errors: {:?}", rep.errors);
            assert_eq!(rep.dangling_refs, 0);
        }
    }

    #[test]
    fn deferred_cas_solidification_triggers_expiry_fsync_fsyncdir_cross_read_conflict_and_structural_ops()
     {
        // A. Background flusher window expiry solidifies `.pending` into CAS + WAL and removes `.pending`.
        {
            let tmp = tempdir().unwrap();
            let (_lower, _state, cas, shared) = setup_intercept(
                tmp.path(),
                Duration::from_millis(70),
                &[("exp.txt", b"seed")],
            );
            let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-a");
            let attr = view
                .lookup_op(ROOT_INODE_ID, OsStr::new("exp.txt"))
                .unwrap();
            let payload = b"expired-by-bg-flusher";
            let hash = ContentHash::of(payload);
            overwrite_file_once(&mut view, 101, attr.ino, payload, false);
            assert!(!cas.contains(&hash));
            assert_eq!(count_pending_files(shared.staging().deferred_dir()), 1);

            // CAS publication precedes WAL sync and pending-file cleanup. Wait for
            // both effects, including on slower disks, without forcing a flush.
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while (!cas.contains(&hash)
                || count_pending_files(shared.staging().deferred_dir()) != 0)
                && std::time::Instant::now() < deadline
            {
                thread::sleep(Duration::from_millis(10));
            }
            assert!(
                cas.contains(&hash),
                "background flusher must solidify deferred snapshot upon window expiry"
            );
            assert_eq!(count_pending_files(shared.staging().deferred_dir()), 0);
            drop(view);
            shared.shutdown();
        }

        // B. Long window (5s) deterministic barrier triggers:
        //    1) Cross-session read solidifies immediately and backs ReadSet by CAS + WAL;
        //    2) Explicit `fsync` (`explicit_fsynced == true`, including post-fsync write before close) and `fsyncdir_op`;
        //    3) Cross-session concurrent write conflict (`Sidecar` and `Reject`);
        //    4) Structural mutations (`unlink`, `rename`, path `setattr`/`truncate`) + post-flush `StagedFile` hardlink CoW.
        let tmp = tempdir().unwrap();
        let (lower_dir, state_dir, cas, shared) = setup_intercept(
            tmp.path(),
            Duration::from_secs(5),
            &[
                ("read_cross.txt", b"r0"),
                ("fsync_sticky.txt", b"f0"),
                ("dir_sync/item.txt", b"d0"),
                ("conflict_sc.txt", b"base-100"),
                ("conflict_rej.txt", b"base-rej"),
                ("to_unlink.txt", b"u0"),
                ("to_rename.txt", b"m0"),
                ("to_trunc.txt", b"0123456789"),
                ("dup_cow.txt", b"c0"),
            ],
        );
        let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-a");
        let view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-b");

        // B1. Cross-session read mid-window solidifies Session A's deferred write before Session B records ReadSet.
        {
            let attr_a = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("read_cross.txt"))
                .unwrap();
            let v_a = b"written-by-session-a-unfsynced";
            let h_a = ContentHash::of(v_a);
            overwrite_file_once(&mut view_a, 101, attr_a.ino, v_a, false);
            assert!(
                !cas.contains(&h_a),
                "must be deferred before cross-session read"
            );
            assert!(shared.engine().has_deferred_cas(
                &BranchId::new("main"),
                &RelPath::new("read_cross.txt").unwrap()
            ));

            let attr_b = view_b
                .lookup_op(ROOT_INODE_ID, OsStr::new("read_cross.txt"))
                .unwrap();
            let (r_fh, _) = view_b
                .open_existing(202, 1000, attr_b.ino, open_flags::O_RDONLY)
                .unwrap();
            assert!(
                cas.contains(&h_a),
                "cross-session open_existing(O_RDONLY) must immediately solidify deferred CAS blob"
            );
            let read_bytes = view_b.read_handle(r_fh, 0, 128).unwrap();
            assert_eq!(read_bytes, v_a);
            view_b.release_handle(202, 1000, r_fh).unwrap();

            let rs = shared
                .engine()
                .with_journal_mut(false, |j| {
                    j.db().list_readset(
                        Some(&SessionId::new("sess-b")),
                        Some(&BranchId::new("main")),
                    )
                })
                .unwrap();
            assert_eq!(rs.len(), 1);
            assert_eq!(rs[0].content_hash, h_a);
            assert!(
                rs[0].first_seq >= 1,
                "ReadSet must bind to persisted WAL seq"
            );
        }

        // B2. `explicit_fsynced == true` on open handle + `fsyncdir_op` on directory.
        {
            let attr = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("fsync_sticky.txt"))
                .unwrap();
            let (fh, _) = view_a
                .open_existing(
                    101,
                    1000,
                    attr.ino,
                    open_flags::O_WRONLY | open_flags::O_TRUNC,
                )
                .unwrap();
            view_a.write_handle(101, fh, 0, b"part1").unwrap();
            view_a.fsync_handle(101, 1000, fh, false).unwrap();
            assert!(cas.contains(&ContentHash::of(b"part1")));
            // Write more on the same handle (`explicit_fsynced` already true) and close without a second fsync:
            view_a.write_handle(101, fh, 5, b"-part2").unwrap();
            view_a.flush_handle(101, 1000, fh).unwrap();
            view_a.release_handle(101, 1000, fh).unwrap();
            assert!(
                cas.contains(&ContentHash::of(b"part1-part2")),
                "handle with explicit_fsynced==true must solidify immediately on close"
            );

            let dir_attr = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("dir_sync"))
                .unwrap();
            let item_attr = view_a
                .lookup_op(dir_attr.ino, OsStr::new("item.txt"))
                .unwrap();
            let dir_payload = b"deferred-inside-subdir";
            let dir_hash = ContentHash::of(dir_payload);
            overwrite_file_once(&mut view_a, 101, item_attr.ino, dir_payload, false);
            assert!(!cas.contains(&dir_hash));
            let dir_fh = view_a.opendir_op(dir_attr.ino).unwrap();
            view_a.fsyncdir_op(dir_attr.ino, dir_fh, false).unwrap();
            view_a.releasedir_op(dir_fh);
            assert!(
                cas.contains(&dir_hash),
                "fsyncdir_op must immediately solidify deferred writes under that directory"
            );
        }

        // B3. Cross-session concurrent write / conflict (`Sidecar` AND `Reject`) mid-window.
        {
            let attr_a = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("conflict_sc.txt"))
                .unwrap();
            let attr_b = view_b
                .lookup_op(ROOT_INODE_ID, OsStr::new("conflict_sc.txt"))
                .unwrap();
            // Both open at baseline "base-100".
            let (fh_a, _) = view_a
                .open_existing(
                    101,
                    1000,
                    attr_a.ino,
                    open_flags::O_WRONLY | open_flags::O_TRUNC,
                )
                .unwrap();
            let (fh_b, _) = view_b
                .open_existing(
                    202,
                    1000,
                    attr_b.ino,
                    open_flags::O_WRONLY | open_flags::O_TRUNC,
                )
                .unwrap();

            // Session A writes "alpha-150" and closes WITHOUT fsync -> deferred!
            view_a.write_handle(101, fh_a, 0, b"alpha-150").unwrap();
            view_a.flush_handle(101, 1000, fh_a).unwrap();
            view_a.release_handle(101, 1000, fh_a).unwrap();
            let h_150 = ContentHash::of(b"alpha-150");
            assert!(
                !cas.contains(&h_150),
                "Session A write should be deferred before Session B conflicts"
            );

            // Session B writes "beta-200" and closes WITHOUT fsync -> solidifies Session A's "alpha-150"
            // into CAS + WAL first, materializes sidecar, and commits conflict immediately!
            view_b.write_handle(202, fh_b, 0, b"beta-200").unwrap();
            view_b.flush_handle(202, 1000, fh_b).unwrap();
            view_b.release_handle(202, 1000, fh_b).unwrap();
            let h_200 = ContentHash::of(b"beta-200");
            assert!(
                cas.contains(&h_150) && cas.contains(&h_200),
                "cross-session conflict must solidify both prev_hash and curr_hash into CAS"
            );
            let conflicts = shared
                .engine()
                .with_journal_mut(false, |j| {
                    j.db().list_conflicts(
                        Some(&BranchId::new("main")),
                        ConflictStatusFilter::Open,
                        None,
                    )
                })
                .unwrap();
            assert_eq!(conflicts.len(), 1);
            assert_eq!(conflicts[0].prev_hash, Some(h_150));
            assert_eq!(conflicts[0].curr_hash, Some(h_200));
            let sc_rel = conflicts[0].sidecar_path.as_ref().unwrap();
            assert_eq!(
                fs::read(lower_dir.join(sc_rel.as_str())).unwrap(),
                b"alpha-150"
            );

            // Now verify `ConflictMode::Reject` mid-window also solidifies Session A's deferred write first!
            shared.set_conflict_mode(ConflictMode::Reject);
            let rej_a = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("conflict_rej.txt"))
                .unwrap();
            let rej_b = view_b
                .lookup_op(ROOT_INODE_ID, OsStr::new("conflict_rej.txt"))
                .unwrap();
            let (rfh_a, _) = view_a
                .open_existing(
                    101,
                    1000,
                    rej_a.ino,
                    open_flags::O_WRONLY | open_flags::O_TRUNC,
                )
                .unwrap();
            let (rfh_b, _) = view_b
                .open_existing(
                    202,
                    1000,
                    rej_b.ino,
                    open_flags::O_WRONLY | open_flags::O_TRUNC,
                )
                .unwrap();
            view_a.write_handle(101, rfh_a, 0, b"rej-winner-a").unwrap();
            view_a.flush_handle(101, 1000, rfh_a).unwrap();
            view_a.release_handle(101, 1000, rfh_a).unwrap();
            let h_rej_a = ContentHash::of(b"rej-winner-a");
            assert!(!cas.contains(&h_rej_a));

            view_b.write_handle(202, rfh_b, 0, b"rej-loser-b").unwrap();
            #[cfg(unix)]
            let expected_eagain = libc::EAGAIN;
            #[cfg(not(unix))]
            let expected_eagain = 11;
            assert_eq!(
                view_b.flush_handle(202, 1000, rfh_b).unwrap_err(),
                expected_eagain
            );
            view_b.release_handle(202, 1000, rfh_b).unwrap();
            assert!(
                cas.contains(&h_rej_a),
                "Reject conflict detection must solidify prior session's deferred write into CAS"
            );
            shared.set_conflict_mode(ConflictMode::Sidecar);
        }

        // B4. Structural mutations (`unlink`, `rename`, path `setattr`/`truncate`) + post-flush `StagedFile` CoW.
        {
            let u_attr = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("to_unlink.txt"))
                .unwrap();
            let h_u = ContentHash::of(b"deferred-before-unlink");
            overwrite_file_once(
                &mut view_a,
                101,
                u_attr.ino,
                b"deferred-before-unlink",
                false,
            );
            assert!(!cas.contains(&h_u));
            view_a
                .remove_entry_op(101, 1000, ROOT_INODE_ID, OsStr::new("to_unlink.txt"), false)
                .unwrap();
            assert!(
                cas.contains(&h_u),
                "unlink must solidify deferred write first so Unlink before_state exists in CAS"
            );

            let m_attr = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("to_rename.txt"))
                .unwrap();
            let h_m = ContentHash::of(b"deferred-before-rename");
            overwrite_file_once(
                &mut view_a,
                101,
                m_attr.ino,
                b"deferred-before-rename",
                false,
            );
            assert!(!cas.contains(&h_m));
            view_a
                .rename_op(
                    101,
                    1000,
                    ROOT_INODE_ID,
                    OsStr::new("to_rename.txt"),
                    ROOT_INODE_ID,
                    OsStr::new("renamed_done.txt"),
                    0,
                )
                .unwrap();
            assert!(
                cas.contains(&h_m),
                "rename must solidify deferred write first"
            );

            let t_attr = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("to_trunc.txt"))
                .unwrap();
            let h_t = ContentHash::of(b"deferred-before-truncate");
            overwrite_file_once(
                &mut view_a,
                101,
                t_attr.ino,
                b"deferred-before-truncate",
                false,
            );
            assert!(!cas.contains(&h_t));
            view_a
                .setattr_op(
                    101,
                    1000,
                    t_attr.ino,
                    SetattrSpec {
                        size: Some(8),
                        ..Default::default()
                    },
                )
                .unwrap();
            assert!(
                cas.contains(&h_t) && cas.contains(&ContentHash::of(b"deferred")),
                "path truncate must solidify deferred write before truncating"
            );

            // Post-flush write on an open dup'd handle must break hardlink with `.pending`!
            let c_attr = view_a
                .lookup_op(ROOT_INODE_ID, OsStr::new("dup_cow.txt"))
                .unwrap();
            let (cfh, _) = view_a
                .open_existing(
                    101,
                    1000,
                    c_attr.ino,
                    open_flags::O_WRONLY | open_flags::O_TRUNC,
                )
                .unwrap();
            view_a.write_handle(101, cfh, 0, b"flush-1").unwrap();
            view_a.flush_handle(101, 1000, cfh).unwrap();
            // While `cfh` is still open (simulating `dup()`), write again and trigger external solidification
            // BEFORE sealing the second write, proving `.pending` from `flush-1` was NOT corrupted!
            view_a.write_handle(101, cfh, 0, b"flush-2-longer").unwrap();
            assert!(
                shared
                    .solidify_deferred_for_path(&RelPath::new("dup_cow.txt").unwrap())
                    .unwrap()
            );
            assert!(cas.contains(&ContentHash::of(b"flush-1")));
            view_a.flush_handle(101, 1000, cfh).unwrap();
            view_a.release_handle(101, 1000, cfh).unwrap();
        }

        drop(view_a);
        drop(view_b);
        shared.shutdown();
        drop(shared);

        let branch = BranchId::new("main");
        let router = PathRouter::load(&lower_dir).unwrap();
        let (mut j, open_rep) = Journal::open_for_branch(&state_dir, &branch).unwrap();
        let rep = recover_branch(
            &mut j,
            &open_rep,
            &state_dir,
            &lower_dir,
            &branch,
            &cas,
            &router,
            &RecoveryOptions {
                mode: FsckMode::OfflineRepair,
                verify_content: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(rep.ok, "final fsck errors: {:?}", rep.errors);
        assert_eq!(rep.dangling_refs, 0);
        assert_eq!(
            count_pending_files(state_dir.join("staging/deferred/main").as_path()),
            0
        );
    }

    #[test]
    fn open_create_exceeding_coalesce_window_folds_into_single_create_event() {
        let tmp = tempdir().unwrap();
        let (_lower_dir, state_dir, _cas, shared) =
            setup_intercept(tmp.path(), Duration::from_millis(30), &[]);
        let view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "sess-a");

        // 1. `open(O_CREAT)` held open longer than `coalesce_window` (80ms > 30ms) before
        //    `write` + `close` must NOT split into `[Create(0B), Write(payload)]`.
        let (_, fh, _) = view_a
            .create_file(
                101,
                1000,
                ROOT_INODE_ID,
                OsStr::new("slow_bash.txt"),
                0o644,
                0,
                open_flags::O_WRONLY | open_flags::O_CREAT,
            )
            .unwrap();
        thread::sleep(Duration::from_millis(85));
        let payload = b"payload-after-85ms\n";
        view_a.write_handle(101, fh, 0, payload).unwrap();
        view_a.flush_handle(101, 1000, fh).unwrap();
        view_a.release_handle(101, 1000, fh).unwrap();

        // 2. Empty `touch` (`open(O_CREAT)` held open 85ms > 30ms then closed with 0 writes)
        //    must still auto-flush via background flusher once the handle closes.
        let (_, empty_fh, _) = view_a
            .create_file(
                101,
                1000,
                ROOT_INODE_ID,
                OsStr::new("slow_empty.txt"),
                0o644,
                0,
                open_flags::O_WRONLY | open_flags::O_CREAT,
            )
            .unwrap();
        thread::sleep(Duration::from_millis(85));
        view_a.flush_handle(101, 1000, empty_fh).unwrap();
        view_a.release_handle(101, 1000, empty_fh).unwrap();
        thread::sleep(Duration::from_millis(75));

        let db_live = super::MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let empty_events = db_live
            .query_history(&super::HistoryFilter {
                branch: Some("main".to_string()),
                path: Some(RelPath::new("slow_empty.txt").unwrap()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            empty_events.len(),
            1,
            "empty create must auto-flush once handle closes: {empty_events:?}"
        );
        assert_eq!(empty_events[0].op, OpKind::Create);
        assert_eq!(empty_events[0].after_state.size, 0);

        let bash_events = db_live
            .query_history(&super::HistoryFilter {
                branch: Some("main".to_string()),
                path: Some(RelPath::new("slow_bash.txt").unwrap()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            bash_events.len(),
            1,
            "slow open(O_CREAT)->write->close must fold into 1 Create event, got: {bash_events:?}"
        );
        assert_eq!(bash_events[0].op, OpKind::Create);
        assert_eq!(
            bash_events[0].after_state.content_hash,
            Some(ContentHash::of(payload))
        );
        assert_eq!(bash_events[0].meta.coalesced_count, 1);

        drop(view_a);
        shared.shutdown();
    }
}

#[test]
fn unlink_never_overtakes_the_create_of_the_same_path() {
    // An `O_CREAT` handle is still open on a file that was renamed away from `c`, which is why the
    // path is pinned. Then another `c` is created and deleted.
    let win = Duration::from_millis(25);
    let t0 = Instant::now();
    let (branch, path) = (BranchId::new("main"), RelPath::new("c").unwrap());
    let mut coal = WriteCoalescer::new(win);
    coal.pin_open_create(branch, path, t0);
    let created = file_state(b"new", 0o644);
    let draft = |op, before, after, ts| make_draft(op, "c", "agent:a", "s1", before, after, ts);
    assert!(
        coal.submit_write(
            draft(OpKind::Create, FileState::default(), created.clone(), 1),
            t0,
        )
        .is_empty()
    );
    assert!(
        coal.try_buffer_ephemeral_unlink(
            draft(OpKind::Unlink, created, FileState::default(), 2),
            t0,
        )
        .is_none()
    );
    let ops: Vec<OpKind> = coal.drain_expired(t0 + win).iter().map(|e| e.op).collect();
    assert_eq!(ops, [OpKind::Create, OpKind::Unlink]);
}
