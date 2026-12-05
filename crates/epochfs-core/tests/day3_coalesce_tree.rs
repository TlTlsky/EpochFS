use std::fs;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::{DraftEvent, PathRoute, PathRouter, WriteCoalescer};
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EventMeta, EvidenceSource, FileKind, FileState, InodeId,
    OpKind, RelPath, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::version::{HistoryFilter, collect_workspace_stats, seed_workspace_baseline};
use epochfs_core::wal_meta::{Journal, MetaDb, WalWriter, encode_event};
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
    //   keep.txt (10, updated_seq=0)
    //   + same.txt baseline (12) + Write1 (12) + Write2 (15) = 39
    //   + diff.txt baseline (12) + Truncate (3) = 15
    //   + del.txt baseline (14)
    //   + mover.txt Create (5) + victim.txt overwritten baseline (11) = 16
    //   total = 94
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
    //    then submit_write(Write, ops=1) -> coalesced_count == 2.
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
    //    emits two separate events (Create(1) and Write(1)) without losing write count.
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
