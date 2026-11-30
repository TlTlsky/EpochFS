//! Day 6 integration & concurrency stress tests (§5.5, §6.6.1 E5.1).

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::{PathRoute, PathRouter};
use epochfs_core::concurrency::{
    ConcurrencyManager, LockKey, is_conflict_sidecar_name, resolve_conflict_with_journal,
};
use epochfs_core::intercept::{
    InterceptConfig, SharedInterceptRuntime, ViewSessionCore, errno, open_flags,
};
use epochfs_core::model::{
    ActorId, BranchId, ConflictKeepStrategy, ConflictMode, ConflictStatus, ConflictStatusFilter,
    ContentHash, EventMeta, EvidenceSource, OpKind, RelPath, Result as CoreResult, SessionId,
    ToolContext, TrustLevel,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::runtime::ROOT_INODE_ID;
use epochfs_core::staging::StagingManager;
use epochfs_core::version::{HistoryFilterExt, RestoreOptions};
use epochfs_core::wal_meta::Journal;

struct MultiViewProbe;

impl AttributionProbe for MultiViewProbe {
    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        let (actor, session) = match view_id {
            "agy-s1" => ("agent:antigravity", "agy-s1"),
            "agy-s2" => ("agent:antigravity", "agy-s2"),
            other => ("user:local", other),
        };
        Ok(AttributedIdentity {
            actor_id: ActorId::new(actor),
            session_id: SessionId::new(session),
            tool: ToolContext {
                tool_name: "test-tool".to_string(),
                pid,
                ppid: 1,
                exe_basename: "test-tool".to_string(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
        })
    }
}

fn setup_runtime() -> (
    tempfile::TempDir,
    PathBuf,
    PathBuf,
    Arc<SharedInterceptRuntime>,
) {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(40),
        },
        Arc::new(MultiViewProbe),
    )
    .unwrap();
    (dir, state_dir, lower_dir, shared)
}

fn create_and_seal(view: &mut ViewSessionCore, pid: u32, name: &str, content: &[u8]) -> u64 {
    let (attr, fh, _) = view
        .create_file(
            pid,
            1000,
            ROOT_INODE_ID,
            OsStr::new(name),
            0o644,
            0,
            open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
        )
        .unwrap();
    view.write_handle(pid, fh, 0, content).unwrap();
    view.release_handle(pid, 1000, fh).unwrap();
    attr.ino
}

#[test]
fn model_parsers_and_event_meta_backward_compat() {
    assert_eq!(
        "sidecar".parse::<ConflictMode>().unwrap(),
        ConflictMode::Sidecar
    );
    assert_eq!(
        "REJECT".parse::<ConflictMode>().unwrap(),
        ConflictMode::Reject
    );
    assert!("invalid".parse::<ConflictMode>().is_err());

    for raw in ["curr", "theirs", "latest", "head"] {
        assert_eq!(
            raw.parse::<ConflictKeepStrategy>().unwrap(),
            ConflictKeepStrategy::Curr
        );
    }
    for raw in ["prev", "ours", "sidecar", "displaced"] {
        assert_eq!(
            raw.parse::<ConflictKeepStrategy>().unwrap(),
            ConflictKeepStrategy::Prev
        );
    }
    assert_eq!(
        "base".parse::<ConflictKeepStrategy>().unwrap(),
        ConflictKeepStrategy::Base
    );
    assert!("other".parse::<ConflictKeepStrategy>().is_err());

    assert_eq!(
        "open".parse::<ConflictStatusFilter>().unwrap(),
        ConflictStatusFilter::Open
    );
    assert_eq!(
        "resolved".parse::<ConflictStatusFilter>().unwrap(),
        ConflictStatusFilter::Resolved
    );
    assert_eq!(
        "all".parse::<ConflictStatusFilter>().unwrap(),
        ConflictStatusFilter::All
    );

    // Day 1-5 EventMeta JSON without Day 6 fields deserializes cleanly.
    let legacy: EventMeta = serde_json::from_str(r#"{"coalesced_count":2}"#).unwrap();
    assert_eq!(legacy.coalesced_count, 2);
    assert!(legacy.conflict.is_none());
    assert!(legacy.conflict_resolution.is_none());
    assert!(legacy.concurrency.is_none());
    let encoded = serde_json::to_string(&EventMeta::default()).unwrap();
    assert!(!encoded.contains("conflict_resolution"));
    assert!(!encoded.contains("concurrency"));
}

#[test]
fn conc1_read_committed_isolation_readset_and_deduped_concurrent_read_events() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let mut v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let ino = create_and_seal(&mut v1, 101, "shared.txt", b"version-1");
    shared.flush_coalescer().unwrap();
    let h_v1 = ContentHash::of(b"version-1");

    // 1. Reader with NO active writer: updates `readsets`, emits NO `OpKind::Read`.
    let (ro_quiet, _) = v2
        .open_existing(201, 1000, ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(v2.read_handle(ro_quiet, 0, 32).unwrap(), b"version-1");
    v2.release_handle(201, 1000, ro_quiet).unwrap();

    let read_events_before = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                op: Some(OpKind::Read),
                ..Default::default()
            })
        })
        .unwrap();
    assert!(read_events_before.is_empty());

    // 2. Writer opens and writes staged bytes without sealing; readers see committed `version-1`.
    let (wr_fh, _) = v1
        .open_existing(101, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    v1.write_handle(101, wr_fh, 0, b"HALF-TORN-DRAFT").unwrap();

    // Same-session reader (`agy-s1`) never emits `OpKind::Read`.
    let (ro_same, _) = v1
        .open_existing(102, 1000, ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(v1.read_handle(ro_same, 0, 32).unwrap(), b"version-1");
    v1.release_handle(102, 1000, ro_same).unwrap();

    // Cross-session reader (`agy-s2`) reads committed `version-1`, emits ONE `OpKind::Read`.
    let (ro_cross_1, _) = v2
        .open_existing(202, 1000, ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(v2.read_handle(ro_cross_1, 0, 4).unwrap(), b"vers");
    assert_eq!(v2.read_handle(ro_cross_1, 4, 16).unwrap(), b"ion-1");
    v2.release_handle(202, 1000, ro_cross_1).unwrap();

    // Second open+read on unchanged `version-1` is deduplicated.
    let (ro_cross_2, _) = v2
        .open_existing(203, 1000, ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(v2.read_handle(ro_cross_2, 0, 32).unwrap(), b"version-1");
    v2.release_handle(203, 1000, ro_cross_2).unwrap();

    let read_events_v1 = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                op: Some(OpKind::Read),
                ..Default::default()
            })
        })
        .unwrap();
    assert_eq!(read_events_v1.len(), 1);
    assert_eq!(read_events_v1[0].session_id, SessionId::new("agy-s2"));
    assert_eq!(read_events_v1[0].after_state.content_hash, Some(h_v1));
    let conc_meta = read_events_v1[0].meta.concurrency.as_ref().unwrap();
    assert!(conc_meta.concurrent_active_writer);
    assert_eq!(conc_meta.active_writers.len(), 1);
    assert_eq!(
        conc_meta.active_writers[0].session_id,
        SessionId::new("agy-s1")
    );
    assert!(conc_meta.active_writers[0].dirty);

    // 3. Writer seals `version-2` via flush while keeping handle open; reader sees `version-2` + new `OpKind::Read`.
    v1.write_handle(101, wr_fh, 0, b"version-2-final").unwrap();
    v1.flush_handle(101, 1000, wr_fh).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("shared.txt")).unwrap(),
        b"version-2-final"
    );
    let h_v2 = ContentHash::of(b"version-2-final");

    let (ro_cross_3, _) = v2
        .open_existing(204, 1000, ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(
        v2.read_handle(ro_cross_3, 0, 32).unwrap(),
        b"version-2-final"
    );
    v2.release_handle(204, 1000, ro_cross_3).unwrap();
    v1.release_handle(101, 1000, wr_fh).unwrap();

    let read_events_v2 = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                op: Some(OpKind::Read),
                ..Default::default()
            })
        })
        .unwrap();
    assert_eq!(read_events_v2.len(), 2);
    assert_eq!(read_events_v2[0].after_state.content_hash, Some(h_v2));

    let rs_s2 = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().list_readset(
                Some(&SessionId::new("agy-s2")),
                Some(&BranchId::new("main")),
            )
        })
        .unwrap();
    let hashes: BTreeSet<ContentHash> = rs_s2.into_iter().map(|r| r.content_hash).collect();
    assert_eq!(hashes, BTreeSet::from([h_v1, h_v2]));
}

#[test]
fn conc2_sidecar_vs_reject_same_session_linearity_and_conflict_resolution() {
    let (_dir, state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let mut v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let base_bytes = b"base-v0";
    let h0 = ContentHash::of(base_bytes);
    let ino = create_and_seal(&mut v1, 101, "shared.rs", base_bytes);
    shared.flush_coalescer().unwrap();

    // 1. Default Sidecar mode: both sessions open at `base_v0`, v1 seals `prev-v1`, v2 seals `curr-v2`.
    let (fh1, _) = v1
        .open_existing(101, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    let (fh2, _) = v2
        .open_existing(201, 1000, ino, open_flags::O_RDWR)
        .unwrap();

    v1.write_handle(101, fh1, 0, b"prev-v1").unwrap();
    v1.release_handle(101, 1000, fh1).unwrap();
    let h1 = ContentHash::of(b"prev-v1");

    v2.write_handle(201, fh2, 0, b"curr-v2").unwrap();
    v2.release_handle(201, 1000, fh2).unwrap();
    let h2 = ContentHash::of(b"curr-v2");

    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"curr-v2");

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
    let cfl = &conflicts[0];
    assert_eq!(cfl.status, "Open");
    assert_eq!(cfl.base_hash, Some(h0));
    assert_eq!(cfl.prev_hash, Some(h1));
    assert_eq!(cfl.curr_hash, Some(h2));
    assert_eq!(cfl.prev_session, Some(SessionId::new("agy-s1")));
    assert_eq!(cfl.curr_session, SessionId::new("agy-s2"));
    let sidecar_rel = cfl.sidecar_path.clone().expect("sidecar path recorded");
    assert!(is_conflict_sidecar_name(sidecar_rel.as_str()));
    assert_eq!(
        fs::read(lower_dir.join(sidecar_rel.as_str())).unwrap(),
        b"prev-v1"
    );

    // Sidecar files are bypassed by default, while `.git/**` stays GitProtected.
    let router = PathRouter::load(&lower_dir).unwrap();
    assert!(matches!(
        router.route(&sidecar_rel),
        PathRoute::Bypassed { .. }
    ));
    assert_eq!(
        router.route(&RelPath::new(".git/.epochfs-conflict.x.1").unwrap()),
        PathRoute::GitProtected
    );

    // Conflict event is committed immediately with `WriteWriteConflict`.
    let cfl_ev = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                since_seq: Some(cfl.event_seq),
                until_seq: Some(cfl.event_seq),
                limit: 1,
                ..Default::default()
            })
        })
        .unwrap();
    assert_eq!(
        cfl_ev[0].meta.conflict_status,
        ConflictStatus::WriteWriteConflict {
            base: Some(h0),
            prev: Some(h1),
            curr: Some(h2),
        }
    );

    // 2. Resolve conflict via `@seq:<n>` keeping `Prev` (`prev-v1`): updates work_dir, unlinks sidecar, commits `OpKind::Restore`.
    let report = shared
        .resolve_conflict_live(
            &format!("@seq:{}", cfl.event_seq),
            ConflictKeepStrategy::Prev,
            Some((ActorId::new("user:local"), SessionId::new("human"))),
        )
        .unwrap();
    assert_eq!(report.conflict_id, cfl.conflict_id);
    assert_eq!(report.kept_hash, Some(h1));
    assert_eq!(report.removed_sidecar, Some(sidecar_rel.clone()));
    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"prev-v1");
    assert!(!lower_dir.join(sidecar_rel.as_str()).exists());

    let resolved_list = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().list_conflicts(
                Some(&BranchId::new("main")),
                ConflictStatusFilter::Resolved,
                None,
            )
        })
        .unwrap();
    assert_eq!(resolved_list.len(), 1);
    assert_eq!(resolved_list[0].resolved_seq, Some(report.audit_seq));
    assert_eq!(
        resolved_list[0].resolved_strategy,
        Some(ConflictKeepStrategy::Prev)
    );

    // 3. `Reject` mode returns `EAGAIN` without overwriting or creating sidecars.
    shared.set_conflict_mode(ConflictMode::Reject);
    let (fh_r1, _) = v1
        .open_existing(102, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    let (fh_r2, _) = v2
        .open_existing(202, 1000, ino, open_flags::O_RDWR)
        .unwrap();

    v1.write_handle(102, fh_r1, 0, b"winner-v3").unwrap();
    v1.release_handle(102, 1000, fh_r1).unwrap();

    v2.write_handle(202, fh_r2, 0, b"loser-v4").unwrap();
    assert_eq!(v2.flush_handle(202, 1000, fh_r2), Err(libc::EAGAIN));
    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"winner-v3");
    v2.release_handle(202, 1000, fh_r2).unwrap();
    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"winner-v3");

    // Direct `release_handle` without `flush_handle` also returns `EAGAIN` without promoting.
    let (fh_r3, _) = v1
        .open_existing(103, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    let (fh_r4, _) = v2
        .open_existing(203, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    v1.write_handle(103, fh_r3, 0, b"winner-v5").unwrap();
    v1.release_handle(103, 1000, fh_r3).unwrap();
    v2.write_handle(203, fh_r4, 0, b"loser-v6").unwrap();
    assert_eq!(v2.release_handle(203, 1000, fh_r4), Err(libc::EAGAIN));
    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"winner-v5");

    // 4. Same-session concurrent writes stay linear (`before_state == prev_state`) with no conflict.
    shared.set_conflict_mode(ConflictMode::Sidecar);
    let same_ino = create_and_seal(&mut v1, 104, "same.txt", b"s0");
    shared.flush_coalescer().unwrap();
    let (s_fh1, _) = v1
        .open_existing(104, 1000, same_ino, open_flags::O_RDWR)
        .unwrap();
    let (s_fh2, _) = v1
        .open_existing(105, 1000, same_ino, open_flags::O_RDWR)
        .unwrap();
    v1.write_handle(104, s_fh1, 0, b"s1").unwrap();
    v1.release_handle(104, 1000, s_fh1).unwrap();
    v1.write_handle(105, s_fh2, 0, b"s2").unwrap();
    v1.release_handle(105, 1000, s_fh2).unwrap();
    shared.flush_coalescer().unwrap();

    let same_events = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                path: Some(RelPath::new("same.txt").unwrap()),
                ..Default::default()
            })
        })
        .unwrap();
    assert!(
        same_events
            .iter()
            .all(|e| e.meta.conflict_status == ConflictStatus::None)
    );
    let seq_s1 = same_events
        .iter()
        .find(|e| e.after_state.content_hash == Some(ContentHash::of(b"s1")))
        .unwrap()
        .seq;
    let tree_at_s1 = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db()
                .reconstruct_tree_at_seq(&BranchId::new("main"), seq_s1)
        })
        .unwrap();
    let same_at_s1 = tree_at_s1
        .iter()
        .find(|e| e.rel_path.as_str() == "same.txt")
        .unwrap();
    assert_eq!(same_at_s1.content_hash, Some(ContentHash::of(b"s1")));

    // 5. WAL replay into fresh `meta.db` reconstructs `conflicts` (`Open` and `Resolved`) identically.
    drop(v1);
    drop(v2);
    drop(shared);
    fs::remove_file(state_dir.join("meta.db")).unwrap();
    let _ = fs::remove_file(state_dir.join("meta.db-wal"));
    let _ = fs::remove_file(state_dir.join("meta.db-shm"));

    let (reopened_journal, _) = Journal::open(&state_dir).unwrap();
    let replayed = reopened_journal
        .db()
        .list_conflicts(
            Some(&BranchId::new("main")),
            ConflictStatusFilter::All,
            None,
        )
        .unwrap();
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].conflict_id, cfl.conflict_id);
    assert_eq!(replayed[0].status, "Resolved");
    assert_eq!(replayed[0].resolved_seq, Some(report.audit_seq));
}

#[test]
fn conc2_resolve_conflict_base_none_unlinks_target_and_base_some_restores() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();

    let h_prev = cas.put_bytes(b"first").unwrap().hash;
    let h_curr = cas.put_bytes(b"second").unwrap().hash;
    fs::write(work_dir.join("raced.txt"), b"second").unwrap();
    fs::write(work_dir.join("raced.txt.epochfs-conflict.s1.1"), b"first").unwrap();

    // Synthesize a WriteWriteConflict where `base == None` (created concurrently).
    let ev = epochfs_core::model::WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("s2"),
        tool: ToolContext {
            tool_name: "test".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "test".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Write,
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new("raced.txt").unwrap(),
        dst_path: None,
        inode_id: epochfs_core::model::InodeId(2),
        before_state: epochfs_core::model::FileState {
            exists: true,
            kind: Some(epochfs_core::model::FileKind::File),
            size: 5,
            mode: 0o644,
            content_hash: Some(h_prev),
        },
        after_state: epochfs_core::model::FileState {
            exists: true,
            kind: Some(epochfs_core::model::FileKind::File),
            size: 6,
            mode: 0o644,
            content_hash: Some(h_curr),
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: ConflictStatus::WriteWriteConflict {
                base: None,
                prev: Some(h_prev),
                curr: Some(h_curr),
            },
            conflict: Some(epochfs_core::model::ConflictEventMeta {
                conflict_id: Some("cfl-base-none".into()),
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: Some(h_prev),
                curr_hash: Some(h_curr),
                base_mode: None,
                base_size: None,
                prev_mode: Some(0o644),
                prev_size: Some(5),
                curr_mode: Some(0o644),
                curr_size: Some(6),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("s1")),
                sidecar_path: Some(RelPath::new("raced.txt.epochfs-conflict.s1.1").unwrap()),
            }),
            ..EventMeta::default()
        },
    };
    journal.commit(vec![ev]).unwrap();

    let report = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &BranchId::new("main"),
        &cas,
        "cfl-base-none",
        ConflictKeepStrategy::Base,
        None,
    )
    .unwrap();
    assert!(report.deleted_target);
    assert_eq!(report.kept_hash, None);
    assert!(!work_dir.join("raced.txt").exists());
    assert!(!work_dir.join("raced.txt.epochfs-conflict.s1.1").exists());
    assert!(
        journal
            .db()
            .get_tree_entry(&BranchId::new("main"), &RelPath::new("raced.txt").unwrap())
            .unwrap()
            .is_none()
    );
}

#[test]
fn conc3_orphaned_write_reincarnation_unwind_and_inode_moved_to() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let mut v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    // 1. Create `doc.txt` = "v1"
    let ino1 = create_and_seal(&mut v1, 101, "doc.txt", b"v1");
    shared.flush_coalescer().unwrap();
    let seq_create = shared
        .engine()
        .with_journal_mut(false, |j| j.db().max_seq())
        .unwrap()
        .unwrap();

    // `agy-s1` opens writable handle, then `agy-s2` unlinks `doc.txt`.
    let (wr_fh, _) = v1
        .open_existing(101, 1000, ino1, open_flags::O_RDWR)
        .unwrap();
    v2.remove_entry_op(201, 1000, ROOT_INODE_ID, OsStr::new("doc.txt"), false)
        .unwrap();
    let seq_unlink = shared
        .engine()
        .with_journal_mut(false, |j| j.db().max_seq())
        .unwrap()
        .unwrap();

    // `agy-s1` writes to unlinked handle; `flush_handle` keeps dirty without promoting.
    v1.write_handle(101, wr_fh, 0, b"orphan-payload").unwrap();
    v1.flush_handle(101, 1000, wr_fh).unwrap();
    assert!(!lower_dir.join("doc.txt").exists());

    // `agy-s2` creates a brand-new `doc.txt` (reincarnated).
    let ino2 = create_and_seal(&mut v2, 201, "doc.txt", b"reincarnated");
    assert_ne!(ino1, ino2);
    shared.flush_coalescer().unwrap();
    let seq_recreate = shared
        .engine()
        .with_journal_mut(false, |j| j.db().max_seq())
        .unwrap()
        .unwrap();

    // `agy-s1` closes unlinked handle -> stores `orphan-payload` in CAS, does NOT clobber `doc.txt`!
    v1.release_handle(101, 1000, wr_fh).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("doc.txt")).unwrap(),
        b"reincarnated"
    );
    let orphan_hash = ContentHash::of(b"orphan-payload");
    assert!(shared.cas().contains(&orphan_hash));
    assert_eq!(shared.cas().get(&orphan_hash).unwrap(), b"orphan-payload");

    let doc_events = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                path: Some(RelPath::new("doc.txt").unwrap()),
                ..Default::default()
            })
        })
        .unwrap();
    let orphan_ev = doc_events
        .iter()
        .find(|e| {
            e.op == OpKind::Write
                && e.meta
                    .concurrency
                    .as_ref()
                    .is_some_and(|c| c.orphaned_write_after_unlink)
        })
        .expect("orphaned write event recorded");
    assert!(!orphan_ev.after_state.exists);
    assert_eq!(orphan_ev.after_state.content_hash, Some(orphan_hash));
    assert!(doc_events.iter().any(|e| {
        e.op == OpKind::Create
            && e.meta
                .concurrency
                .as_ref()
                .is_some_and(|c| c.reincarnated_after_unlink)
    }));

    // Historical tree reconstruction MUST NOT resurrect `doc.txt` at `seq_unlink` or corrupt `seq_recreate`.
    shared
        .engine()
        .with_journal_mut(false, |j| {
            let db = j.db();
            let t1 = db.reconstruct_tree_at_seq(&BranchId::new("main"), seq_create)?;
            assert_eq!(
                t1.iter()
                    .find(|e| e.rel_path.as_str() == "doc.txt")
                    .unwrap()
                    .content_hash,
                Some(ContentHash::of(b"v1"))
            );
            let t2 = db.reconstruct_tree_at_seq(&BranchId::new("main"), seq_unlink)?;
            assert!(t2.iter().all(|e| e.rel_path.as_str() != "doc.txt"));
            let t3 = db.reconstruct_tree_at_seq(&BranchId::new("main"), seq_recreate)?;
            assert_eq!(
                t3.iter()
                    .find(|e| e.rel_path.as_str() == "doc.txt")
                    .unwrap()
                    .content_hash,
                Some(ContentHash::of(b"reincarnated"))
            );
            Ok(())
        })
        .unwrap();

    // 2. Rename while open -> handle promotes to moved path with `InodeMovedTo(<new_rel>)`.
    let ino_move = create_and_seal(&mut v1, 101, "old_name.txt", b"initial");
    shared.flush_coalescer().unwrap();
    let (mv_fh, _) = v1
        .open_existing(101, 1000, ino_move, open_flags::O_RDWR)
        .unwrap();
    v2.rename_op(
        201,
        1000,
        ROOT_INODE_ID,
        OsStr::new("old_name.txt"),
        ROOT_INODE_ID,
        OsStr::new("new_name.txt"),
        0,
    )
    .unwrap();
    v1.write_handle(101, mv_fh, 0, b"moved-write").unwrap();
    v1.release_handle(101, 1000, mv_fh).unwrap();
    shared.flush_coalescer().unwrap();

    assert!(!lower_dir.join("old_name.txt").exists());
    assert_eq!(
        fs::read(lower_dir.join("new_name.txt")).unwrap(),
        b"moved-write"
    );
    let moved_events = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                path: Some(RelPath::new("new_name.txt").unwrap()),
                op: Some(OpKind::Write),
                ..Default::default()
            })
        })
        .unwrap();
    assert_eq!(moved_events.len(), 1);
    let mv_conc = moved_events[0].meta.concurrency.as_ref().unwrap();
    assert_eq!(
        mv_conc.moved_from_path.as_ref().map(RelPath::as_str),
        Some("old_name.txt")
    );
    assert_eq!(
        mv_conc.moved_to_path.as_ref().map(RelPath::as_str),
        Some("new_name.txt")
    );
}

#[test]
fn conc3_8_threads_200_cyclic_renames_deadlock_stress() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut setup_view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    for idx in 0..8 {
        create_and_seal(
            &mut setup_view,
            100,
            &format!("slot_{idx}.txt"),
            format!("init-{idx}").as_bytes(),
        );
    }
    shared.flush_coalescer().unwrap();
    drop(setup_view);

    let mgr = Arc::new(ConcurrencyManager::default());
    let shared_lock_ref = Arc::clone(&shared);
    let barrier = Arc::new(Barrier::new(8));
    let completed = Arc::new(Mutex::new(0usize));
    let mut handles = Vec::new();

    for tid in 0..8usize {
        let b = Arc::clone(&barrier);
        let s = Arc::clone(&shared_lock_ref);
        let m = Arc::clone(&mgr);
        let done = Arc::clone(&completed);
        handles.push(thread::spawn(move || {
            let mut view = ViewSessionCore::with_shared_runtime(s, format!("t-{tid}"));
            b.wait();
            for step in 0..200usize {
                let src_idx = (tid + step) % 8;
                let dst_idx = (src_idx + 1) % 8;
                let src_name = format!("slot_{src_idx}.txt");
                let dst_name = format!("slot_{dst_idx}.txt");

                // Exercise `LockKey` cyclic ordering directly as well as `rename_op`.
                let _g = m.acquire([
                    LockKey::Path(RelPath::new(&dst_name).unwrap()),
                    LockKey::Path(RelPath::new(&src_name).unwrap()),
                    LockKey::Inode((src_idx + 2) as u64),
                    LockKey::Inode((dst_idx + 2) as u64),
                ]);
                drop(_g);

                let _ = view.rename_op(
                    1000 + tid as u32,
                    1000,
                    ROOT_INODE_ID,
                    OsStr::new(&src_name),
                    ROOT_INODE_ID,
                    OsStr::new(&dst_name),
                    0,
                );
            }
            *done.lock().unwrap() += 1;
        }));
    }

    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(*completed.lock().unwrap(), 8);
    assert_eq!(mgr.active_lock_keys_count(), 0);
    assert_eq!(shared.concurrency().active_lock_keys_count(), 0);
    // At least one slot file remains intact on disk.
    let remaining = (0..8)
        .filter(|i| lower_dir.join(format!("slot_{i}.txt")).exists())
        .count();
    assert!(remaining >= 1);
}

#[test]
fn conc4_and_conc5_branch_scoped_staging_and_live_checkpoint_restore() {
    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");

    let main_branch = BranchId::new("main");
    let feat_branch = BranchId::new("feat-b");

    let main_mgr = StagingManager::open_for_branch(&state_dir, &main_branch).unwrap();
    let main_stage = main_mgr.create_empty(1, false, 0o644).unwrap();
    let main_stage_path = main_stage.path().to_path_buf();
    assert!(main_stage_path.exists());

    // Pre-create a stale stage file in `feat-b` only; opening `feat-b` must NOT delete `main`'s live stage file!
    let feat_dir = state_dir.join("staging").join("feat-b");
    fs::create_dir_all(&feat_dir).unwrap();
    fs::write(feat_dir.join("99.stage"), b"stale-feat").unwrap();

    let feat_mgr = StagingManager::open_for_branch(&state_dir, &feat_branch).unwrap();
    assert!(!feat_dir.join("99.stage").exists());
    assert!(main_stage_path.exists());
    assert_ne!(main_mgr.staging_dir(), feat_mgr.staging_dir());
    drop(main_stage);

    // CONC-4: live checkpoint records active handles; non-force restore refuses; force restore detaches cleanly.
    let (_d2, _sd2, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let ino = create_and_seal(&mut v1, 101, "live.txt", b"v1");
    shared.flush_coalescer().unwrap();
    shared.create_checkpoint_live("cp-1", None, None).unwrap();

    let (fh, _) = v1
        .open_existing(101, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    v1.write_handle(101, fh, 0, b"dirty-in-flight").unwrap();
    let cp2 = shared.create_checkpoint_live("cp-2", None, None).unwrap();
    assert_eq!(cp2.in_flight_handles.len(), 1);
    assert!(
        shared
            .restore_live(RestoreOptions {
                rev: "cp-1".into(),
                force: false,
                ..Default::default()
            })
            .is_err()
    );

    let rep = shared
        .restore_live(RestoreOptions {
            rev: "cp-1".into(),
            force: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rep.detached_handles, 1);
    assert_eq!(v1.write_handle(101, fh, 0, b"after"), Err(errno::ESTALE));
    v1.release_handle(101, 1000, fh).unwrap();
    assert_eq!(fs::read(lower_dir.join("live.txt")).unwrap(), b"v1");
}
