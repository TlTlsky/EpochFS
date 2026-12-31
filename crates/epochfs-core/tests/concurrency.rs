//! integration & concurrency stress tests (, E5.1).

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

    // EventMeta JSON without fields deserializes cleanly.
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
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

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
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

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
            false,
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

    #[cfg(unix)]
    const EAGAIN_ERRNO: i32 = libc::EAGAIN;
    #[cfg(not(unix))]
    const EAGAIN_ERRNO: i32 = 11;

    v2.write_handle(202, fh_r2, 0, b"loser-v4").unwrap();
    assert_eq!(v2.flush_handle(202, 1000, fh_r2), Err(EAGAIN_ERRNO));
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
    assert_eq!(v2.release_handle(203, 1000, fh_r4), Err(EAGAIN_ERRNO));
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
    // `s_fh2` now rebases onto the committed `s1` (#9), so its write would otherwise fold
    // into the same coalescer window; flush to keep `s1` as its own history point.
    shared.flush_coalescer().unwrap();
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
            let view = ViewSessionCore::with_shared_runtime(s, format!("t-{tid}"));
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

#[test]
fn resolve_conflict_live_force_refusal_and_detachment_including_keep_base() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    // 1. Real Sidecar conflict on `shared.rs`
    let ino = create_and_seal(&mut v1, 101, "shared.rs", b"base-v0");
    shared.flush_coalescer().unwrap();

    let (fh1, _) = v1
        .open_existing(101, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    let (fh2, _) = v2
        .open_existing(201, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    v1.write_handle(101, fh1, 0, b"prev-v1").unwrap();
    v1.release_handle(101, 1000, fh1).unwrap();
    v2.write_handle(201, fh2, 0, b"curr-v2").unwrap();
    v2.release_handle(201, 1000, fh2).unwrap();

    let open_cfls = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().list_conflicts(
                Some(&BranchId::new("main")),
                ConflictStatusFilter::Open,
                None,
            )
        })
        .unwrap();
    assert_eq!(open_cfls.len(), 1);
    let cfl = &open_cfls[0];
    let sidecar_rel = cfl.sidecar_path.clone().unwrap();

    // Open an active dirty handle on `shared.rs`.
    let (fh_live, _) = v1
        .open_existing(101, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    v1.write_handle(101, fh_live, 0, b"active-dirty").unwrap();

    // `force: false` refuses with zero changes and leaves handle attached.
    let err = shared
        .resolve_conflict_live(&cfl.conflict_id, ConflictKeepStrategy::Prev, false, None)
        .unwrap_err();
    assert!(matches!(err, epochfs_core::model::EpochError::Conflict(_)));
    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"curr-v2");
    assert!(lower_dir.join(sidecar_rel.as_str()).exists());
    v1.write_handle(101, fh_live, 0, b"still-writable").unwrap();

    // `force: true` resolves conflict, detaches active handle, and returns ESTALE on subsequent I/O.
    let rep = shared
        .resolve_conflict_live(&cfl.conflict_id, ConflictKeepStrategy::Prev, true, None)
        .unwrap();
    assert_eq!(rep.detached_handles, 1);
    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"prev-v1");
    assert!(!lower_dir.join(sidecar_rel.as_str()).exists());
    assert_eq!(
        v1.write_handle(101, fh_live, 0, b"after-resolve"),
        Err(errno::ESTALE)
    );
    v1.release_handle(101, 1000, fh_live).unwrap();
    shared.flush_coalescer().unwrap();
    assert_eq!(fs::read(lower_dir.join("shared.rs")).unwrap(), b"prev-v1");

    // 2. `--keep base` when target was created in the conflict (`base == None`)
    let h_prev = shared.cas().put_bytes(b"first").unwrap().hash;
    let h_curr = shared.cas().put_bytes(b"second").unwrap().hash;
    fs::write(lower_dir.join("raced.txt"), b"second").unwrap();
    fs::write(lower_dir.join("raced.txt.epochfs-conflict.s1.1"), b"first").unwrap();
    let raced_ev = epochfs_core::model::WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-s2"),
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
        inode_id: epochfs_core::model::InodeId(99),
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
                conflict_id: Some("cfl-base-none-live".into()),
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
                prev_session: Some(SessionId::new("agy-s1")),
                sidecar_path: Some(RelPath::new("raced.txt.epochfs-conflict.s1.1").unwrap()),
            }),
            ..EventMeta::default()
        },
    };
    shared.commit_events_errno(vec![raced_ev]).unwrap();
    let ino_raced = v1.inodes.get_or_alloc(PathBuf::from("raced.txt"));
    let (fh_raced, _) = v1
        .open_existing(101, 1000, ino_raced, open_flags::O_RDWR)
        .unwrap();
    v1.write_handle(101, fh_raced, 0, b"dirty-raced").unwrap();

    assert!(matches!(
        shared.resolve_conflict_live(
            "cfl-base-none-live",
            ConflictKeepStrategy::Base,
            false,
            None,
        ),
        Err(epochfs_core::model::EpochError::Conflict(_))
    ));
    assert!(lower_dir.join("raced.txt").exists());

    let rep_base = shared
        .resolve_conflict_live("cfl-base-none-live", ConflictKeepStrategy::Base, true, None)
        .unwrap();
    assert!(rep_base.deleted_target);
    assert_eq!(rep_base.detached_handles, 1);
    assert!(!lower_dir.join("raced.txt").exists());
    assert!(!lower_dir.join("raced.txt.epochfs-conflict.s1.1").exists());
    assert_eq!(
        v1.write_handle(101, fh_raced, 0, b"after-delete"),
        Err(errno::ESTALE)
    );
    v1.release_handle(101, 1000, fh_raced).unwrap();
    shared.flush_coalescer().unwrap();

    let raced_evs = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                path: Some(RelPath::new("raced.txt").unwrap()),
                ..Default::default()
            })
        })
        .unwrap();
    assert!(
        raced_evs.iter().all(|e| e.meta.concurrency.is_none()),
        "detached handle release must discard staging without OrphanedWriteAfterUnlink: {raced_evs:?}"
    );
}

#[test]
fn last_writer_for_path_skips_orphaned_writes_and_outgoing_rename() {
    use epochfs_core::model::{FileKind, FileState, InodeId, WorkspaceEvent};
    use epochfs_core::version::TreeEntry;

    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let branch = BranchId::new("main");

    let make_ev = |actor: &str,
                   session: &str,
                   op: OpKind,
                   rel: &str,
                   dst: Option<&str>,
                   after_exists: bool| WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_000,
        actor_id: ActorId::new(actor),
        session_id: SessionId::new(session),
        tool: ToolContext {
            tool_name: "test".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "test".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: branch.clone(),
        rel_path: RelPath::new(rel).unwrap(),
        dst_path: dst.map(|d| RelPath::new(d).unwrap()),
        inode_id: InodeId(10),
        before_state: FileState::default(),
        after_state: FileState {
            exists: after_exists,
            kind: after_exists.then_some(FileKind::File),
            size: if after_exists { 5 } else { 0 },
            mode: 0o644,
            content_hash: after_exists.then(|| ContentHash::of(b"hello")),
        },
        meta: EventMeta::default(),
    };

    // 1. Writer 1 writes `a.rs` (seq 1); Writer 2 renames `a.rs -> b.rs` (seq 2);
    // then >20 `OrphanedWriteAfterUnlink` (`!after_state.exists`) events happen on `a.rs`.
    journal
        .commit(vec![make_ev(
            "agent:w1",
            "s1",
            OpKind::Create,
            "a.rs",
            None,
            true,
        )])
        .unwrap();
    journal
        .commit(vec![make_ev(
            "agent:w2",
            "s2",
            OpKind::Rename,
            "a.rs",
            Some("b.rs"),
            true,
        )])
        .unwrap();
    for _ in 0..25 {
        journal
            .commit(vec![make_ev(
                "agent:w3",
                "s3",
                OpKind::Write,
                "a.rs",
                None,
                false,
            )])
            .unwrap();
    }

    // `a.rs` is not in `tree_entries`; fallback scan must skip the 25 orphaned writes and the
    // outgoing Rename `a.rs -> b.rs`, finding `agent:w1/s1` at seq 1 (not `LIMIT 16` cutoff or `w2`).
    let lw_a = journal
        .db()
        .last_writer_for_path(&branch, &RelPath::new("a.rs").unwrap())
        .unwrap();
    assert_eq!(
        lw_a,
        Some((ActorId::new("agent:w1"), SessionId::new("s1"), 1))
    );

    // `b.rs` IS live in `tree_entries` -> O(1) lookup returns `agent:w2/s2` at seq 2.
    let lw_b = journal
        .db()
        .last_writer_for_path(&branch, &RelPath::new("b.rs").unwrap())
        .unwrap();
    assert_eq!(
        lw_b,
        Some((ActorId::new("agent:w2"), SessionId::new("s2"), 2))
    );

    // 2. Unlink stops scan and returns `None` even across >20 orphaned writes.
    journal
        .commit(vec![make_ev(
            "agent:w1",
            "s1",
            OpKind::Create,
            "c.rs",
            None,
            true,
        )])
        .unwrap();
    journal
        .commit(vec![make_ev(
            "agent:w2",
            "s2",
            OpKind::Unlink,
            "c.rs",
            None,
            false,
        )])
        .unwrap();
    for _ in 0..25 {
        journal
            .commit(vec![make_ev(
                "agent:w3",
                "s3",
                OpKind::Write,
                "c.rs",
                None,
                false,
            )])
            .unwrap();
    }
    assert_eq!(
        journal
            .db()
            .last_writer_for_path(&branch, &RelPath::new("c.rs").unwrap())
            .unwrap(),
        None
    );

    // 3. Seeded `tree_entries` row with `updated_seq == 0` returns `None`.
    drop(journal);
    let mut db = epochfs_core::wal_meta::MetaDb::open(state_dir.join("meta.db")).unwrap();
    db.replace_baseline_entries(
        &branch,
        &[TreeEntry {
            branch_id: branch.clone(),
            rel_path: RelPath::new("seeded.rs").unwrap(),
            kind: FileKind::File,
            mode: 0o644,
            size: 3,
            content_hash: Some(ContentHash::of(b"abc")),
            updated_seq: 0,
        }],
    )
    .unwrap();
    assert_eq!(
        db.last_writer_for_path(&branch, &RelPath::new("seeded.rs").unwrap())
            .unwrap(),
        None
    );
}

#[test]
fn setattr_path_refresh_scopes_base_to_same_session() {
    use epochfs_core::intercept::SetattrSpec;

    struct PidSessionProbe;
    impl AttributionProbe for PidSessionProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let session = if pid == 101 { "sess-a" } else { "sess-b" };
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:antigravity"),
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
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(40),
        },
        Arc::new(PidSessionProbe),
    )
    .unwrap();

    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let ino = create_and_seal(&mut view, 101, "scoped.txt", b"initial-v0");
    shared.flush_coalescer().unwrap();

    // Both session A (pid 101) and session B (pid 201) open `scoped.txt` in the same view.
    let (fh_a, _) = view
        .open_existing(101, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    let (fh_b, _) = view
        .open_existing(201, 1000, ino, open_flags::O_RDWR)
        .unwrap();

    // Session A calls `truncate("scoped.txt", 0)` via path-based `setattr_op`.
    view.setattr_op(
        101,
        1000,
        ino,
        SetattrSpec {
            size: Some(0),
            ..Default::default()
        },
    )
    .unwrap();

    // Session A writes via `fh_a` and seals: same-session base was refreshed, so NO conflict.
    view.write_handle(101, fh_a, 0, b"sess-a-after-trunc")
        .unwrap();
    view.release_handle(101, 1000, fh_a).unwrap();
    assert!(
        shared
            .engine()
            .with_journal_mut(false, |j| {
                j.db().list_conflicts(None, ConflictStatusFilter::All, None)
            })
            .unwrap()
            .is_empty()
    );

    // Session B writes via `fh_b` and seals: cross-session base (`initial-v0`) was preserved,
    // so `WriteWriteConflict` IS detected!
    view.write_handle(201, fh_b, 0, b"sess-b-writer").unwrap();
    view.release_handle(201, 1000, fh_b).unwrap();
    let conflicts = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db()
                .list_conflicts(None, ConflictStatusFilter::Open, None)
        })
        .unwrap();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].base_hash, Some(ContentHash::of(b"initial-v0")));
}

#[test]
fn setattr_path_preserves_other_session_dirty_staged_handle_and_detects_conflict() {
    use epochfs_core::intercept::SetattrSpec;

    struct PidSessionProbe;
    impl AttributionProbe for PidSessionProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            let session = if pid == 101 { "sess-a" } else { "sess-b" };
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:antigravity"),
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
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(40),
        },
        Arc::new(PidSessionProbe),
    )
    .unwrap();

    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let ino = create_and_seal(&mut view, 101, "dirty_scoped.txt", b"initial-v0");
    shared.flush_coalescer().unwrap();

    // Session B opens with O_APPEND and stages a dirty write (not yet sealed).
    let (fh_b, _) = view
        .open_existing(201, 1000, ino, open_flags::O_RDWR | open_flags::O_APPEND)
        .unwrap();
    view.write_handle(201, fh_b, 0, b"-appended-by-b").unwrap();

    // Session A executes path-based truncate(4) on the same ViewSessionCore.
    view.setattr_op(
        101,
        1000,
        ino,
        SetattrSpec {
            size: Some(4),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        fs::read(lower_dir.join("dirty_scoped.txt")).unwrap(),
        b"init"
    );

    // Session B seals its dirty staged handle: its staged payload must NOT have been
    // discarded or pre-sealed under sess-a, and sealing detects WriteWriteConflict
    // preserving sess-a's truncated state as the conflict sidecar.
    view.release_handle(201, 1000, fh_b).unwrap();
    shared.flush_coalescer().unwrap();

    assert_eq!(
        fs::read(lower_dir.join("dirty_scoped.txt")).unwrap(),
        b"initial-v0-appended-by-b"
    );

    let conflicts = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db()
                .list_conflicts(None, ConflictStatusFilter::Open, None)
        })
        .unwrap();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].base_hash, Some(ContentHash::of(b"initial-v0")));
    assert_eq!(conflicts[0].prev_hash, Some(ContentHash::of(b"init")));
    assert_eq!(
        conflicts[0].curr_hash,
        Some(ContentHash::of(b"initial-v0-appended-by-b"))
    );
    assert_eq!(conflicts[0].curr_session, SessionId::new("sess-b"));
    assert_eq!(conflicts[0].prev_session, Some(SessionId::new("sess-a")));
    let sidecar_rel = conflicts[0].sidecar_path.as_ref().unwrap();
    assert_eq!(
        fs::read(lower_dir.join(sidecar_rel.as_str())).unwrap(),
        b"init"
    );
}

#[cfg(unix)]
#[test]
fn resolve_conflict_rejects_symlink_ancestor_and_invalid_targets_with_zero_mutations() {
    use epochfs_core::model::{
        ConflictEventMeta, ConflictStatus as Cs, EpochError, FileKind, FileState, InodeId,
        WorkspaceEvent,
    };
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    let outside_dir = dir.path().join("outside");
    fs::create_dir_all(&work_dir).unwrap();
    fs::create_dir_all(&outside_dir).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let branch = BranchId::new("main");
    let rel = RelPath::new("nested/sub/target.txt").unwrap();
    let sidecar_rel = RelPath::new("nested/sub/target.txt.epochfs-conflict.s1.100").unwrap();

    let prev_bytes = b"prev-content";
    let curr_bytes = b"curr-content";
    let prev_out = cas.put_bytes(prev_bytes).unwrap();
    let curr_out = cas.put_bytes(curr_bytes).unwrap();

    let conflict_ev = WorkspaceEvent {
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
        branch_id: branch.clone(),
        rel_path: rel.clone(),
        dst_path: None,
        inode_id: InodeId(10),
        before_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: prev_out.size,
            mode: 0o644,
            content_hash: Some(prev_out.hash),
        },
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: Cs::WriteWriteConflict {
                base: None,
                prev: Some(prev_out.hash),
                curr: Some(curr_out.hash),
            },
            conflict: Some(ConflictEventMeta {
                conflict_id: None,
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: Some(prev_out.hash),
                curr_hash: Some(curr_out.hash),
                base_mode: None,
                base_size: None,
                prev_mode: Some(0o644),
                prev_size: Some(prev_out.size),
                curr_mode: Some(0o644),
                curr_size: Some(curr_out.size),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("s1")),
                sidecar_path: Some(sidecar_rel.clone()),
            }),
            ..EventMeta::default()
        },
    };
    journal.commit(vec![conflict_ev]).unwrap();

    let events_before = journal
        .db()
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".into()),
            limit: 50,
            ..Default::default()
        })
        .unwrap();
    let tree_before = journal.db().get_tree_entry(&branch, &rel).unwrap().unwrap();
    let open_before = journal
        .db()
        .list_conflicts(Some(&branch), ConflictStatusFilter::Open, None)
        .unwrap();
    assert_eq!(open_before.len(), 1);
    let conflict_id = open_before[0].conflict_id.clone();

    // 1. Symlinked ancestor directory under `work_dir` must be rejected with zero WAL/DB or target mutations.
    fs::create_dir_all(outside_dir.join("sub")).unwrap();
    let outside_target = outside_dir.join("sub/target.txt");
    let outside_sidecar = outside_dir.join("sub/target.txt.epochfs-conflict.s1.100");
    fs::write(&outside_target, b"outside-sentinel").unwrap();
    fs::write(&outside_sidecar, b"outside-sidecar").unwrap();
    symlink(&outside_dir, work_dir.join("nested")).unwrap();

    let err = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        &conflict_id,
        ConflictKeepStrategy::Curr,
        None,
    )
    .unwrap_err();
    assert!(matches!(err, EpochError::Storage(_)), "got {err:?}");
    assert_eq!(fs::read(&outside_target).unwrap(), b"outside-sentinel");
    assert_eq!(fs::read(&outside_sidecar).unwrap(), b"outside-sidecar");
    assert_eq!(
        journal
            .db()
            .query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                limit: 50,
                ..Default::default()
            })
            .unwrap()
            .len(),
        events_before.len()
    );
    assert_eq!(
        journal.db().get_tree_entry(&branch, &rel).unwrap().unwrap(),
        tree_before
    );
    assert_eq!(
        journal
            .db()
            .list_conflicts(Some(&branch), ConflictStatusFilter::Open, None)
            .unwrap()
            .len(),
        1
    );

    // 2. Directory at `target_abs` or `sidecar_abs` must also be rejected with zero DB mutations.
    fs::remove_file(work_dir.join("nested")).unwrap();
    fs::create_dir_all(work_dir.join(rel.as_str())).unwrap();
    let dir_target_err = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        &conflict_id,
        ConflictKeepStrategy::Prev,
        None,
    )
    .unwrap_err();
    assert!(matches!(dir_target_err, EpochError::Storage(_)));
    assert_eq!(
        journal
            .db()
            .list_conflicts(Some(&branch), ConflictStatusFilter::Open, None)
            .unwrap()
            .len(),
        1
    );

    fs::remove_dir_all(work_dir.join(rel.as_str())).unwrap();
    fs::create_dir_all(work_dir.join(sidecar_rel.as_str())).unwrap();
    let dir_sidecar_err = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        &conflict_id,
        ConflictKeepStrategy::Prev,
        None,
    )
    .unwrap_err();
    assert!(matches!(dir_sidecar_err, EpochError::Storage(_)));
    assert_eq!(
        journal
            .db()
            .list_conflicts(Some(&branch), ConflictStatusFilter::Open, None)
            .unwrap()
            .len(),
        1
    );

    // 3. Real `0555` parent directory + missing subdir resolves cleanly and restores `0555` mode.
    fs::remove_dir_all(work_dir.join("nested/sub")).unwrap();
    let nested_dir = work_dir.join("nested");
    fs::set_permissions(&nested_dir, fs::Permissions::from_mode(0o555)).unwrap();

    let report = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        &conflict_id,
        ConflictKeepStrategy::Prev,
        None,
    )
    .unwrap();
    assert_eq!(report.kept_hash, Some(prev_out.hash));
    assert_eq!(fs::read(work_dir.join(rel.as_str())).unwrap(), prev_bytes);
    let restored_mode = fs::symlink_metadata(&nested_dir)
        .unwrap()
        .permissions()
        .mode()
        & 0o7777;
    // Restore writable mode before TempDir cleanup, after asserting 0555 was preserved.
    fs::set_permissions(&nested_dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(restored_mode, 0o555);
}

#[cfg(unix)]
#[test]
fn concurrent_create_mkdir_symlink_with_parent_rename_no_lost_or_phantom_events() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let dir_attr = v1
        .mkdir_op(101, 1000, ROOT_INODE_ID, OsStr::new("dir_a"), 0o755, 0)
        .unwrap();
    let dir_ino = dir_attr.ino;
    shared.flush_coalescer().unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);

    let file_count = 20usize;
    let dir_count = 4usize;
    let sym_count = 4usize;

    let creator = thread::spawn(move || {
        b1.wait();
        for i in 0..file_count {
            let name = format!("f_{i}.txt");
            let (attr, fh, _) = v1
                .create_file(
                    101,
                    1000,
                    dir_ino,
                    OsStr::new(&name),
                    0o644,
                    0,
                    open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
                )
                .unwrap_or_else(|e| panic!("create_file {name} failed: {e}"));
            assert_ne!(attr.ino, 0);
            v1.write_handle(101, fh, 0, format!("payload-{i}").as_bytes())
                .unwrap();
            v1.release_handle(101, 1000, fh).unwrap();
        }
        for i in 0..dir_count {
            let name = format!("sub_{i}");
            v1.mkdir_op(101, 1000, dir_ino, OsStr::new(&name), 0o755, 0)
                .unwrap_or_else(|e| panic!("mkdir_op {name} failed: {e}"));
        }
        for i in 0..sym_count {
            let name = format!("sym_{i}");
            v1.symlink_op(
                101,
                1000,
                dir_ino,
                OsStr::new(&name),
                std::path::Path::new("target.txt"),
            )
            .unwrap_or_else(|e| panic!("symlink_op {name} failed: {e}"));
        }
    });

    let renamer = thread::spawn(move || {
        b2.wait();
        for step in 0..30usize {
            let (src, dst) = if step % 2 == 0 {
                ("dir_a", "dir_b")
            } else {
                ("dir_b", "dir_a")
            };
            v2.rename_op(
                201,
                1000,
                ROOT_INODE_ID,
                OsStr::new(src),
                ROOT_INODE_ID,
                OsStr::new(dst),
                0,
            )
            .unwrap_or_else(|e| panic!("rename {src}->{dst} failed: {e}"));
            thread::sleep(Duration::from_micros(150));
        }
    });

    creator.join().unwrap();
    renamer.join().unwrap();
    shared.flush_coalescer().unwrap();

    let final_dir = if lower_dir.join("dir_a").exists() {
        assert!(!lower_dir.join("dir_b").exists());
        "dir_a"
    } else {
        assert!(lower_dir.join("dir_b").exists());
        "dir_b"
    };

    for i in 0..file_count {
        let p = lower_dir.join(final_dir).join(format!("f_{i}.txt"));
        assert_eq!(fs::read(&p).unwrap(), format!("payload-{i}").as_bytes());
    }
    for i in 0..dir_count {
        assert!(lower_dir.join(final_dir).join(format!("sub_{i}")).is_dir());
    }
    for i in 0..sym_count {
        let meta =
            fs::symlink_metadata(lower_dir.join(final_dir).join(format!("sym_{i}"))).unwrap();
        assert!(meta.file_type().is_symlink());
    }

    // Replay WAL events in seq order: every child Create/Mkdir/Symlink/Write must have a
    // currently-live parent directory at that seq (zero phantom `dir_a/x.txt` events).
    let mut events = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                limit: 500,
                ..Default::default()
            })
        })
        .unwrap();
    events.sort_by_key(|e| e.seq);
    let mut live_dirs = BTreeSet::new();
    for ev in &events {
        let rel_str = ev.rel_path.as_str();
        match ev.op {
            OpKind::Mkdir => {
                if let Some((parent, _)) = rel_str.rsplit_once('/') {
                    assert!(
                        live_dirs.contains(parent),
                        "phantom Mkdir {} at seq {} when live_dirs={live_dirs:?}",
                        rel_str,
                        ev.seq
                    );
                }
                live_dirs.insert(rel_str.to_string());
            }
            OpKind::Rename => {
                let dst = ev.dst_path.as_ref().unwrap().as_str().to_string();
                assert!(
                    live_dirs.remove(rel_str),
                    "rename source {rel_str} missing from live_dirs at seq {}",
                    ev.seq
                );
                live_dirs.insert(dst);
            }
            OpKind::Create | OpKind::Symlink | OpKind::Write => {
                let (parent, _) = rel_str.rsplit_once('/').expect("child path has parent");
                assert!(
                    live_dirs.contains(parent),
                    "phantom {:?} {} at seq {} when live_dirs={live_dirs:?}",
                    ev.op,
                    rel_str,
                    ev.seq
                );
            }
            _ => {}
        }
    }
}

#[cfg(unix)]
#[test]
fn concurrent_rename_and_path_setattr_plus_dirty_handle_no_deadlock() {
    use epochfs_core::intercept::SetattrSpec;
    use std::os::unix::fs::PermissionsExt;

    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let ino = create_and_seal(&mut v1, 101, "r1.txt", b"setattr-target");
    shared.flush_coalescer().unwrap();

    // (a) Concurrent rename_op <-> path-based setattr_op must never fail with ENOENT or deadlock.
    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);

    let renamer = thread::spawn(move || {
        b1.wait();
        for step in 0..30usize {
            let (src, dst) = if step % 2 == 0 {
                ("r1.txt", "r2.txt")
            } else {
                ("r2.txt", "r1.txt")
            };
            v1.rename_op(
                101,
                1000,
                ROOT_INODE_ID,
                OsStr::new(src),
                ROOT_INODE_ID,
                OsStr::new(dst),
                0,
            )
            .unwrap();
            thread::sleep(Duration::from_micros(150));
        }
    });

    let chmoder = thread::spawn(move || {
        b2.wait();
        for step in 0..30usize {
            let mode = if step % 2 == 0 { 0o640 } else { 0o644 };
            v2.setattr_op(
                201,
                1000,
                ino,
                SetattrSpec {
                    mode: Some(mode),
                    ..Default::default()
                },
            )
            .unwrap_or_else(|e| panic!("path setattr failed at step {step}: {e}"));
        }
    });

    renamer.join().unwrap();
    chmoder.join().unwrap();
    shared.flush_coalescer().unwrap();
    assert_eq!(
        fs::read(lower_dir.join("r1.txt")).unwrap(),
        b"setattr-target"
    );

    // (b) Path-based setattr_op with a dirty same-session handle must seal without recursive LockKey deadlock.
    let mut v3 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let dirty_ino = create_and_seal(&mut v3, 101, "dirty_setattr.txt", b"init");
    let (dirty_fh, _) = v3
        .open_existing(101, 1000, dirty_ino, open_flags::O_RDWR)
        .unwrap();
    v3.write_handle(101, dirty_fh, 0, b"dirty-staged-payload")
        .unwrap();

    let attr = v3
        .setattr_op(
            101,
            1000,
            dirty_ino,
            SetattrSpec {
                mode: Some(0o600),
                size: Some(5),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(attr.size, 5);
    assert_eq!(attr.perm & 0o7777, 0o600);
    v3.release_handle(101, 1000, dirty_fh).unwrap();
    shared.flush_coalescer().unwrap();

    let abs = lower_dir.join("dirty_setattr.txt");
    assert_eq!(fs::read(&abs).unwrap(), b"dirty");
    let disk_mode = fs::symlink_metadata(&abs).unwrap().permissions().mode() & 0o7777;
    assert_eq!(disk_mode, 0o600);
}

#[test]
fn concurrent_parent_rename_with_child_remove_and_rename_no_lost_or_phantom_events() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let dir_attr = v1
        .mkdir_op(101, 1000, ROOT_INODE_ID, OsStr::new("dir_a"), 0o755, 0)
        .unwrap();
    let dir_ino = dir_attr.ino;

    let item_count = 16usize;
    for i in 0..item_count {
        let del_name = format!("del_{i}.txt");
        let (attr, fh, _) = v1
            .create_file(
                101,
                1000,
                dir_ino,
                OsStr::new(&del_name),
                0o644,
                0,
                open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
            )
            .unwrap();
        assert_ne!(attr.ino, 0);
        v1.write_handle(101, fh, 0, format!("del-{i}").as_bytes())
            .unwrap();
        v1.release_handle(101, 1000, fh).unwrap();

        let mv_name = format!("mv_{i}_a.txt");
        let (_attr, mv_fh, _) = v1
            .create_file(
                101,
                1000,
                dir_ino,
                OsStr::new(&mv_name),
                0o644,
                0,
                open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
            )
            .unwrap();
        v1.write_handle(101, mv_fh, 0, format!("mv-{i}").as_bytes())
            .unwrap();
        v1.release_handle(101, 1000, mv_fh).unwrap();
    }
    v1.mkdir_op(101, 1000, dir_ino, OsStr::new("sub_0"), 0o755, 0)
        .unwrap();
    shared.flush_coalescer().unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);

    let child_worker = thread::spawn(move || {
        b1.wait();
        for i in 0..item_count {
            let src_name = format!("mv_{i}_a.txt");
            let dst_name = format!("mv_{i}_b.txt");
            v1.rename_op(
                101,
                1000,
                dir_ino,
                OsStr::new(&src_name),
                dir_ino,
                OsStr::new(&dst_name),
                0,
            )
            .unwrap_or_else(|e| panic!("child rename {src_name}->{dst_name} failed: {e}"));

            let del_name = format!("del_{i}.txt");
            v1.remove_entry_op(101, 1000, dir_ino, OsStr::new(&del_name), false)
                .unwrap_or_else(|e| panic!("child unlink {del_name} failed: {e}"));
        }
        v1.remove_entry_op(101, 1000, dir_ino, OsStr::new("sub_0"), true)
            .unwrap_or_else(|e| panic!("child rmdir sub_0 failed: {e}"));
    });

    let renamer = thread::spawn(move || {
        b2.wait();
        for step in 0..30usize {
            let (src, dst) = if step % 2 == 0 {
                ("dir_a", "dir_b")
            } else {
                ("dir_b", "dir_a")
            };
            v2.rename_op(
                201,
                1000,
                ROOT_INODE_ID,
                OsStr::new(src),
                ROOT_INODE_ID,
                OsStr::new(dst),
                0,
            )
            .unwrap_or_else(|e| panic!("parent rename {src}->{dst} failed: {e}"));
            thread::sleep(Duration::from_micros(150));
        }
    });

    child_worker.join().unwrap();
    renamer.join().unwrap();
    shared.flush_coalescer().unwrap();

    let final_dir = if lower_dir.join("dir_a").exists() {
        assert!(!lower_dir.join("dir_b").exists());
        "dir_a"
    } else {
        assert!(lower_dir.join("dir_b").exists());
        "dir_b"
    };

    assert!(!lower_dir.join(final_dir).join("sub_0").exists());
    for i in 0..item_count {
        assert!(
            !lower_dir
                .join(final_dir)
                .join(format!("del_{i}.txt"))
                .exists()
        );
        assert!(
            !lower_dir
                .join(final_dir)
                .join(format!("mv_{i}_a.txt"))
                .exists()
        );
        assert_eq!(
            fs::read(lower_dir.join(final_dir).join(format!("mv_{i}_b.txt"))).unwrap(),
            format!("mv-{i}").as_bytes()
        );
    }

    let mut events = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                limit: 1000,
                ..Default::default()
            })
        })
        .unwrap();
    events.sort_by_key(|e| e.seq);

    let mut live_dirs = BTreeSet::new();
    let mut live_files = BTreeSet::new();
    for ev in &events {
        let rel_str = ev.rel_path.as_str();
        match ev.op {
            OpKind::Mkdir => {
                if let Some((parent, _)) = rel_str.rsplit_once('/') {
                    assert!(
                        live_dirs.contains(parent),
                        "phantom Mkdir {rel_str} at seq {} with live_dirs={live_dirs:?}",
                        ev.seq
                    );
                }
                live_dirs.insert(rel_str.to_string());
            }
            OpKind::Create | OpKind::Write => {
                if let Some((parent, _)) = rel_str.rsplit_once('/') {
                    assert!(
                        live_dirs.contains(parent),
                        "phantom {:?} {rel_str} at seq {} with live_dirs={live_dirs:?}",
                        ev.op,
                        ev.seq
                    );
                }
                live_files.insert(rel_str.to_string());
            }
            OpKind::Unlink => {
                if let Some((parent, _)) = rel_str.rsplit_once('/') {
                    assert!(
                        live_dirs.contains(parent),
                        "phantom Unlink {rel_str} at seq {} with live_dirs={live_dirs:?}",
                        ev.seq
                    );
                }
                assert!(
                    live_files.remove(rel_str),
                    "Unlink target {rel_str} missing from live_files at seq {}",
                    ev.seq
                );
            }
            OpKind::Rmdir => {
                if let Some((parent, _)) = rel_str.rsplit_once('/') {
                    assert!(
                        live_dirs.contains(parent),
                        "phantom Rmdir {rel_str} at seq {} with live_dirs={live_dirs:?}",
                        ev.seq
                    );
                }
                assert!(
                    live_dirs.remove(rel_str),
                    "Rmdir target {rel_str} missing from live_dirs at seq {}",
                    ev.seq
                );
            }
            OpKind::Rename => {
                let dst = ev.dst_path.as_ref().unwrap().as_str().to_string();
                if live_dirs.remove(rel_str) {
                    let prefix = format!("{rel_str}/");
                    let moved_dirs: Vec<String> = live_dirs
                        .iter()
                        .filter(|p| p.starts_with(&prefix))
                        .cloned()
                        .collect();
                    for p in moved_dirs {
                        live_dirs.remove(&p);
                        live_dirs.insert(format!("{dst}/{}", &p[prefix.len()..]));
                    }
                    let moved_files: Vec<String> = live_files
                        .iter()
                        .filter(|p| p.starts_with(&prefix))
                        .cloned()
                        .collect();
                    for p in moved_files {
                        live_files.remove(&p);
                        live_files.insert(format!("{dst}/{}", &p[prefix.len()..]));
                    }
                    live_dirs.insert(dst);
                } else {
                    if let Some((parent, _)) = rel_str.rsplit_once('/') {
                        assert!(
                            live_dirs.contains(parent),
                            "phantom Rename src {rel_str} at seq {} with live_dirs={live_dirs:?}",
                            ev.seq
                        );
                    }
                    if let Some((dst_parent, _)) = dst.rsplit_once('/') {
                        assert!(
                            live_dirs.contains(dst_parent),
                            "phantom Rename dst {dst} at seq {} with live_dirs={live_dirs:?}",
                            ev.seq
                        );
                    }
                    assert!(
                        live_files.remove(rel_str),
                        "Rename source {rel_str} missing from live_files at seq {}",
                        ev.seq
                    );
                    live_files.insert(dst);
                }
            }
            _ => {}
        }
    }
}

#[cfg(unix)]
#[test]
fn concurrent_unlink_setattr_open_handle_fallback_and_same_session_read_dedup() {
    use epochfs_core::intercept::SetattrSpec;

    let (_dir, _state_dir, _lower_dir, shared) = setup_runtime();

    // 1. Concurrent `unlink` vs `setattr_op` with an open handle must fall back cleanly instead of ENOENT.
    for i in 0..24usize {
        let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
        let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
        let name = format!("unlink_setattr_{i}.txt");
        let ino = create_and_seal(&mut v1, 101, &name, b"payload");
        let (ro_fh, _) = v1
            .open_existing(101, 1000, ino, open_flags::O_RDONLY)
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let name_for_unlink = name.clone();

        let setter = thread::spawn(move || {
            b1.wait();
            let attr = v1
                .setattr_op(
                    101,
                    1000,
                    ino,
                    SetattrSpec {
                        mode: Some(0o600),
                        ..Default::default()
                    },
                )
                .unwrap_or_else(|e| panic!("setattr fallback failed on {name}: {e}"));
            assert_eq!(attr.perm & 0o7777, 0o600);
            v1.release_handle(101, 1000, ro_fh).unwrap();
        });

        let unlinker = thread::spawn(move || {
            b2.wait();
            v2.remove_entry_op(
                201,
                1000,
                ROOT_INODE_ID,
                OsStr::new(&name_for_unlink),
                false,
            )
            .unwrap();
        });

        setter.join().unwrap();
        unlinker.join().unwrap();

        // After the last open handle closes, `setattr_op` on unlinked `ino` returns ENOENT.
        let v_check = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
        assert_eq!(
            v_check.setattr_op(
                101,
                1000,
                ino,
                SetattrSpec {
                    mode: Some(0o644),
                    ..Default::default()
                },
            ),
            Err(errno::ENOENT)
        );
    }

    // 2. Two concurrent views sharing `session_id` reading the same file emit at most one `OpKind::Read`.
    let mut writer_view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    for i in 0..8usize {
        let fname = format!("same_sess_read_{i}.txt");
        let ino = create_and_seal(&mut writer_view, 101, &fname, b"committed-v1");
        shared.flush_coalescer().unwrap();
        let (wr_fh, _) = writer_view
            .open_existing(101, 1000, ino, open_flags::O_RDWR)
            .unwrap();
        writer_view
            .write_handle(101, wr_fh, 0, b"dirty-draft")
            .unwrap();

        let r_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
        let r_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
        let (fh_a, _) = r_a
            .open_existing(201, 1000, ino, open_flags::O_RDONLY)
            .unwrap();
        let (fh_b, _) = r_b
            .open_existing(202, 1000, ino, open_flags::O_RDONLY)
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let ba = Arc::clone(&barrier);
        let bb = Arc::clone(&barrier);

        let ta = thread::spawn(move || {
            ba.wait();
            assert_eq!(r_a.read_handle(fh_a, 0, 32).unwrap(), b"committed-v1");
            r_a.release_handle(201, 1000, fh_a).unwrap();
        });
        let tb = thread::spawn(move || {
            bb.wait();
            assert_eq!(r_b.read_handle(fh_b, 0, 32).unwrap(), b"committed-v1");
            r_b.release_handle(202, 1000, fh_b).unwrap();
        });
        ta.join().unwrap();
        tb.join().unwrap();
        writer_view.release_handle(101, 1000, wr_fh).unwrap();

        let read_evs = shared
            .engine()
            .with_journal_mut(false, |j| {
                j.db().query_history_ext(&HistoryFilterExt {
                    op: Some(OpKind::Read),
                    path: Some(RelPath::new(&fname).unwrap()),
                    ..Default::default()
                })
            })
            .unwrap();
        assert_eq!(
            read_evs.len(),
            1,
            "expected exactly 1 OpKind::Read for {fname}, got {}",
            read_evs.len()
        );
    }
}

#[cfg(unix)]
#[test]
fn concurrent_unlink_setattr_tracked_writable_and_readonly_fallback() {
    use epochfs_core::intercept::SetattrSpec;

    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();

    // 1. Race path-based `setattr_op` (`size` + `mode`) against `unlink` while a `TrackedWritable`
    // handle is open (covering both unstaged and already-staged handles).
    for i in 0..24usize {
        let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
        let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
        let name = format!("unlink_wr_setattr_{i}.txt");
        let ino = create_and_seal(&mut v1, 101, &name, b"0123456789abcdef");
        let (wr_fh, _) = v1
            .open_existing(101, 1000, ino, open_flags::O_RDWR)
            .unwrap();
        if i % 2 == 1 {
            // Pre-stage on odd iterations so both `staged: None` and `staged: Some(_)` paths run.
            v1.write_handle(101, wr_fh, 0, b"ABCDEFGHIJKLMNOP").unwrap();
        }

        let barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let name_for_unlink = name.clone();

        let setter = thread::spawn(move || {
            b1.wait();
            let attr = v1
                .setattr_op(
                    101,
                    1000,
                    ino,
                    SetattrSpec {
                        mode: Some(0o600),
                        size: Some(4),
                        ..Default::default()
                    },
                )
                .unwrap_or_else(|e| panic!("writable setattr fallback failed on {name}: {e}"));
            assert_eq!(attr.size, 4);
            assert_eq!(attr.perm & 0o7777, 0o600);
            let handle_attr = v1.stat_ino_or_fh(ino, Some(wr_fh)).unwrap();
            assert_eq!(handle_attr.size, 4);
            assert_eq!(handle_attr.perm & 0o7777, 0o600);
            let bytes = v1.read_handle(wr_fh, 0, 16).unwrap();
            assert_eq!(bytes.len(), 4);
            v1.release_handle(101, 1000, wr_fh).unwrap();
        });

        let unlinker = thread::spawn(move || {
            b2.wait();
            v2.remove_entry_op(
                201,
                1000,
                ROOT_INODE_ID,
                OsStr::new(&name_for_unlink),
                false,
            )
            .unwrap();
        });

        setter.join().unwrap();
        unlinker.join().unwrap();
    }

    // 2. Deterministic and racing post-unlink `setattr_op` (`size: Some(...)`) on `TrackedReadOnly`
    // must return `EBADF` (never misrouting to `raw_lower_file()`/`EINVAL`), while `mode` succeeds.
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
    let ro_ino = create_and_seal(&mut v1, 101, "unlink_ro_det.txt", b"readonly-data");
    let (ro_fh, _) = v1
        .open_existing(101, 1000, ro_ino, open_flags::O_RDONLY)
        .unwrap();
    v2.remove_entry_op(
        201,
        1000,
        ROOT_INODE_ID,
        OsStr::new("unlink_ro_det.txt"),
        false,
    )
    .unwrap();
    assert_eq!(
        v1.setattr_op(
            101,
            1000,
            ro_ino,
            SetattrSpec {
                size: Some(2),
                ..Default::default()
            },
        ),
        Err(errno::EBADF)
    );
    let ro_chmod = v1
        .setattr_op(
            101,
            1000,
            ro_ino,
            SetattrSpec {
                mode: Some(0o600),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(ro_chmod.perm & 0o7777, 0o600);
    v1.release_handle(101, 1000, ro_fh).unwrap();

    for i in 0..16usize {
        let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
        let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
        let name = format!("unlink_ro_race_{i}.txt");
        let ino = create_and_seal(&mut v1, 101, &name, b"ro-race-bytes");
        let (ro_fh, _) = v1
            .open_existing(101, 1000, ino, open_flags::O_RDONLY)
            .unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let name_unlink = name.clone();

        let setter = thread::spawn(move || {
            b1.wait();
            let res = v1.setattr_op(
                101,
                1000,
                ino,
                SetattrSpec {
                    size: Some(3),
                    ..Default::default()
                },
            );
            match res {
                Ok(attr) => assert_eq!(attr.size, 3),
                Err(e) => assert_eq!(e, errno::EBADF, "unexpected errno {e} on {name}"),
            }
            v1.release_handle(101, 1000, ro_fh).unwrap();
        });
        let unlinker = thread::spawn(move || {
            b2.wait();
            v2.remove_entry_op(201, 1000, ROOT_INODE_ID, OsStr::new(&name_unlink), false)
                .unwrap();
        });
        setter.join().unwrap();
        unlinker.join().unwrap();
    }

    // 3. Passthrough (`intercept.is_none()`) `resolve_setattr_target` fallback remains safe.
    let pt_path = lower_dir.join("pt_unlinked.txt");
    fs::write(&pt_path, b"passthrough").unwrap();
    let pt = ViewSessionCore::new(lower_dir.clone());
    let pt_attr = pt
        .lookup_op(ROOT_INODE_ID, OsStr::new("pt_unlinked.txt"))
        .unwrap();
    let (pt_fh, _) = pt
        .open_existing(101, 1000, pt_attr.ino, open_flags::O_RDWR)
        .unwrap();
    pt.remove_entry_op(
        101,
        1000,
        ROOT_INODE_ID,
        OsStr::new("pt_unlinked.txt"),
        false,
    )
    .unwrap();
    let pt_res = pt
        .setattr_op(
            101,
            1000,
            pt_attr.ino,
            SetattrSpec {
                size: Some(4),
                mode: Some(0o600),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(pt_res.size, 4);
    assert_eq!(pt_res.perm & 0o7777, 0o600);
    pt.release_handle(101, 1000, pt_fh).unwrap();
    pt.forget_op(pt_attr.ino, 1);
}

#[test]
fn concurrent_lookup_rename_remove_no_phantom_pinned_inodes() {
    use std::collections::HashMap;

    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let v_setup = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let dir_attr = v_setup
        .mkdir_op(101, 1000, ROOT_INODE_ID, OsStr::new("dir_a"), 0o755, 0)
        .unwrap();
    let dir_ino = dir_attr.ino;

    let count = 20usize;
    for i in 0..count {
        let (_a, fh_del, _) = v_setup
            .create_file(
                101,
                1000,
                dir_ino,
                OsStr::new(&format!("del_{i}.txt")),
                0o644,
                0,
                open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
            )
            .unwrap();
        v_setup.release_handle(101, 1000, fh_del).unwrap();

        let (_b, fh_mv, _) = v_setup
            .create_file(
                101,
                1000,
                dir_ino,
                OsStr::new(&format!("mv_{i}.txt")),
                0o644,
                0,
                open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
            )
            .unwrap();
        v_setup.release_handle(101, 1000, fh_mv).unwrap();
    }
    shared.flush_coalescer().unwrap();
    drop(v_setup);

    let v_lookup = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v_mut = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
    let v_dir = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let barrier = Arc::new(Barrier::new(3));
    let b_lookup = Arc::clone(&barrier);
    let b_mut = Arc::clone(&barrier);
    let b_dir = Arc::clone(&barrier);

    let looker = thread::spawn(move || {
        b_lookup.wait();
        let mut counts: HashMap<u64, u64> = HashMap::new();
        for round in 0..10usize {
            for i in 0..count {
                for name in [
                    format!("del_{i}.txt"),
                    format!("mv_{i}.txt"),
                    format!("mv_{i}_done.txt"),
                ] {
                    if let Ok(attr) = v_lookup.lookup_op(dir_ino, OsStr::new(&name)) {
                        *counts.entry(attr.ino).or_insert(0) += 1;
                    }
                }
            }
            if round % 3 == 0 {
                thread::yield_now();
            }
        }
        (v_lookup, counts)
    });

    let mutator = thread::spawn(move || {
        b_mut.wait();
        for i in 0..count {
            v_mut
                .remove_entry_op(
                    201,
                    1000,
                    dir_ino,
                    OsStr::new(&format!("del_{i}.txt")),
                    false,
                )
                .unwrap();
            v_mut
                .rename_op(
                    201,
                    1000,
                    dir_ino,
                    OsStr::new(&format!("mv_{i}.txt")),
                    dir_ino,
                    OsStr::new(&format!("mv_{i}_done.txt")),
                    0,
                )
                .unwrap();
        }
    });

    let dir_renamer = thread::spawn(move || {
        b_dir.wait();
        for step in 0..24usize {
            let (src, dst) = if step % 2 == 0 {
                ("dir_a", "dir_b")
            } else {
                ("dir_b", "dir_a")
            };
            v_dir
                .rename_op(
                    202,
                    1000,
                    ROOT_INODE_ID,
                    OsStr::new(src),
                    ROOT_INODE_ID,
                    OsStr::new(dst),
                    0,
                )
                .unwrap();
            thread::sleep(Duration::from_micros(100));
        }
    });

    let (v_lookup, looked_up_counts) = looker.join().unwrap();
    mutator.join().unwrap();
    dir_renamer.join().unwrap();

    let final_dir = if lower_dir.join("dir_a").exists() {
        "dir_a"
    } else {
        "dir_b"
    };

    // Even BEFORE `forget_op`, no deleted or renamed-away path may appear as a live entry in `SharedInodeTable`.
    for i in 0..count {
        for dir_name in ["dir_a", "dir_b"] {
            assert_eq!(
                shared
                    .inodes
                    .get_ino(&PathBuf::from(dir_name).join(format!("del_{i}.txt"))),
                None,
                "phantom live inode for deleted {dir_name}/del_{i}.txt"
            );
            assert_eq!(
                shared
                    .inodes
                    .get_ino(&PathBuf::from(dir_name).join(format!("mv_{i}.txt"))),
                None,
                "phantom live inode for renamed {dir_name}/mv_{i}.txt"
            );
        }
        assert!(
            lower_dir
                .join(final_dir)
                .join(format!("mv_{i}_done.txt"))
                .exists()
        );
    }

    // Release all `nlookup` pins accumulated by `lookup_op` and confirm zero orphan pins remain.
    for (&ino, &n) in &looked_up_counts {
        v_lookup.forget_op(ino, n);
        assert_eq!(
            shared.inodes.pin_count(ino),
            0,
            "dangling pin_count on inode {ino}"
        );
        if !shared.inodes.is_live(ino) {
            assert_eq!(
                shared.inodes.get_rel(ino),
                None,
                "unreclaimed orphaned inode {ino}"
            );
        }
    }
}

#[test]
fn resolve_conflict_rejects_missing_cas_hash_when_version_existed_and_materializes_prev_sidecar() {
    use epochfs_core::model::{
        ConflictEventMeta, ConflictStatus as Cs, EpochError, FileKind, FileState, InodeId,
        WorkspaceEvent,
    };

    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let branch = BranchId::new("main");
    let rel = RelPath::new("target.txt").unwrap();
    let sidecar_rel = RelPath::new("target.txt.epochfs-conflict.s1.100").unwrap();

    let curr_bytes = b"live-target-bytes";
    let curr_out = cas.put_bytes(curr_bytes).unwrap();
    fs::write(work_dir.join(rel.as_str()), curr_bytes).unwrap();

    // 1. Base version existed (`base_mode` / `base_size` set) without `base_hash`:
    // `resolve_conflict_with_journal(..., Base)` must reject without deleting `target.txt`.
    let cfl_base_missing = WorkspaceEvent {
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
        branch_id: branch.clone(),
        rel_path: rel.clone(),
        dst_path: None,
        inode_id: InodeId(10),
        before_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: Cs::WriteWriteConflict {
                base: None,
                prev: Some(curr_out.hash),
                curr: Some(curr_out.hash),
            },
            conflict: Some(ConflictEventMeta {
                conflict_id: Some("cfl-base-nohash".into()),
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: Some(curr_out.hash),
                curr_hash: Some(curr_out.hash),
                base_mode: Some(0o644),
                base_size: Some(12),
                prev_mode: Some(0o644),
                prev_size: Some(curr_out.size),
                curr_mode: Some(0o644),
                curr_size: Some(curr_out.size),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("s1")),
                sidecar_path: None,
            }),
            ..EventMeta::default()
        },
    };
    journal.commit(vec![cfl_base_missing]).unwrap();

    let err = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        "cfl-base-nohash",
        ConflictKeepStrategy::Base,
        None,
    )
    .unwrap_err();
    match err {
        EpochError::Storage(msg) => {
            assert!(msg.contains("CAS payload unavailable"), "unexpected: {msg}");
        }
        other => panic!("expected Storage error, got {other:?}"),
    }
    assert_eq!(fs::read(work_dir.join(rel.as_str())).unwrap(), curr_bytes);
    assert_eq!(
        journal
            .db()
            .get_conflict_by_id_or_seq(&branch, "cfl-base-nohash")
            .unwrap()
            .unwrap()
            .status,
        "Open"
    );

    // 2. Prev version existed (`prev_mode` / `prev_size` set) without `prev_hash`:
    // - Rejected when sidecar is missing on disk (without deleting `target.txt`).
    // - Materialized from sidecar into CAS + target when regular non-symlink sidecar exists.
    let cfl_prev_sidecar = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_001,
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
        branch_id: branch.clone(),
        rel_path: rel.clone(),
        dst_path: None,
        inode_id: InodeId(10),
        before_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: Cs::WriteWriteConflict {
                base: None,
                prev: None,
                curr: Some(curr_out.hash),
            },
            conflict: Some(ConflictEventMeta {
                conflict_id: Some("cfl-prev-nohash".into()),
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: None,
                curr_hash: Some(curr_out.hash),
                base_mode: None,
                base_size: None,
                prev_mode: Some(0o644),
                prev_size: Some(12),
                curr_mode: Some(0o644),
                curr_size: Some(curr_out.size),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("s1")),
                sidecar_path: Some(sidecar_rel.clone()),
            }),
            ..EventMeta::default()
        },
    };
    journal.commit(vec![cfl_prev_sidecar]).unwrap();

    let missing_sc_err = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        "cfl-prev-nohash",
        ConflictKeepStrategy::Prev,
        None,
    )
    .unwrap_err();
    assert!(matches!(missing_sc_err, EpochError::Storage(_)));
    assert_eq!(fs::read(work_dir.join(rel.as_str())).unwrap(), curr_bytes);

    let sidecar_bytes = b"from-sidecar";
    fs::write(work_dir.join(sidecar_rel.as_str()), sidecar_bytes).unwrap();
    let prev_report = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        "cfl-prev-nohash",
        ConflictKeepStrategy::Prev,
        None,
    )
    .unwrap();
    let expected_sc_hash = ContentHash::of(sidecar_bytes);
    assert_eq!(prev_report.kept_hash, Some(expected_sc_hash));
    assert!(!prev_report.deleted_target);
    assert!(cas.contains(&expected_sc_hash));
    assert_eq!(
        fs::read(work_dir.join(rel.as_str())).unwrap(),
        sidecar_bytes
    );
    assert!(!work_dir.join(sidecar_rel.as_str()).exists());

    // 3. Genuinely non-existent base (`base_hash == None`, `base_mode == None`, `base_size == None`)
    // still deletes the target when keeping `Base`.
    let cfl_base_absent = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_002,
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
        branch_id: branch.clone(),
        rel_path: rel.clone(),
        dst_path: None,
        inode_id: InodeId(10),
        before_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: sidecar_bytes.len() as u64,
            mode: 0o644,
            content_hash: Some(expected_sc_hash),
        },
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: Cs::WriteWriteConflict {
                base: None,
                prev: Some(expected_sc_hash),
                curr: Some(curr_out.hash),
            },
            conflict: Some(ConflictEventMeta {
                conflict_id: Some("cfl-base-absent".into()),
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: Some(expected_sc_hash),
                curr_hash: Some(curr_out.hash),
                base_mode: None,
                base_size: None,
                prev_mode: Some(0o644),
                prev_size: Some(sidecar_bytes.len() as u64),
                curr_mode: Some(0o644),
                curr_size: Some(curr_out.size),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("s1")),
                sidecar_path: None,
            }),
            ..EventMeta::default()
        },
    };
    journal.commit(vec![cfl_base_absent]).unwrap();

    let absent_report = resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        "cfl-base-absent",
        ConflictKeepStrategy::Base,
        None,
    )
    .unwrap();
    assert!(absent_report.deleted_target);
    assert_eq!(absent_report.kept_hash, None);
    assert!(!work_dir.join(rel.as_str()).exists());
}

#[test]
fn resolve_conflict_live_preflight_failure_does_not_poison_engine() {
    use epochfs_core::model::{
        ConflictEventMeta, ConflictStatus as Cs, EpochError, FileKind, FileState, InodeId,
        WorkspaceEvent,
    };

    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let branch = BranchId::new("main");

    // 1. Conflict with missing CAS object (`prev_hash` not stored in CAS).
    let missing_hash = ContentHash::of(b"never-stored-in-cas");
    let curr_out = shared.cas().put_bytes(b"curr-live").unwrap();
    let rel_missing_cas = RelPath::new("missing_cas.txt").unwrap();
    fs::write(lower_dir.join(rel_missing_cas.as_str()), b"curr-live").unwrap();

    let ev_missing_cas = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_010,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-s2"),
        tool: ToolContext {
            tool_name: "test".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "test".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Write,
        branch_id: branch.clone(),
        rel_path: rel_missing_cas.clone(),
        dst_path: None,
        inode_id: InodeId(100),
        before_state: FileState::default(),
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: Cs::WriteWriteConflict {
                base: None,
                prev: Some(missing_hash),
                curr: Some(curr_out.hash),
            },
            conflict: Some(ConflictEventMeta {
                conflict_id: Some("cfl-missing-cas-live".into()),
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: Some(missing_hash),
                curr_hash: Some(curr_out.hash),
                base_mode: None,
                base_size: None,
                prev_mode: Some(0o644),
                prev_size: Some(19),
                curr_mode: Some(0o644),
                curr_size: Some(curr_out.size),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("agy-s1")),
                sidecar_path: None,
            }),
            ..EventMeta::default()
        },
    };
    shared.engine().commit_events(vec![ev_missing_cas]).unwrap();

    let err_cas = shared
        .resolve_conflict_live(
            "cfl-missing-cas-live",
            ConflictKeepStrategy::Prev,
            false,
            None,
        )
        .unwrap_err();
    assert!(
        matches!(err_cas, EpochError::NotFound(_)),
        "got {err_cas:?}"
    );
    assert!(!shared.engine().has_error());
    assert_eq!(shared.engine().last_error(), None);

    // 2. Conflict with missing sidecar when `prev_hash` is absent.
    let rel_missing_sc = RelPath::new("missing_sc.txt").unwrap();
    fs::write(lower_dir.join(rel_missing_sc.as_str()), b"curr-live").unwrap();
    let ev_missing_sc = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_011,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-s2"),
        tool: ToolContext {
            tool_name: "test".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "test".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Write,
        branch_id: branch.clone(),
        rel_path: rel_missing_sc,
        dst_path: None,
        inode_id: InodeId(101),
        before_state: FileState::default(),
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: curr_out.size,
            mode: 0o644,
            content_hash: Some(curr_out.hash),
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: Cs::WriteWriteConflict {
                base: None,
                prev: None,
                curr: Some(curr_out.hash),
            },
            conflict: Some(ConflictEventMeta {
                conflict_id: Some("cfl-missing-sc-live".into()),
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: None,
                curr_hash: Some(curr_out.hash),
                base_mode: None,
                base_size: None,
                prev_mode: Some(0o644),
                prev_size: Some(12),
                curr_mode: Some(0o644),
                curr_size: Some(curr_out.size),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("agy-s1")),
                sidecar_path: Some(
                    RelPath::new("missing_sc.txt.epochfs-conflict.agy-s1.1").unwrap(),
                ),
            }),
            ..EventMeta::default()
        },
    };
    shared.engine().commit_events(vec![ev_missing_sc]).unwrap();

    let err_sc = shared
        .resolve_conflict_live(
            "cfl-missing-sc-live",
            ConflictKeepStrategy::Prev,
            false,
            None,
        )
        .unwrap_err();
    assert!(matches!(err_sc, EpochError::Storage(_)), "got {err_sc:?}");
    assert!(!shared.engine().has_error());
    assert_eq!(shared.engine().last_error(), None);

    // 3. Conflict whose workspace path traverses an unsafe symlinked ancestor directory.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let outside = tempfile::TempDir::new().unwrap();
        fs::create_dir_all(outside.path().join("inner")).unwrap();
        symlink(outside.path(), lower_dir.join("sym_anc")).unwrap();

        let rel_sym = RelPath::new("sym_anc/inner/file.txt").unwrap();
        let ev_sym = WorkspaceEvent {
            seq: 0,
            tx_id: 0,
            timestamp_ns: 1_700_000_000_000_000_012,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s2"),
            tool: ToolContext {
                tool_name: "test".into(),
                pid: 1,
                ppid: 1,
                exe_basename: "test".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Write,
            branch_id: branch.clone(),
            rel_path: rel_sym,
            dst_path: None,
            inode_id: InodeId(102),
            before_state: FileState::default(),
            after_state: FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: curr_out.size,
                mode: 0o644,
                content_hash: Some(curr_out.hash),
            },
            meta: EventMeta {
                coalesced_count: 1,
                conflict_status: Cs::WriteWriteConflict {
                    base: None,
                    prev: Some(curr_out.hash),
                    curr: Some(curr_out.hash),
                },
                conflict: Some(ConflictEventMeta {
                    conflict_id: Some("cfl-sym-anc-live".into()),
                    mode: ConflictMode::Sidecar,
                    base_hash: None,
                    prev_hash: Some(curr_out.hash),
                    curr_hash: Some(curr_out.hash),
                    base_mode: None,
                    base_size: None,
                    prev_mode: Some(0o644),
                    prev_size: Some(curr_out.size),
                    curr_mode: Some(0o644),
                    curr_size: Some(curr_out.size),
                    prev_actor: Some(ActorId::new("agent:antigravity")),
                    prev_session: Some(SessionId::new("agy-s1")),
                    sidecar_path: None,
                }),
                ..EventMeta::default()
            },
        };
        shared.engine().commit_events(vec![ev_sym]).unwrap();

        let err_sym = shared
            .resolve_conflict_live("cfl-sym-anc-live", ConflictKeepStrategy::Curr, false, None)
            .unwrap_err();
        assert!(matches!(err_sym, EpochError::Storage(_)), "got {err_sym:?}");
        assert!(!shared.engine().has_error());
        assert_eq!(shared.engine().last_error(), None);
    }

    // 4. Subsequent tracked VFS writes succeed normally and persist to disk and meta.db.
    create_and_seal(&mut v1, 101, "healthy_after_err.txt", b"still-healthy");
    shared.flush_coalescer().unwrap();
    assert_eq!(
        fs::read(lower_dir.join("healthy_after_err.txt")).unwrap(),
        b"still-healthy"
    );
    let tree_entry = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db()
                .get_tree_entry(&branch, &RelPath::new("healthy_after_err.txt").unwrap())
        })
        .unwrap()
        .expect("tree entry persisted after preflight failure");
    assert_eq!(
        tree_entry.content_hash,
        Some(ContentHash::of(b"still-healthy"))
    );

    // 5. Minor #3: resolving a conflict that changes entry kind invalidates cached path inode.
    let kind_rel = RelPath::new("kind_change.txt").unwrap();
    let kind_ino = shared.inodes.get_or_alloc(PathBuf::from(kind_rel.as_str()));
    assert_eq!(
        shared
            .inodes
            .get_ino(std::path::Path::new(kind_rel.as_str())),
        Some(kind_ino)
    );
    let ev_kind = WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1_700_000_000_000_000_013,
        actor_id: ActorId::new("agent:antigravity"),
        session_id: SessionId::new("agy-s2"),
        tool: ToolContext {
            tool_name: "test".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "test".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Symlink,
        branch_id: branch.clone(),
        rel_path: kind_rel.clone(),
        dst_path: None,
        inode_id: InodeId(kind_ino),
        before_state: FileState::default(),
        after_state: FileState {
            exists: true,
            kind: Some(FileKind::Symlink),
            size: 6,
            mode: 0o777,
            content_hash: None,
        },
        meta: EventMeta {
            coalesced_count: 1,
            conflict_status: Cs::WriteWriteConflict {
                base: None,
                prev: Some(curr_out.hash),
                curr: Some(curr_out.hash),
            },
            conflict: Some(ConflictEventMeta {
                conflict_id: Some("cfl-kind-change-live".into()),
                mode: ConflictMode::Sidecar,
                base_hash: None,
                prev_hash: Some(curr_out.hash),
                curr_hash: Some(curr_out.hash),
                base_mode: None,
                base_size: None,
                prev_mode: Some(0o644),
                prev_size: Some(curr_out.size),
                curr_mode: Some(0o644),
                curr_size: Some(curr_out.size),
                prev_actor: Some(ActorId::new("agent:antigravity")),
                prev_session: Some(SessionId::new("agy-s1")),
                sidecar_path: None,
            }),
            ..EventMeta::default()
        },
    };
    shared.engine().commit_events(vec![ev_kind]).unwrap();

    let kind_report = shared
        .resolve_conflict_live(
            "cfl-kind-change-live",
            ConflictKeepStrategy::Curr,
            false,
            None,
        )
        .unwrap();
    assert!(!kind_report.deleted_target);
    assert_eq!(
        shared
            .inodes
            .get_ino(std::path::Path::new(kind_rel.as_str())),
        None
    );
}

#[test]
fn unlinked_existing_writable_handle_ftruncate_emits_orphaned_write_after_unlink() {
    use epochfs_core::intercept::SetattrSpec;

    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
    let branch = BranchId::new("main");

    // 1. Direct ftruncate (`fh: Some(fh)`) on an unlinked existing committed file.
    let ino1 = create_and_seal(&mut v1, 101, "orphan_trunc_fh.txt", b"hello-world");
    shared.flush_coalescer().unwrap();

    let (fh1, _) = v1
        .open_existing(101, 1000, ino1, open_flags::O_RDWR)
        .unwrap();
    v2.remove_entry_op(
        201,
        1000,
        ROOT_INODE_ID,
        OsStr::new("orphan_trunc_fh.txt"),
        false,
    )
    .unwrap();

    let attr1 = v1
        .setattr_op(
            101,
            1000,
            ino1,
            SetattrSpec {
                size: Some(3),
                fh: Some(fh1),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(attr1.size, 3);
    v1.flush_handle(101, 1000, fh1).unwrap();
    v1.release_handle(101, 1000, fh1).unwrap();
    shared.flush_coalescer().unwrap();

    assert!(!lower_dir.join("orphan_trunc_fh.txt").exists());
    let rel1 = RelPath::new("orphan_trunc_fh.txt").unwrap();
    let entry1 = shared
        .engine()
        .with_journal_mut(false, |j| j.db().get_tree_entry(&branch, &rel1))
        .unwrap();
    assert!(entry1.is_none(), "path must not be resurrected");

    let expected_hash1 = ContentHash::of(b"hel");
    assert_eq!(shared.cas().get(&expected_hash1).unwrap(), b"hel");
    let events1 = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                path: Some(rel1.clone()),
                limit: 20,
                ..Default::default()
            })
        })
        .unwrap();
    let orphan_ev1 = events1
        .iter()
        .find(|e| {
            e.op == OpKind::Write
                && e.meta
                    .concurrency
                    .as_ref()
                    .is_some_and(|c| c.orphaned_write_after_unlink)
        })
        .expect("OrphanedWriteAfterUnlink must be emitted for unlinked ftruncate");
    assert!(!orphan_ev1.after_state.exists);
    assert_eq!(orphan_ev1.after_state.size, 3);
    assert_eq!(orphan_ev1.after_state.content_hash, Some(expected_hash1));
    assert!(
        orphan_ev1
            .meta
            .concurrency
            .as_ref()
            .is_some_and(|c| c.path_tombstone)
    );

    // 2. Fallback path (`fh: None` -> `setattr_unlinked_fallback`) on another unlinked file.
    let ino2 = create_and_seal(&mut v1, 101, "orphan_trunc_fb.txt", b"abcdef");
    shared.flush_coalescer().unwrap();

    let (fh2, _) = v1
        .open_existing(101, 1000, ino2, open_flags::O_RDWR)
        .unwrap();
    v2.remove_entry_op(
        201,
        1000,
        ROOT_INODE_ID,
        OsStr::new("orphan_trunc_fb.txt"),
        false,
    )
    .unwrap();
    let attr2 = v1
        .setattr_op(
            101,
            1000,
            ino2,
            SetattrSpec {
                size: Some(4),
                fh: None,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(attr2.size, 4);
    v1.release_handle(101, 1000, fh2).unwrap();
    shared.flush_coalescer().unwrap();

    assert!(!lower_dir.join("orphan_trunc_fb.txt").exists());
    let expected_hash2 = ContentHash::of(b"abcd");
    assert_eq!(shared.cas().get(&expected_hash2).unwrap(), b"abcd");
    let events2 = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                path: Some(RelPath::new("orphan_trunc_fb.txt").unwrap()),
                limit: 20,
                ..Default::default()
            })
        })
        .unwrap();
    let orphan_ev2 = events2
        .iter()
        .find(|e| {
            e.op == OpKind::Write
                && e.meta
                    .concurrency
                    .as_ref()
                    .is_some_and(|c| c.orphaned_write_after_unlink)
        })
        .expect("OrphanedWriteAfterUnlink must be emitted for setattr_unlinked_fallback");
    assert!(!orphan_ev2.after_state.exists);
    assert_eq!(orphan_ev2.after_state.size, 4);
    assert_eq!(orphan_ev2.after_state.content_hash, Some(expected_hash2));
}

#[cfg(unix)]
#[test]
fn concurrent_tracked_readonly_fchmod_alongside_rename_and_unlink() {
    use epochfs_core::intercept::SetattrSpec;
    use std::os::unix::fs::PermissionsExt;

    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    let mut v1 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let v2 = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");
    let branch = BranchId::new("main");

    // (a) Concurrent fchmod on TrackedReadOnly alongside rename_op.
    let payload = b"readonly-fchmod-payload";
    let expected_hash = ContentHash::of(payload);
    let ino = create_and_seal(&mut v1, 101, "ro_target.txt", payload);
    shared.flush_coalescer().unwrap();

    let (ro_fh, _) = v2
        .open_existing(201, 1000, ino, open_flags::O_RDONLY)
        .unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);

    let renamer = thread::spawn(move || {
        b1.wait();
        for step in 0..40usize {
            let (src, dst) = if step % 2 == 0 {
                ("ro_target.txt", "ro_moved.txt")
            } else {
                ("ro_moved.txt", "ro_target.txt")
            };
            v1.rename_op(
                101,
                1000,
                ROOT_INODE_ID,
                OsStr::new(src),
                ROOT_INODE_ID,
                OsStr::new(dst),
                0,
            )
            .unwrap();
            thread::sleep(Duration::from_micros(100));
        }
        v1
    });

    let fchmoder = thread::spawn(move || {
        b2.wait();
        for step in 0..40usize {
            let mode = if step % 2 == 0 { 0o640 } else { 0o644 };
            v2.setattr_op(
                201,
                1000,
                ino,
                SetattrSpec {
                    mode: Some(mode),
                    fh: Some(ro_fh),
                    ..Default::default()
                },
            )
            .unwrap_or_else(|e| panic!("TrackedReadOnly fchmod failed at step {step}: {e}"));
        }
        v2
    });

    let mut v1 = renamer.join().unwrap();
    let mut v2 = fchmoder.join().unwrap();
    v2.release_handle(201, 1000, ro_fh).unwrap();
    shared.flush_coalescer().unwrap();

    let disk_mode = fs::symlink_metadata(lower_dir.join("ro_target.txt"))
        .unwrap()
        .permissions()
        .mode()
        & 0o7777;
    let tree_entry = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db()
                .get_tree_entry(&branch, &RelPath::new("ro_target.txt").unwrap())
        })
        .unwrap()
        .expect("ro_target.txt present after even number of renames");
    assert_eq!(tree_entry.mode, disk_mode);

    let chmod_events = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().query_history_ext(&HistoryFilterExt {
                branch: Some("main".into()),
                op: Some(OpKind::Chmod),
                limit: 200,
                ..Default::default()
            })
        })
        .unwrap();
    assert_eq!(chmod_events.len(), 40);
    for ev in &chmod_events {
        assert!(ev.before_state.exists, "Chmod before_state must exist");
        assert!(ev.after_state.exists, "Chmod after_state must exist");
        assert_eq!(ev.before_state.content_hash, Some(expected_hash));
        assert_eq!(ev.after_state.content_hash, Some(expected_hash));
        assert!(
            matches!(ev.rel_path.as_str(), "ro_target.txt" | "ro_moved.txt"),
            "unexpected Chmod rel_path: {}",
            ev.rel_path
        );
    }

    // (b) Racing fchmod on TrackedReadOnly alongside remove_entry_op must not hit ENOENT
    // or emit a stale Chmod event after Unlink.
    for round in 0..15usize {
        let name = format!("ro_rm_{round}.txt");
        let rm_ino = create_and_seal(&mut v1, 101, &name, b"ro-unlink");
        shared.flush_coalescer().unwrap();
        let (fh_ro, _) = v2
            .open_existing(201, 1000, rm_ino, open_flags::O_RDONLY)
            .unwrap();

        let r_barrier = Arc::new(Barrier::new(2));
        let rb1 = Arc::clone(&r_barrier);
        let rb2 = Arc::clone(&r_barrier);
        let name_c = name.clone();

        let t_unlink = thread::spawn(move || {
            rb1.wait();
            v1.remove_entry_op(101, 1000, ROOT_INODE_ID, OsStr::new(&name_c), false)
                .unwrap();
            v1
        });
        let t_fchmod = thread::spawn(move || {
            rb2.wait();
            v2.setattr_op(
                201,
                1000,
                rm_ino,
                SetattrSpec {
                    mode: Some(0o600),
                    fh: Some(fh_ro),
                    ..Default::default()
                },
            )
            .unwrap_or_else(|e| panic!("fchmod during unlink failed at round {round}: {e}"));
            v2
        });

        v1 = t_unlink.join().unwrap();
        v2 = t_fchmod.join().unwrap();
        v2.release_handle(201, 1000, fh_ro).unwrap();
        shared.flush_coalescer().unwrap();

        let hist = shared
            .engine()
            .with_journal_mut(false, |j| {
                j.db().query_history_ext(&HistoryFilterExt {
                    branch: Some("main".into()),
                    path: Some(RelPath::new(&name).unwrap()),
                    limit: 20,
                    ..Default::default()
                })
            })
            .unwrap();
        let unlink_seq = hist
            .iter()
            .find(|e| e.op == OpKind::Unlink)
            .expect("Unlink event recorded")
            .seq;
        for ev in hist.iter().filter(|e| e.op == OpKind::Chmod) {
            assert!(
                ev.seq < unlink_seq,
                "round {round}: stale Chmod seq {} after Unlink seq {unlink_seq}",
                ev.seq
            );
            assert!(ev.before_state.exists && ev.after_state.exists);
        }
    }
}

#[test]
fn conc6_bypassed_and_git_lookup_unlink_rename_no_zombie_inodes() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    fs::create_dir_all(lower_dir.join("target")).unwrap();
    fs::create_dir_all(lower_dir.join(".git/refs/heads")).unwrap();

    let mut v_lookup = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let mut v_mut = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let target_ino = v_lookup
        .lookup_op(ROOT_INODE_ID, OsStr::new("target"))
        .unwrap()
        .ino;
    let git_ino = v_lookup
        .lookup_op(ROOT_INODE_ID, OsStr::new(".git"))
        .unwrap()
        .ino;
    let refs_ino = v_lookup.lookup_op(git_ino, OsStr::new("refs")).unwrap().ino;
    let heads_ino = v_lookup
        .lookup_op(refs_ino, OsStr::new("heads"))
        .unwrap()
        .ino;

    let rounds = 80usize;
    for r in 0..rounds {
        let src_name = format!("obj_{r}.o");
        let dst_name = format!("obj_{r}_moved.o");
        let git_name = format!("tmp_ref_{r}");
        let git_dst_name = format!("tmp_ref_{r}_moved");

        // Pre-seed one bypassed artifact (`target/obj_<r>.o`) and one Git file (`.git/refs/heads/tmp_ref_<r>`).
        let (attr_t, fh_t, _) = v_mut
            .create_file(
                201,
                1000,
                target_ino,
                OsStr::new(&src_name),
                0o644,
                0,
                open_flags::O_WRONLY | open_flags::O_CREAT | open_flags::O_TRUNC,
            )
            .unwrap();
        v_mut.write_handle(201, fh_t, 0, b"obj").unwrap();
        v_mut.release_handle(201, 1000, fh_t).unwrap();

        let (attr_g, fh_g, _) = v_mut
            .create_file(
                201,
                1000,
                heads_ino,
                OsStr::new(&git_name),
                0o644,
                0,
                open_flags::O_WRONLY | open_flags::O_CREAT | open_flags::O_TRUNC,
            )
            .unwrap();
        v_mut
            .write_handle(201, fh_g, 0, b"0123456789abcdef0123456789abcdef01234567\n")
            .unwrap();
        v_mut.release_handle(201, 1000, fh_g).unwrap();
        assert!(attr_t.ino > 0 && attr_g.ino > 0);

        // Race lookup_op on source & destination against rename_op -> remove_entry_op.
        let barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let src_l = src_name.clone();
        let dst_l = dst_name.clone();
        let gsrc_l = git_name.clone();
        let gdst_l = git_dst_name.clone();

        let t_lookup = thread::spawn(move || {
            b1.wait();
            for _ in 0..8 {
                let _ = v_lookup.lookup_op(target_ino, OsStr::new(&src_l));
                let _ = v_lookup.lookup_op(target_ino, OsStr::new(&dst_l));
                let _ = v_lookup.lookup_op(heads_ino, OsStr::new(&gsrc_l));
                let _ = v_lookup.lookup_op(heads_ino, OsStr::new(&gdst_l));
            }
            v_lookup
        });

        let t_mut = thread::spawn(move || {
            b2.wait();
            v_mut
                .rename_op(
                    201,
                    1000,
                    target_ino,
                    OsStr::new(&src_name),
                    target_ino,
                    OsStr::new(&dst_name),
                    0,
                )
                .unwrap();
            v_mut
                .remove_entry_op(201, 1000, target_ino, OsStr::new(&dst_name), false)
                .unwrap();
            v_mut
                .rename_op(
                    201,
                    1000,
                    heads_ino,
                    OsStr::new(&git_name),
                    heads_ino,
                    OsStr::new(&git_dst_name),
                    0,
                )
                .unwrap();
            v_mut
                .remove_entry_op(201, 1000, heads_ino, OsStr::new(&git_dst_name), false)
                .unwrap();
            v_mut
        });

        v_lookup = t_lookup.join().unwrap();
        v_mut = t_mut.join().unwrap();

        // Invariant: neither source nor moved path may remain in the shared inode table or on disk.
        let t_src_rel = PathBuf::from("target").join(format!("obj_{r}.o"));
        let t_dst_rel = PathBuf::from("target").join(format!("obj_{r}_moved.o"));
        let g_src_rel = PathBuf::from(".git/refs/heads").join(format!("tmp_ref_{r}"));
        let g_dst_rel = PathBuf::from(".git/refs/heads").join(format!("tmp_ref_{r}_moved"));
        for rel in [&t_src_rel, &t_dst_rel, &g_src_rel, &g_dst_rel] {
            assert!(
                !lower_dir.join(rel).exists(),
                "round {r}: backing path should be absent: {}",
                rel.display()
            );
            assert_eq!(
                v_lookup.inodes.get_ino(rel),
                None,
                "round {r}: zombie inode left in SharedInodeTable for {}",
                rel.display()
            );
        }
    }

    // Final cross-check: every live entry under `target/` and `.git/` exists in `lower_dir`.
    for (ino, rel) in v_lookup
        .inodes
        .collect_prefix_entries(std::path::Path::new("target"))
        .into_iter()
        .chain(
            v_lookup
                .inodes
                .collect_prefix_entries(std::path::Path::new(".git")),
        )
    {
        assert!(
            lower_dir.join(&rel).exists(),
            "zombie inode {ino} -> {} missing on disk",
            rel.display()
        );
    }
}

#[test]
fn conc7_bypassed_and_git_create_mkdir_symlink_vs_rename_unlink_no_zombie_inodes() {
    let (_dir, _state_dir, lower_dir, shared) = setup_runtime();
    fs::create_dir_all(lower_dir.join("target")).unwrap();
    fs::create_dir_all(lower_dir.join(".git/refs/heads")).unwrap();

    let mut v_create = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s1");
    let mut v_mut = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-s2");

    let target_ino = v_create
        .lookup_op(ROOT_INODE_ID, OsStr::new("target"))
        .unwrap()
        .ino;
    let git_ino = v_create
        .lookup_op(ROOT_INODE_ID, OsStr::new(".git"))
        .unwrap()
        .ino;
    let refs_ino = v_create.lookup_op(git_ino, OsStr::new("refs")).unwrap().ino;
    let heads_ino = v_create
        .lookup_op(refs_ino, OsStr::new("heads"))
        .unwrap()
        .ino;

    for r in 0..60usize {
        let f_src = format!("c_file_{r}.o");
        let f_dst = format!("c_file_{r}_mv.o");
        let d_src = format!("c_dir_{r}");
        let d_dst = format!("c_dir_{r}_mv");
        let l_src = format!("c_link_{r}.o");
        let l_dst = format!("c_link_{r}_mv.o");
        let g_src = format!("c_ref_{r}");
        let g_dst = format!("c_ref_{r}_mv");

        let barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);

        let f_src_c = f_src.clone();
        let d_src_c = d_src.clone();
        let l_src_c = l_src.clone();
        let g_src_c = g_src.clone();

        let t_create = thread::spawn(move || {
            b1.wait();
            for _ in 0..4 {
                if let Ok((_attr, fh, _)) = v_create.create_file(
                    101,
                    1000,
                    target_ino,
                    OsStr::new(&f_src_c),
                    0o644,
                    0,
                    open_flags::O_WRONLY | open_flags::O_CREAT,
                ) {
                    let _ = v_create.release_handle(101, 1000, fh);
                }
                let _ = v_create.mkdir_op(101, 1000, target_ino, OsStr::new(&d_src_c), 0o755, 0);
                let _ = v_create.symlink_op(
                    101,
                    1000,
                    target_ino,
                    OsStr::new(&l_src_c),
                    std::path::Path::new("target_sym"),
                );
                if let Ok((_attr, fh, _)) = v_create.create_file(
                    101,
                    1000,
                    heads_ino,
                    OsStr::new(&g_src_c),
                    0o644,
                    0,
                    open_flags::O_WRONLY | open_flags::O_CREAT,
                ) {
                    let _ = v_create.release_handle(101, 1000, fh);
                }
            }
            v_create
        });

        let f_src_m = f_src.clone();
        let f_dst_m = f_dst.clone();
        let d_src_m = d_src.clone();
        let d_dst_m = d_dst.clone();
        let l_src_m = l_src.clone();
        let l_dst_m = l_dst.clone();
        let g_src_m = g_src.clone();
        let g_dst_m = g_dst.clone();

        let t_mut = thread::spawn(move || {
            b2.wait();
            for _ in 0..4 {
                if v_mut
                    .rename_op(
                        201,
                        1000,
                        target_ino,
                        OsStr::new(&f_src_m),
                        target_ino,
                        OsStr::new(&f_dst_m),
                        0,
                    )
                    .is_ok()
                {
                    let _ =
                        v_mut.remove_entry_op(201, 1000, target_ino, OsStr::new(&f_dst_m), false);
                }
                let _ = v_mut.remove_entry_op(201, 1000, target_ino, OsStr::new(&f_src_m), false);

                if v_mut
                    .rename_op(
                        201,
                        1000,
                        target_ino,
                        OsStr::new(&d_src_m),
                        target_ino,
                        OsStr::new(&d_dst_m),
                        0,
                    )
                    .is_ok()
                {
                    let _ =
                        v_mut.remove_entry_op(201, 1000, target_ino, OsStr::new(&d_dst_m), true);
                }
                let _ = v_mut.remove_entry_op(201, 1000, target_ino, OsStr::new(&d_src_m), true);

                if v_mut
                    .rename_op(
                        201,
                        1000,
                        target_ino,
                        OsStr::new(&l_src_m),
                        target_ino,
                        OsStr::new(&l_dst_m),
                        0,
                    )
                    .is_ok()
                {
                    let _ =
                        v_mut.remove_entry_op(201, 1000, target_ino, OsStr::new(&l_dst_m), false);
                }
                let _ = v_mut.remove_entry_op(201, 1000, target_ino, OsStr::new(&l_src_m), false);

                if v_mut
                    .rename_op(
                        201,
                        1000,
                        heads_ino,
                        OsStr::new(&g_src_m),
                        heads_ino,
                        OsStr::new(&g_dst_m),
                        0,
                    )
                    .is_ok()
                {
                    let _ =
                        v_mut.remove_entry_op(201, 1000, heads_ino, OsStr::new(&g_dst_m), false);
                }
                let _ = v_mut.remove_entry_op(201, 1000, heads_ino, OsStr::new(&g_src_m), false);
            }
            v_mut
        });

        v_create = t_create.join().unwrap();
        v_mut = t_mut.join().unwrap();

        // Clean up any entry that won the final race so we can assert both disk & inode table agree.
        for (parent_ino, name, is_dir) in [
            (target_ino, f_src.as_str(), false),
            (target_ino, f_dst.as_str(), false),
            (target_ino, d_src.as_str(), true),
            (target_ino, d_dst.as_str(), true),
            (target_ino, l_src.as_str(), false),
            (target_ino, l_dst.as_str(), false),
            (heads_ino, g_src.as_str(), false),
            (heads_ino, g_dst.as_str(), false),
        ] {
            let _ = v_mut.remove_entry_op(201, 1000, parent_ino, OsStr::new(name), is_dir);
        }

        for rel in [
            PathBuf::from("target").join(&f_src),
            PathBuf::from("target").join(&f_dst),
            PathBuf::from("target").join(&d_src),
            PathBuf::from("target").join(&d_dst),
            PathBuf::from("target").join(&l_src),
            PathBuf::from("target").join(&l_dst),
            PathBuf::from(".git/refs/heads").join(&g_src),
            PathBuf::from(".git/refs/heads").join(&g_dst),
        ] {
            assert!(
                fs::symlink_metadata(lower_dir.join(&rel)).is_err(),
                "round {r}: backing entry unexpectedly remains: {}",
                rel.display()
            );
            assert_eq!(
                v_create.inodes.get_ino(&rel),
                None,
                "round {r}: zombie inode left for {}",
                rel.display()
            );
        }
    }

    for (ino, rel) in v_create
        .inodes
        .collect_prefix_entries(std::path::Path::new("target"))
        .into_iter()
        .chain(
            v_create
                .inodes
                .collect_prefix_entries(std::path::Path::new(".git")),
        )
    {
        assert!(
            fs::symlink_metadata(lower_dir.join(&rel)).is_ok(),
            "zombie inode {ino} -> {} missing on disk",
            rel.display()
        );
    }
}

#[test]
fn same_session_concurrent_o_append_handles_preserve_all_appended_lines_without_conflict() {
    struct SameSessionProbe;
    impl AttributionProbe for SameSessionProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("sess-same"),
                tool: ToolContext {
                    tool_name: "append-worker".to_string(),
                    pid,
                    ppid: 1,
                    exe_basename: "append-worker".to_string(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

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
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(200),
        },
        Arc::new(SameSessionProbe),
    )
    .unwrap();

    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let ino = create_and_seal(&mut view, 101, "append_log.txt", b"seed\n");

    let mut expected = b"seed\n".to_vec();
    for round in 0..5u32 {
        let (fh1, _) = view
            .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
            .unwrap();
        let (fh2, _) = view
            .open_existing(102, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
            .unwrap();

        let line1 = format!("r{round}-h1\n");
        let line2 = format!("r{round}-h2\n");

        if round % 2 == 0 {
            // Both stage writes before either closes; close fh1 then fh2.
            view.write_handle(101, fh1, 0, line1.as_bytes()).unwrap();
            view.write_handle(102, fh2, 0, line2.as_bytes()).unwrap();
            view.flush_handle(101, 1000, fh1).unwrap();
            view.release_handle(101, 1000, fh1).unwrap();
            view.flush_handle(102, 1000, fh2).unwrap();
            view.release_handle(102, 1000, fh2).unwrap();
            expected.extend_from_slice(line1.as_bytes());
            expected.extend_from_slice(line2.as_bytes());
        } else {
            // Reverse close order: fh2 seals before fh1 even writes or closes.
            view.write_handle(102, fh2, 0, line2.as_bytes()).unwrap();
            view.flush_handle(102, 1000, fh2).unwrap();
            view.release_handle(102, 1000, fh2).unwrap();
            view.write_handle(101, fh1, 0, line1.as_bytes()).unwrap();
            view.flush_handle(101, 1000, fh1).unwrap();
            view.release_handle(101, 1000, fh1).unwrap();
            expected.extend_from_slice(line2.as_bytes());
            expected.extend_from_slice(line1.as_bytes());
        }

        assert_eq!(
            fs::read(lower_dir.join("append_log.txt")).unwrap(),
            expected,
            "mismatch after round {round}"
        );
    }

    #[cfg(unix)]
    {
        use epochfs_core::intercept::SetattrSpec;

        // Also verify write-only mode 0o200 CAS fallback during same-session O_APPEND rebase.
        view.setattr_op(
            101,
            1000,
            ino,
            SetattrSpec {
                mode: Some(0o200),
                ..Default::default()
            },
        )
        .unwrap();
        let (fh_a, _) = view
            .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
            .unwrap();
        let (fh_b, _) = view
            .open_existing(102, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
            .unwrap();
        view.write_handle(101, fh_a, 0, b"mode200-a\n").unwrap();
        view.write_handle(102, fh_b, 0, b"mode200-b\n").unwrap();
        view.release_handle(101, 1000, fh_a).unwrap();
        view.release_handle(102, 1000, fh_b).unwrap();
        expected.extend_from_slice(b"mode200-a\nmode200-b\n");
        view.setattr_op(
            101,
            1000,
            ino,
            SetattrSpec {
                mode: Some(0o644),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            fs::read(lower_dir.join("append_log.txt")).unwrap(),
            expected
        );
    }

    shared.flush_coalescer().unwrap();
    let conflicts = shared
        .engine()
        .with_journal_mut(false, |j| {
            j.db().list_conflicts(None, ConflictStatusFilter::All, None)
        })
        .unwrap();
    assert!(
        conflicts.is_empty(),
        "same-session O_APPEND must not record write-write conflicts: {conflicts:?}"
    );
}

#[test]
fn fsync_seals_and_refreshes_only_siblings_on_the_same_inode() {
    for idle in [0, 16] {
        check_sibling_fsync(idle);
    }
}

fn check_sibling_fsync(idle: usize) {
    let (_dir, _state, lower, shared) = setup_runtime();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let target = create_and_seal(&mut view, 101, "target.txt", b"seed");
    let other = create_and_seal(&mut view, 101, "other.txt", b"base");
    shared.flush_coalescer().unwrap();

    let open = |ino| {
        view.open_existing(101, 1000, ino, open_flags::O_RDWR)
            .unwrap()
    };
    let (writer, _) = open(target);
    let (sibling, _) = open(target);
    let (pending, _) = open(other);
    let (observer, _) = open(other);
    // Exercise both registry paths, including a large set of unrelated writers.
    let background: Vec<_> = (0..idle).map(|_| open(other).0).collect();
    view.write_handle(101, pending, 0, b"held").unwrap();
    view.write_handle(101, writer, 0, b"ne").unwrap();
    view.write_handle(101, writer, 2, b"xt").unwrap();
    assert_eq!(fs::read(lower.join("target.txt")).unwrap(), b"seed");

    // Sync via the clean handle. Only the target's dirty writer should be sealed.
    view.fsync_handle(101, 1000, sibling, false).unwrap();
    assert_eq!(fs::read(lower.join("target.txt")).unwrap(), b"next");
    assert_eq!(view.read_handle(sibling, 0, 8).unwrap(), b"next");
    assert_eq!(fs::read(lower.join("other.txt")).unwrap(), b"base");
    assert_eq!(view.read_handle(observer, 0, 8).unwrap(), b"base");
    assert_eq!(view.read_handle(pending, 0, 8).unwrap(), b"held");

    view.fsync_handle(101, 1000, pending, false).unwrap();
    assert_eq!(view.read_handle(observer, 0, 8).unwrap(), b"held");
    assert_eq!(view.read_handle(sibling, 0, 8).unwrap(), b"next");
    for fh in background
        .into_iter()
        .chain([writer, sibling, pending, observer])
    {
        view.release_handle(101, 1000, fh).unwrap();
    }
}

#[test]
fn clean_sibling_retries_parent_sync_after_the_writers_rename() {
    let (_dir, _state, lower, shared) = setup_runtime();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let ino = create_and_seal(&mut view, 101, "shared.log", b"seed");
    shared.flush_coalescer().unwrap();
    let (writer, _) = view
        .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
        .unwrap();
    let (sibling, _) = view
        .open_existing(101, 1000, ino, open_flags::O_RDWR)
        .unwrap();
    view.write_handle(101, writer, 0, b"tail").unwrap();
    shared.staging().inject_parent_fsync_eio(2);
    assert_eq!(view.fsync_handle(101, 1000, writer, false), Err(errno::EIO));
    assert_eq!(
        view.fsync_handle(101, 1000, sibling, false),
        Err(errno::EIO)
    );
    view.fsync_handle(101, 1000, sibling, false).unwrap();
    view.fsync_handle(101, 1000, writer, false).unwrap();
    view.release_handle(101, 1000, writer).unwrap();
    view.release_handle(101, 1000, sibling).unwrap();
    assert_eq!(fs::read(lower.join("shared.log")).unwrap(), b"seedtail");
}

#[test]
fn synced_large_append_keeps_old_lower_on_cas_error_and_retries_parent_sync_once() {
    let (_dir, state, lower, shared) = setup_runtime();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let path = lower.join("large.log");
    let ino = create_and_seal(&mut view, 101, "large.log", b"seed");
    shared.flush_coalescer().unwrap();
    let (fh, _) = view
        .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
        .unwrap();
    let data = vec![42; 2 * 1024 * 1024];
    view.write_handle(101, fh, 0, &data).unwrap();
    let tmp = shared.cas().tmp_dir();
    let away = state.join("tmp-away");
    fs::rename(tmp, &away).unwrap();
    assert!(view.fsync_handle(101, 1000, fh, false).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"seed");
    assert!(!fs::read_dir(&lower).unwrap().any(|f| {
        f.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".epochfs-promote.")
    }));
    fs::rename(&away, tmp).unwrap();
    shared.staging().inject_parent_fsync_eio(1);
    assert_eq!(view.fsync_handle(101, 1000, fh, false), Err(errno::EIO));
    let mut expected = b"seed".to_vec();
    expected.extend_from_slice(&data);
    assert_eq!(fs::read(&path).unwrap(), expected);
    view.fsync_handle(101, 1000, fh, false).unwrap();
    view.write_handle(101, fh, 0, b"tail").unwrap();
    assert_eq!(fs::read(&path).unwrap(), expected);
    view.fsync_handle(101, 1000, fh, false).unwrap();
    view.release_handle(101, 1000, fh).unwrap();
    expected.extend_from_slice(b"tail");
    assert_eq!(fs::read(&path).unwrap(), expected);
    assert_eq!(
        shared.cas().get(&ContentHash::of(&expected)).unwrap(),
        expected
    );
}

#[test]
fn o_append_post_rename_parent_fsync_eio_does_not_duplicate_on_retry_or_close() {
    struct SameSessionProbe;
    impl AttributionProbe for SameSessionProbe {
        fn resolve(&self, _view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
            Ok(AttributedIdentity {
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("sess-append-eio"),
                tool: ToolContext {
                    tool_name: "append-eio".to_string(),
                    pid,
                    ppid: 1,
                    exe_basename: "append-eio".to_string(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
            })
        }
    }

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
            state_dir,
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(200),
        },
        Arc::new(SameSessionProbe),
    )
    .unwrap();

    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "primary");
    let ino = create_and_seal(&mut view, 101, "retry_append.log", b"seed\n");

    // Prior write in the same session so `last_writer_for_path` matches `(actor, session)`.
    let (fh_prior, _) = view
        .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
        .unwrap();
    view.write_handle(101, fh_prior, 0, b"prior\n").unwrap();
    view.fsync_handle(101, 1000, fh_prior, false).unwrap();
    view.release_handle(101, 1000, fh_prior).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("retry_append.log")).unwrap(),
        b"seed\nprior\n"
    );

    // (a) Post-rename parent-dir fsync fails with EIO -> retry fsync succeeds -> "once\n" written ONCE.
    let (fh_a, _) = view
        .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
        .unwrap();
    view.write_handle(101, fh_a, 0, b"once\n").unwrap();
    shared.staging().inject_parent_fsync_eio(1);

    let err = view.fsync_handle(101, 1000, fh_a, false).unwrap_err();
    assert_eq!(err, errno::EIO);
    // `fs::rename` already replaced the lower file before parent-dir `fsync` returned EIO.
    assert_eq!(
        fs::read(lower_dir.join("retry_append.log")).unwrap(),
        b"seed\nprior\nonce\n"
    );

    // Retrying `fsync` without another `write()` must retry parent-dir sync without duplicating `"once\n"`.
    view.fsync_handle(101, 1000, fh_a, false).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("retry_append.log")).unwrap(),
        b"seed\nprior\nonce\n"
    );

    // Further writes on the same handle after recovery continue appending from the updated baseline.
    view.write_handle(101, fh_a, 0, b"after-retry\n").unwrap();
    view.fsync_handle(101, 1000, fh_a, false).unwrap();
    view.flush_handle(101, 1000, fh_a).unwrap();
    view.release_handle(101, 1000, fh_a).unwrap();
    assert_eq!(
        fs::read(lower_dir.join("retry_append.log")).unwrap(),
        b"seed\nprior\nonce\nafter-retry\n"
    );

    // (b) Post-rename parent-dir fsync fails with EIO -> immediate close without retrying fsync
    // must NOT duplicate the appended delta on `flush`/`release`.
    let (fh_b, _) = view
        .open_existing(101, 1000, ino, open_flags::O_WRONLY | open_flags::O_APPEND)
        .unwrap();
    view.write_handle(101, fh_b, 0, b"close-after-eio\n")
        .unwrap();
    shared.staging().inject_parent_fsync_eio(1);
    assert_eq!(
        view.fsync_handle(101, 1000, fh_b, false).unwrap_err(),
        errno::EIO
    );
    view.flush_handle(101, 1000, fh_b).unwrap();
    view.release_handle(101, 1000, fh_b).unwrap();

    let expected_final = b"seed\nprior\nonce\nafter-retry\nclose-after-eio\n";
    assert_eq!(
        fs::read(lower_dir.join("retry_append.log")).unwrap(),
        expected_final
    );

    shared.flush_coalescer().unwrap();
    let rel = RelPath::new("retry_append.log").unwrap();
    let (tree_entry, history, conflicts) = shared
        .engine()
        .with_journal_mut(false, |j| {
            let entry = j.db().get_tree_entry(&BranchId::new("main"), &rel)?;
            let events = j.db().query_history_ext(&HistoryFilterExt {
                branch: Some("main".to_string()),
                path: Some(rel.clone()),
                limit: 20,
                ..Default::default()
            })?;
            let conflicts = j
                .db()
                .list_conflicts(None, ConflictStatusFilter::All, None)?;
            Ok((entry, events, conflicts))
        })
        .unwrap();

    assert!(conflicts.is_empty(), "unexpected conflicts: {conflicts:?}");
    let entry = tree_entry.expect("retry_append.log tree entry");
    assert_eq!(entry.size, expected_final.len() as u64);
    assert_eq!(entry.content_hash, Some(ContentHash::of(expected_final)));

    // Verify history before->after hash chain is unbroken (oldest-to-newest).
    let mut chronological = history;
    chronological.reverse();
    for pair in chronological.windows(2) {
        assert_eq!(
            pair[0].after_state.content_hash, pair[1].before_state.content_hash,
            "broken event hash chain between {:?} and {:?}",
            pair[0].seq, pair[1].seq
        );
    }
    assert_eq!(
        chronological.last().unwrap().after_state.content_hash,
        Some(ContentHash::of(expected_final))
    );
}

/// A resolution that fails after changing files must not be mistaken for an offline edit.
#[test]
fn failed_conflict_resolution_is_undone_by_the_next_mount() {
    use epochfs_core::wal_meta::{MAX_PAYLOAD_LEN, open_and_recover_branch_for_mount};

    let dir = tempfile::TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let branch = BranchId::new("main");

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let h_prev = cas.put_bytes(b"first").unwrap().hash;
    let h_curr = cas.put_bytes(b"second").unwrap().hash;
    fs::write(work_dir.join("raced.txt"), b"second").unwrap();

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

    // The audit event exceeds the maximum WAL payload, which is noticed after the files changed.
    let session = SessionId::new("x".repeat(MAX_PAYLOAD_LEN + 1));
    resolve_conflict_with_journal(
        &mut journal,
        &work_dir,
        &branch,
        &cas,
        "cfl-base-none",
        ConflictKeepStrategy::Prev,
        Some((ActorId::new("user:local"), session)),
    )
    .unwrap_err();
    assert_eq!(fs::read(work_dir.join("raced.txt")).unwrap(), b"first");
    drop(journal);

    let router = PathRouter::load(&work_dir).unwrap();
    let (journal, _, report) =
        open_and_recover_branch_for_mount(&state_dir, &work_dir, &branch, &cas, &router).unwrap();
    assert!(report.ok, "{report:?}");
    assert_eq!(fs::read(work_dir.join("raced.txt")).unwrap(), b"second");
    let offline = journal.db().query_history_ext(&HistoryFilterExt {
        actor: Some("unknown:offline".into()),
        limit: 10,
        ..Default::default()
    });
    assert_eq!(offline.unwrap(), Vec::new());
}
