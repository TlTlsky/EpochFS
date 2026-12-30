//! S1-6 (E06, E08, E09): claim and handoff verification must agree on the same ReadSet.

use std::path::Path;

use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EpochError, EventMeta, EvidenceSource, FileKind, FileState,
    ForkEventMeta, InodeId, OpKind, RelPath, RestoreEventMeta, Seq, SessionId, ToolContext,
    TreeDeltaEntry, TreeItemSnapshot, TrustLevel, WorkspaceEvent,
};
use epochfs_core::readset::{
    ClaimFilter, ClaimKind, ClaimRecord, ClaimStatus, HandoffBundle, HandoffExportRequest,
    HandoffVerdict, RegisterClaim, StaleCause, StaleReason, evaluate_claims_read_only,
    export_handoff, list_claims, register_claim, require_branch, verify_claim, verify_handoff,
};
use epochfs_core::wal_meta::MetaDb;
use tempfile::tempdir;

const WS: &str = "ws-1";

fn branch(name: &str) -> BranchId {
    BranchId::new(name)
}

fn rel(path: &str) -> RelPath {
    RelPath::parse_or_root(path).unwrap()
}

fn file(bytes: &[u8]) -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: bytes.len() as u64,
        mode: 0o644,
        content_hash: Some(ContentHash::of(bytes)),
    }
}

fn dir_state() -> FileState {
    FileState {
        exists: true,
        kind: Some(FileKind::Dir),
        size: 0,
        mode: 0o755,
        content_hash: None,
    }
}

fn event(
    seq: Seq,
    op: OpKind,
    on: &str,
    path: &str,
    before: FileState,
    after: FileState,
) -> WorkspaceEvent {
    WorkspaceEvent {
        seq,
        tx_id: seq,
        timestamp_ns: seq as i64 * 1_000,
        actor_id: ActorId::new("agent:writer"),
        session_id: SessionId::new("s2"),
        tool: ToolContext {
            tool_name: "write_file".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "write_file".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op,
        branch_id: branch(on),
        rel_path: rel(path),
        dst_path: None,
        inode_id: InodeId(seq + 10),
        before_state: before,
        after_state: after,
        meta: EventMeta {
            coalesced_count: 1,
            ..EventMeta::default()
        },
    }
}

fn write(seq: Seq, on: &str, path: &str, from: &[u8], to: &[u8]) -> WorkspaceEvent {
    event(seq, OpKind::Write, on, path, file(from), file(to))
}

fn rename(seq: Seq, from: &str, to: &str, state: FileState) -> WorkspaceEvent {
    let mut ev = event(seq, OpKind::Rename, "main", from, state.clone(), state);
    ev.dst_path = Some(rel(to));
    ev
}

fn fork(seq: Seq, name: &str, parent: &str, parent_seq: Seq) -> WorkspaceEvent {
    let mut ev = event(
        seq,
        OpKind::Fork,
        name,
        "",
        FileState::default(),
        FileState::default(),
    );
    ev.meta.fork = Some(ForkEventMeta {
        parent_branch: branch(parent),
        parent_seq,
        source_rev: format!("{parent}@{parent_seq}"),
    });
    ev
}

fn apply(db: &mut MetaDb, events: &[WorkspaceEvent]) {
    for ev in events {
        db.insert_tx(ev.tx_id, std::slice::from_ref(ev)).unwrap();
    }
}

/// `dir/f` holds `A` (seq 1); session `s1` read it.
fn seeded(dir: &Path) -> MetaDb {
    let mut db = MetaDb::open(dir.join("meta.db")).unwrap();
    let mk = event(
        1,
        OpKind::Mkdir,
        "main",
        "dir",
        FileState::default(),
        dir_state(),
    );
    let create = event(
        2,
        OpKind::Create,
        "main",
        "dir/f",
        FileState::default(),
        file(b"A"),
    );
    apply(&mut db, &[mk, create]);
    read_on(&db, "main", 2);
    db
}

fn read_on(db: &MetaDb, on: &str, seq: Seq) {
    db.upsert_readset_entry(
        &SessionId::new("s1"),
        &branch(on),
        &rel("dir/f"),
        &ContentHash::of(b"A"),
        seq,
        100,
    )
    .unwrap();
}

fn claim_on(db: &mut MetaDb, on: &str) -> epochfs_core::model::Result<ClaimRecord> {
    register_claim(
        db,
        RegisterClaim {
            branch_id: branch(on),
            session_id: SessionId::new("s1"),
            actor_id: None,
            kind: ClaimKind::TestResult,
            summary: "dir/f is fine".into(),
            paths: None,
        },
    )
}

fn export_from(db: &mut MetaDb, on: &str) -> epochfs_core::model::Result<HandoffBundle> {
    export_handoff(
        db,
        HandoffExportRequest {
            workspace_id: WS.into(),
            branch_id: branch(on),
            session_id: SessionId::new("s1"),
            checkpoint: None,
        },
    )
}

/// Runs both verification paths on the same ReadSet, asserts they agree, and returns the reason.
fn agreed(db: &mut MetaDb, claim: &ClaimRecord, bundle: &HandoffBundle) -> Option<StaleReason> {
    // Handoff goes first: it must reach its verdict without help from a claim verification.
    let handoff = verify_handoff(db, bundle, None, WS, false).unwrap();
    let read_only = evaluate_claims_read_only(db, &ClaimFilter::default()).unwrap();
    let live = verify_claim(db, claim.claim_id).unwrap();

    assert_eq!(handoff.status, live.status);
    assert_eq!(handoff.claims[0].status, live.status);
    assert_eq!(read_only[0].status, live.status);
    assert_eq!(
        handoff.claims[0].stale_reasons.len(),
        live.stale_reasons.len()
    );
    // The unclaimed half of the bundle (its ReadSet entry) follows the same rule.
    assert_eq!(handoff.readset_changes.len(), live.stale_reasons.len());
    for r in handoff.claims[0]
        .stale_reasons
        .iter()
        .chain(&handoff.readset_changes)
        .chain(&read_only[0].stale_reasons)
    {
        assert_eq!(r.content_reverted, live.stale_reasons[0].content_reverted);
        assert_eq!(r.current_hash, live.stale_reasons[0].current_hash);
    }
    live.stale_reasons.into_iter().next()
}

/// Applies `events` after claim and export, once per event and once as a single batch.
fn check_both_ways(events: &[WorkspaceEvent], expect: Option<(StaleCause, bool)>) {
    for batched in [false, true] {
        let tmp = tempdir().unwrap();
        let mut db = seeded(tmp.path());
        let claim = claim_on(&mut db, "main").unwrap();
        assert_eq!(claim.status, ClaimStatus::Fresh);
        let bundle = export_from(&mut db, "main").unwrap();
        assert_eq!((bundle.claims.len(), bundle.readset.len()), (1, 1));

        if batched {
            let txs: Vec<_> = events.iter().map(|e| (e.tx_id, vec![e.clone()])).collect();
            db.insert_tx_batch(&txs).unwrap();
        } else {
            apply(&mut db, events);
        }

        // The write itself marks the claim; nothing has been verified yet.
        let listed = list_claims(&db, &ClaimFilter::default()).unwrap();
        assert_eq!(
            listed[0].status == ClaimStatus::Stale,
            expect.is_some(),
            "batched={batched}"
        );
        let got = agreed(&mut db, &claim, &bundle).map(|r| (r.reason, r.content_reverted));
        assert_eq!(got, expect, "batched={batched}");
    }
}

#[test]
fn unchanged_or_equivalent_content_stays_fresh() {
    check_both_ways(&[], None);
    let mut chmod = write(3, "main", "dir/f", b"A", b"A");
    chmod.op = OpKind::Chmod;
    chmod.after_state.mode = 0o600;
    check_both_ways(
        &[
            chmod,
            write(4, "main", "dir/f", b"A", b"A"),
            event(
                5,
                OpKind::Create,
                "main",
                "dir/other",
                FileState::default(),
                file(b"x"),
            ),
        ],
        None,
    );
    // Markers that never change the branch tree are not content changes.
    let mut bypass = write(3, "main", "dir/f", b"A", b"B");
    bypass.op = OpKind::BypassWrite;
    check_both_ways(&[bypass], None);
}

#[test]
fn plain_change_is_stale_without_the_reverted_note() {
    check_both_ways(
        &[write(3, "main", "dir/f", b"A", b"B")],
        Some((StaleCause::Modified, false)),
    );
}

#[test]
fn content_changed_back_stays_stale_and_is_noted() {
    check_both_ways(
        &[
            write(3, "main", "dir/f", b"A", b"B"),
            write(4, "main", "dir/f", b"B", b"A"),
        ],
        Some((StaleCause::Modified, true)),
    );
    // A -> B -> A -> C ends up plainly modified.
    check_both_ways(
        &[
            write(3, "main", "dir/f", b"A", b"B"),
            write(4, "main", "dir/f", b"B", b"A"),
            write(5, "main", "dir/f", b"A", b"C"),
        ],
        Some((StaleCause::Modified, false)),
    );
}

#[test]
fn restore_back_to_the_bound_content_stays_stale() {
    let snap = |b: &[u8]| {
        Some(TreeItemSnapshot {
            kind: FileKind::File,
            mode: 0o644,
            size: b.len() as u64,
            content_hash: Some(ContentHash::of(b)),
        })
    };
    let mut restore = event(
        4,
        OpKind::Restore,
        "main",
        "",
        FileState::default(),
        FileState::default(),
    );
    restore.meta.restore = Some(RestoreEventMeta {
        target_seq: 2,
        target_rev: "main@2".into(),
        paths: Vec::new(),
        restored_files: 1,
        deleted_files: 0,
        deltas: vec![TreeDeltaEntry {
            rel_path: rel("dir/f"),
            before: snap(b"B"),
            after: snap(b"A"),
        }],
        target_branch: None,
        skipped_paths: Vec::new(),
    });
    check_both_ways(
        &[write(3, "main", "dir/f", b"A", b"B"), restore],
        Some((StaleCause::Modified, true)),
    );
}

#[test]
fn rename_away_and_back_is_stale() {
    check_both_ways(
        &[rename(3, "dir/f", "dir/g", file(b"A"))],
        Some((StaleCause::Deleted, false)),
    );
    check_both_ways(
        &[
            rename(3, "dir/f", "dir/g", file(b"A")),
            rename(4, "dir/g", "dir/f", file(b"A")),
        ],
        Some((StaleCause::Deleted, true)),
    );
    // Same through the parent directory.
    check_both_ways(
        &[
            rename(3, "dir", "moved", dir_state()),
            rename(4, "moved", "dir", dir_state()),
        ],
        Some((StaleCause::Deleted, true)),
    );
}

#[test]
fn delete_and_recreate_is_stale() {
    let unlink = event(
        3,
        OpKind::Unlink,
        "main",
        "dir/f",
        file(b"A"),
        FileState::default(),
    );
    let create = event(
        4,
        OpKind::Create,
        "main",
        "dir/f",
        FileState::default(),
        file(b"A"),
    );
    check_both_ways(
        std::slice::from_ref(&unlink),
        Some((StaleCause::Deleted, false)),
    );
    check_both_ways(&[unlink, create], Some((StaleCause::Deleted, true)));
}

#[test]
fn claim_made_after_the_round_trip_is_fresh_and_exportable() {
    let tmp = tempdir().unwrap();
    let mut db = seeded(tmp.path());
    let old = claim_on(&mut db, "main").unwrap();
    apply(
        &mut db,
        &[
            write(3, "main", "dir/f", b"A", b"B"),
            write(4, "main", "dir/f", b"B", b"A"),
        ],
    );
    read_on(&db, "main", 4);
    let new = claim_on(&mut db, "main").unwrap();
    assert_eq!(new.status, ClaimStatus::Fresh);

    let bundle = export_from(&mut db, "main").unwrap();
    assert_eq!(bundle.excluded_stale_claims, vec![old.claim_id]);
    assert_eq!(bundle.claims[0].claim_id, new.claim_id);
    let rep = verify_handoff(&db, &bundle, None, WS, true).unwrap();
    assert_eq!(rep.verdict, HandoffVerdict::Accept);
    assert_eq!(
        verify_claim(&mut db, new.claim_id).unwrap().status,
        ClaimStatus::Fresh
    );
}

#[test]
fn verification_follows_the_target_branch_lineage() {
    let tmp = tempdir().unwrap();
    let mut db = seeded(tmp.path());
    apply(&mut db, &[fork(3, "early", "main", 2)]);
    let claim = claim_on(&mut db, "main").unwrap();
    let bundle = export_from(&mut db, "main").unwrap();
    let verdict = |db: &MetaDb, on: &str| {
        let rep = verify_handoff(db, &bundle, Some(&branch(on)), WS, false).unwrap();
        (
            rep.verdict,
            rep.readset_changes.first().map(|r| r.content_reverted),
        )
    };
    assert_eq!(verdict(&db, "early"), (HandoffVerdict::Accept, None));

    // Main goes A -> B -> A; `late` forks afterwards and inherits that history, `early` does not.
    apply(
        &mut db,
        &[
            write(4, "main", "dir/f", b"A", b"B"),
            write(5, "main", "dir/f", b"B", b"A"),
            fork(6, "late", "main", 5),
        ],
    );
    assert_eq!(verdict(&db, "main"), (HandoffVerdict::Reject, Some(true)));
    assert_eq!(verdict(&db, "late"), (HandoffVerdict::Reject, Some(true)));
    assert_eq!(verdict(&db, "early"), (HandoffVerdict::Accept, None));
    assert_eq!(
        verify_claim(&mut db, claim.claim_id).unwrap().status,
        ClaimStatus::Stale
    );

    // A change on one branch leaves the others alone.
    apply(&mut db, &[write(7, "early", "dir/f", b"A", b"B")]);
    assert_eq!(verdict(&db, "early"), (HandoffVerdict::Reject, Some(false)));
}

#[test]
fn claim_on_a_new_fork_ignores_history_before_the_fork() {
    let tmp = tempdir().unwrap();
    let mut db = seeded(tmp.path());
    apply(
        &mut db,
        &[
            write(3, "main", "dir/f", b"A", b"B"),
            write(4, "main", "dir/f", b"B", b"A"),
            fork(5, "feat", "main", 4),
        ],
    );
    read_on(&db, "feat", 5);
    let claim = claim_on(&mut db, "feat").unwrap();
    let bundle = export_from(&mut db, "feat").unwrap();
    assert!(agreed(&mut db, &claim, &bundle).is_none());

    // Parent writes do not matter to the fork's own claim.
    apply(&mut db, &[write(6, "main", "dir/f", b"A", b"B")]);
    assert!(agreed(&mut db, &claim, &bundle).is_none());
    apply(
        &mut db,
        &[
            write(7, "feat", "dir/f", b"A", b"B"),
            write(8, "feat", "dir/f", b"B", b"A"),
        ],
    );
    assert!(agreed(&mut db, &claim, &bundle).unwrap().content_reverted);
}

#[test]
fn unknown_branch_names_are_errors() {
    let tmp = tempdir().unwrap();
    let mut db = seeded(tmp.path());
    claim_on(&mut db, "main").unwrap();
    let mut bundle = export_from(&mut db, "main").unwrap();
    let typo = branch("mian");

    let is_not_found =
        |e: EpochError| matches!(e, EpochError::NotFound(ref m) if m.contains("mian"));
    assert!(is_not_found(require_branch(&db, &typo).unwrap_err()));
    assert!(is_not_found(claim_on(&mut db, "mian").unwrap_err()));
    assert!(is_not_found(export_from(&mut db, "mian").unwrap_err()));
    assert!(is_not_found(
        verify_handoff(&db, &bundle, Some(&typo), WS, false).unwrap_err()
    ));

    // A bundle already exported under a wrong name is rejected, not accepted as empty.
    bundle.branch_id = typo;
    bundle.claims.clear();
    bundle.readset.clear();
    bundle.bundle_digest = epochfs_core::readset::compute_bundle_digest(&bundle);
    let rep = verify_handoff(&db, &bundle, None, WS, false).unwrap();
    assert!(rep.integrity_ok);
    assert_eq!(rep.verdict, HandoffVerdict::Reject);
}

#[test]
fn stored_reasons_stay_readable_by_older_builds() {
    // `content_reverted` is only written when set, and older readers ignore unknown fields.
    let tmp = tempdir().unwrap();
    let mut db = seeded(tmp.path());
    claim_on(&mut db, "main").unwrap();
    apply(&mut db, &[write(3, "main", "dir/f", b"A", b"B")]);
    let raw: String = rusqlite::Connection::open(tmp.path().join("meta.db"))
        .unwrap()
        .query_row("SELECT stale_reason FROM claims", [], |r| r.get(0))
        .unwrap();
    assert!(!raw.contains("content_reverted"));
}

#[test]
fn handoff_honours_a_stored_stale_status_without_recorded_reasons() {
    let tmp = tempdir().unwrap();
    let mut db = seeded(tmp.path());
    let claim = claim_on(&mut db, "main").unwrap();
    let bundle = export_from(&mut db, "main").unwrap();
    rusqlite::Connection::open(tmp.path().join("meta.db"))
        .unwrap()
        .execute("UPDATE claims SET status = 'Stale'", [])
        .unwrap();
    let rep = verify_handoff(&db, &bundle, None, WS, false).unwrap();
    assert_eq!(rep.verdict, HandoffVerdict::Reject);
    assert_eq!(
        verify_claim(&mut db, claim.claim_id).unwrap().status,
        ClaimStatus::Stale
    );
}
