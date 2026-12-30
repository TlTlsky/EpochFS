//! S3-3: storing read sources, lookups, and gaps, and finding reads from before a fork.

use std::time::Duration;

use epochfs_core::model::{
    ActorId, BranchId, ContentHash, LookupKind, ReadLookup, ReadSetEntry, ReadSources,
    ReadsetCoverage, RelPath, Seq, SessionId, TrustLevel,
};
use epochfs_core::readset::read_evidence;
use epochfs_core::runtime::EngineState;
use epochfs_core::wal_meta::{Journal, MetaDb, ReadBatch, ReadsetGapReason, migrate_to_v3};

fn rel(path: &str) -> RelPath {
    RelPath::new(path).unwrap()
}

fn entry(branch: &str, path: &str, seq: Seq, ns: i64, sources: ReadSources) -> ReadSetEntry {
    ReadSetEntry {
        session_id: SessionId::new("s"),
        branch_id: BranchId::new(branch),
        rel_path: rel(path),
        content_hash: ContentHash::of(b"x"),
        first_seq: seq,
        last_read_ns: ns,
        actor_id: ActorId::new("agent:t"),
        last_tool_name: "t".into(),
        trust_level: TrustLevel::L2,
        sources,
        first_read_ns: ns,
    }
}

fn lookup(branch: &str, path: &str, seq: Seq) -> ReadLookup {
    ReadLookup {
        session_id: SessionId::new("s"),
        branch_id: BranchId::new(branch),
        rel_path: rel(path),
        kind: LookupKind::Missing,
        first_seq: seq,
        sources: ReadSources::DIRECT,
    }
}

fn store(db: &MetaDb, entries: Vec<ReadSetEntry>, lookups: Vec<ReadLookup>) {
    db.store_read_batch(&ReadBatch {
        entries,
        lookups,
        gaps: Vec::new(),
    })
    .unwrap();
}

fn open(dir: &tempfile::TempDir, v3: bool) -> MetaDb {
    let mut db = MetaDb::open(dir.path().join("meta.db")).unwrap();
    if v3 {
        db.upgrade_schema_to_v3(1).unwrap();
        // These tests start from a history without gaps.
        db.conn().execute("DELETE FROM readset_gaps", []).unwrap();
    }
    db
}

fn fork(db: &MetaDb, child: &str, parent: &str, parent_seq: i64, created_ns: i64) {
    db.conn()
        .execute(
            "INSERT INTO branches (branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns) \
             VALUES (?1, ?2, ?3, ?3 + 1, ?4, ?5)",
            (child, parent, parent_seq, ContentHash::of(b"").to_hex(), created_ns),
        )
        .unwrap();
}

#[test]
fn sources_accumulate_and_migrated_rows_keep_an_unknown_first_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir, false);
    let old = entry("main", "old", 1, 10, ReadSources::GIT);
    db.batch_upsert_readset_entries(std::slice::from_ref(&old))
        .unwrap();
    let v2 = db.list_readset(None, None).unwrap();
    assert_eq!(
        (v2[0].sources, v2[0].first_read_ns),
        (ReadSources::UNKNOWN, 0)
    );

    db.upgrade_schema_to_v3(20).unwrap();
    store(
        &db,
        vec![entry("main", "old", 2, 30, ReadSources::BUILD)],
        vec![],
    );
    for (ns, source) in [(40, ReadSources::GIT), (50, ReadSources::DIRECT)] {
        store(&db, vec![entry("main", "new", 2, ns, source)], vec![]);
    }
    let rows = db.list_readset(None, None).unwrap();
    let by = |p: &str| rows.iter().find(|e| e.rel_path == rel(p)).unwrap();
    assert_eq!(
        (by("old").sources, by("old").first_read_ns),
        (ReadSources::BUILD, 0)
    );
    let new = by("new");
    assert_eq!(new.sources, ReadSources::GIT.union(ReadSources::DIRECT));
    assert_eq!((new.first_read_ns, new.last_read_ns), (40, 50));
    let evidence = read_evidence(&db, None, &BranchId::new("main")).unwrap();
    assert_eq!(evidence.coverage, ReadsetCoverage::Incomplete);
}

#[test]
fn evidence_follows_every_fork_and_stops_at_each_fork_point() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, true);
    fork(&db, "child", "main", 10, 100);
    // Forked from a revision that `child` itself inherited from `main`.
    fork(&db, "grandchild", "child", 8, 200);
    let d = ReadSources::DIRECT;
    store(
        &db,
        vec![
            entry("main", "main-early", 5, 50, d),
            entry("main", "main-between", 9, 90, d),
            entry("main", "main-same-seq-after-fork", 10, 150, d),
            entry("main", "main-late", 20, 160, d),
            entry("child", "child-read", 11, 170, d),
            entry("grandchild", "own", 30, 300, d),
        ],
        vec![
            lookup("main", "gone-early", 5),
            lookup("main", "gone-late", 20),
        ],
    );
    let paths = |branch: &str| {
        let ev = read_evidence(&db, Some(&SessionId::new("s")), &BranchId::new(branch)).unwrap();
        assert_eq!(ev.coverage, ReadsetCoverage::Complete);
        let mut names: Vec<String> = ev.entries.iter().map(|e| e.rel_path.to_string()).collect();
        names.extend(ev.lookups.iter().map(|l| l.rel_path.to_string()));
        names.sort();
        names
    };
    assert_eq!(
        paths("child"),
        ["child-read", "gone-early", "main-between", "main-early"]
    );
    assert_eq!(paths("grandchild"), ["gone-early", "main-early", "own"]);
    assert!(read_evidence(&db, None, &BranchId::new("nope")).is_err());

    // A gap on an ancestor counts only when it starts before the fork.
    db.record_unclean_readset_gap(&BranchId::new("main"), 400)
        .unwrap();
    let child = read_evidence(&db, None, &BranchId::new("child")).unwrap();
    assert_eq!(child.coverage, ReadsetCoverage::Complete);
    let main = read_evidence(&db, None, &BranchId::new("main")).unwrap();
    assert_eq!(main.coverage, ReadsetCoverage::Incomplete);
    assert_eq!((main.gaps[0].start_seq, main.gaps[0].start_ns), (20, 160));
}

#[test]
fn failed_flush_becomes_a_gap_that_stays_open_until_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let main = BranchId::new("main");
    {
        drop(Journal::open(&state).unwrap());
        migrate_to_v3(&state).unwrap();
        let db = MetaDb::open(state.join("meta.db")).unwrap();
        db.conn().execute("DELETE FROM readset_gaps", []).unwrap();
    }
    let (journal, _) = Journal::open(&state).unwrap();
    let engine = EngineState::new(journal, Duration::from_secs(60));
    let read = |path: &str| {
        engine.record_pending_readset(
            &SessionId::new("s"),
            &main,
            &rel(path),
            ContentHash::of(b"x"),
            7,
            &ActorId::new("a"),
            "cat",
            TrustLevel::L1,
            ReadSources::DIRECT,
        );
    };
    let side = rusqlite::Connection::open(state.join("meta.db")).unwrap();
    side.execute_batch("ALTER TABLE readsets RENAME TO hidden")
        .unwrap();
    read("lost");
    assert!(engine.flush_pending_readsets_sync().is_err());
    side.execute_batch("ALTER TABLE hidden RENAME TO readsets")
        .unwrap();
    read("kept");
    engine.stop_and_drain();
    drop(engine);

    let db = MetaDb::open(state.join("meta.db")).unwrap();
    let rows = db.list_readset(None, None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].rel_path, rel("kept"));
    let gaps = db.list_readset_gaps(&main).unwrap();
    assert_eq!(gaps.len(), 1, "{gaps:?}");
    assert_eq!(gaps[0].reason, ReadsetGapReason::FlushFailed);
    assert_eq!((gaps[0].start_seq, gaps[0].end_seq), (7, None));
    assert!(gaps[0].start_ns < rows[0].first_read_ns);

    db.record_unclean_readset_gap(&main, i64::MAX).unwrap();
    let gaps = db.list_readset_gaps(&main).unwrap();
    assert!(
        gaps.iter()
            .all(|g| g.end_seq.is_some() && g.end_ns == Some(i64::MAX))
    );
}

#[test]
fn purge_forgets_lookups_and_v2_ignores_them() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, false);
    store(&db, vec![], vec![lookup("main", "secret", 1)]);
    db.record_unclean_readset_gap(&BranchId::new("main"), 5)
        .unwrap();
    assert!(db.list_read_lookups(None, None).unwrap().is_empty());

    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, true);
    store(
        &db,
        vec![],
        vec![lookup("main", "secret", 1), lookup("main", "other", 1)],
    );
    db.scrub_purged_path(&rel("secret")).unwrap();
    let left = db.list_read_lookups(None, None).unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].rel_path, rel("other"));
}
