//! Segments, snapshots, rebuilds, and format changes (S2-4).

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use rusqlite::types::Value;

use crate::cas::{CasConfig, CasStore};
use crate::model::{BranchId, FileKind, FileState, OpKind, RelPath, WorkspaceEvent};

use super::frame::{FrameKind, WalWriter, encode_event};
use super::migrate::settle;
use super::s2_1_tests::event;
use super::segment::{LogLayout, segment_name, v2_log_path, v3_dir};
use super::sqlite::{FormatVersion, MetaDb};
use super::{
    Journal, detect_wal_damage, drop_v2_backup, migrate_to_v2, migrate_to_v3,
    rebuild_damaged_meta_db, rebuild_damaged_wal, restore_v2_backup,
};

type Rows = Vec<Vec<Value>>;

fn write_event(cas: &CasStore, path: &str, content: &[u8]) -> WorkspaceEvent {
    let hash = cas.put_bytes(content).unwrap().hash;
    let state = FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: content.len() as u64,
        mode: 0o644,
        content_hash: Some(hash),
    };
    event(
        OpKind::Create,
        RelPath::new(path).unwrap(),
        FileState::default(),
        state,
    )
}

struct Ws {
    _dir: tempfile::TempDir,
    state: PathBuf,
    cas: CasStore,
    files: u32,
}

impl Ws {
    fn v2(events: u32) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let mut ws = Self {
            _dir: dir,
            cas: CasStore::open(&state, CasConfig::default()).unwrap(),
            state,
            files: 0,
        };
        let mut journal = ws.open();
        ws.add(&mut journal, events);
        ws
    }

    fn v3(events: u32) -> Self {
        let ws = Self::v2(events);
        migrate_to_v3(&ws.state).unwrap();
        ws
    }

    fn open(&self) -> Journal {
        Journal::open(&self.state).unwrap().0
    }

    fn add(&mut self, journal: &mut Journal, n: u32) {
        for _ in 0..n {
            self.files += 1;
            let i = self.files;
            let ev = write_event(
                &self.cas,
                &format!("f{i}"),
                format!("content {i}").as_bytes(),
            );
            let receipt = journal.commit(vec![ev]).unwrap();
            assert_eq!(receipt.seqs, [u64::from(i)]);
        }
    }

    /// Every row of every table that event replay fills.
    fn history(&self) -> Vec<Rows> {
        let db = MetaDb::open_read_only(self.state.join("meta.db")).unwrap();
        ["events", "tree_entries", "branches"]
            .map(|t| rows(&db, t))
            .into()
    }

    fn segments(&self) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(v3_dir(&self.state))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with("seg-"))
            .collect();
        names.sort();
        names
    }

    fn remove_db(&self) {
        for name in ["meta.db", "meta.db-wal", "meta.db-shm"] {
            let _ = fs::remove_file(self.state.join(name));
        }
    }

    fn format(&self) -> FormatVersion {
        MetaDb::open_read_only(self.state.join("meta.db"))
            .unwrap()
            .format()
            .unwrap()
    }
}

fn rows(db: &MetaDb, table: &str) -> Rows {
    let mut stmt = db
        .conn()
        .prepare(&format!("SELECT * FROM {table} ORDER BY 1, 2"))
        .unwrap();
    let n = stmt.column_count();
    stmt.query_map([], |r| (0..n).map(|i| r.get(i)).collect())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn all_tables(state: &Path) -> Vec<(String, Rows)> {
    let db = MetaDb::open_read_only(state.join("meta.db")).unwrap();
    let mut stmt = db
        .conn()
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .unwrap();
    let names: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    names
        .into_iter()
        .map(|t| {
            let r = rows(&db, &t);
            (t, r)
        })
        .collect()
}

fn flip(path: &Path, at: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[at] ^= 0xff;
    fs::write(path, bytes).unwrap();
}

#[test]
fn round_trip_keeps_every_row() {
    let mut ws = Ws::v2(20);
    let before = all_tables(&ws.state);
    let report = migrate_to_v3(&ws.state).unwrap();
    assert_eq!((report.from, report.to, report.events), ("2", "3", 20));
    assert_eq!(ws.format(), FormatVersion::V3);
    assert!(v2_log_path(&ws.state).is_dir());
    assert_eq!(migrate_to_v3(&ws.state).unwrap().from, "3");
    assert_eq!(detect_wal_damage(&ws.state).unwrap(), None);

    migrate_to_v2(&ws.state).unwrap();
    assert_eq!(all_tables(&ws.state), before);
    assert!(!v3_dir(&ws.state).exists());
    assert_eq!(detect_wal_damage(&ws.state).unwrap(), None);
    let mut journal = ws.open();
    ws.add(&mut journal, 1);
    drop(journal);

    // Also after the log has been cut, and with a backup from the first time in the way.
    migrate_to_v3(&ws.state).unwrap();
    let mut journal = ws.open();
    ws.add(&mut journal, 5);
    journal.take_snapshot().unwrap().unwrap();
    ws.add(&mut journal, 5);
    drop(journal);
    let before = ws.history();
    migrate_to_v2(&ws.state).unwrap();
    assert_eq!(ws.history(), before);
    ws.remove_db();
    drop(ws.open());
    assert_eq!(ws.history()[0], before[0], "the v2 log holds all events");
}

#[test]
fn snapshot_cuts_the_log_and_meta_db_can_be_rebuilt() {
    let mut ws = Ws::v3(10);
    let mut journal = ws.open();
    ws.add(&mut journal, 10);
    let report = journal.take_snapshot().unwrap().unwrap();
    assert_eq!((report.cut_seq, report.removed_segments), (20, 1));
    assert_eq!(ws.segments(), [segment_name(2)]);
    ws.add(&mut journal, 3);
    drop(journal);
    let before = ws.history();

    ws.remove_db();
    drop(ws.open());
    assert_eq!(ws.history(), before);
    let db = MetaDb::open_read_only(ws.state.join("meta.db")).unwrap();
    let gaps = format!("{:?}", rows(&db, "readset_gaps"));
    assert!(gaps.contains("rebuilt_from_snapshot"), "{gaps}");
    drop(db);

    let mut journal = ws.open();
    ws.add(&mut journal, 2);
    assert_eq!(detect_wal_damage(&ws.state).unwrap(), None);
}

#[test]
fn a_writer_that_is_generations_behind_catches_up() {
    let mut ws = Ws::v3(1);
    let mut a = ws.open();
    let (mut b, _) = Journal::open_shared_writer(&ws.state).unwrap();
    for round in 0..4 {
        ws.add(&mut a, 1);
        ws.add(&mut b, 1);
        for _ in 0..=round {
            ws.add(&mut b, 1);
            b.take_snapshot().unwrap().unwrap();
        }
    }
    ws.add(&mut a, 1);
    // A generation without any event has the length that `a` remembers of its own.
    b.take_snapshot().unwrap().unwrap();
    a.take_snapshot().unwrap().unwrap();
    b.take_snapshot().unwrap().unwrap();
    ws.add(&mut a, 1);
    ws.add(&mut b, 1);
    drop((a, b));
    let before = ws.history();
    let txs = MetaDb::open_read_only(ws.state.join("meta.db"))
        .unwrap()
        .conn()
        .query_row("SELECT COUNT(DISTINCT tx_id) FROM events", [], |r| {
            r.get::<_, u32>(0)
        })
        .unwrap();
    assert_eq!(txs, ws.files, "no transaction id was used twice");
    ws.remove_db();
    drop(ws.open());
    assert_eq!(ws.history(), before);
}

#[test]
fn large_events_are_split_and_segments_rotate() {
    let mut ws = Ws::v3(1);
    let mut journal = ws.open();
    let mut ev = write_event(&ws.cas, "big", b"x");
    ev.meta.audit_reason = Some("r".repeat(40 << 20));
    journal.commit(vec![ev.clone()]).unwrap();
    ws.files += 1;
    // The segment is over its limit now, so this starts the next one.
    ws.add(&mut journal, 1);
    assert_eq!(ws.segments().len(), 2);
    drop(journal);
    assert_eq!(detect_wal_damage(&ws.state).unwrap(), None);

    let err = migrate_to_v2(&ws.state).unwrap_err().to_string();
    assert!(err.contains("event 2 is larger than 16 MiB"), "{err}");
    let before = ws.history();
    ws.remove_db();
    drop(ws.open());
    assert!(ws.history() == before, "rebuilt history differs");
}

#[test]
fn damage_is_found_and_repaired_from_meta_db() {
    for target in ["sealed", "current", "snapshot", "MANIFEST"] {
        let mut ws = Ws::v3(3);
        let mut journal = ws.open();
        ws.add(&mut journal, 3);
        // Leaves a sealed segment behind, as a crash right after the cut would.
        drop(journal.begin_snapshot().unwrap().unwrap());
        ws.add(&mut journal, 3);
        drop(journal);
        assert_eq!(ws.segments().len(), 2);
        let before = ws.history();
        let dir = v3_dir(&ws.state);
        let path = match target {
            "sealed" => dir.join(segment_name(1)),
            "current" => dir.join(segment_name(2)),
            "snapshot" => fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.extension().is_some_and(|e| e == "snap"))
                .unwrap(),
            _ => dir.join("MANIFEST"),
        };
        flip(&path, 200);
        assert!(detect_wal_damage(&ws.state).unwrap().is_some(), "{target}");
        let rep = rebuild_damaged_wal(&ws.state).unwrap();
        assert!(rep.rebuilt, "{target}: {rep:?}");
        assert_eq!(detect_wal_damage(&ws.state).unwrap(), None, "{target}");
        assert_eq!(ws.history(), before, "{target}");
        let mut journal = ws.open();
        ws.add(&mut journal, 2);
        journal.take_snapshot().unwrap().unwrap();
        drop(journal);
        ws.remove_db();
        drop(ws.open());
        assert_eq!(ws.history()[0].len(), 11, "{target}");
    }
}

#[test]
fn log_is_not_rebuilt_from_a_meta_db_that_lacks_events() {
    let mut ws = Ws::v3(3);
    let mut journal = ws.open();
    ws.add(&mut journal, 5);
    drop(journal);
    let db = MetaDb::open(ws.state.join("meta.db")).unwrap();
    db.conn()
        .execute("DELETE FROM events WHERE seq >= 7", [])
        .unwrap();
    drop(db);
    let seg = v3_dir(&ws.state).join(segment_name(1));
    flip(&seg, 200);
    let bytes = fs::read(&seg).unwrap();
    let rep = rebuild_damaged_wal(&ws.state).unwrap();
    assert!(!rep.rebuilt && !rep.gaps.is_empty(), "{rep:?}");
    assert_eq!(fs::read(&seg).unwrap(), bytes);
}

#[test]
fn damaged_meta_db_is_rebuilt_on_request() {
    let mut ws = Ws::v3(4);
    let mut journal = ws.open();
    ws.add(&mut journal, 4);
    drop(journal);
    let before = ws.history();
    assert_eq!(rebuild_damaged_meta_db(&ws.state).unwrap(), None);
    let db = MetaDb::open(ws.state.join("meta.db")).unwrap();
    db.conn()
        .execute("DELETE FROM events WHERE seq = 5", [])
        .unwrap();
    drop(db);
    let problem = rebuild_damaged_meta_db(&ws.state).unwrap().unwrap();
    assert!(problem.contains("seq 5..=5"), "{problem}");
    assert_eq!(ws.history(), before);
}

#[test]
fn migration_refuses_unclean_workspaces_without_changing_them() {
    let ws = Ws::v2(3);
    let refusal = |ws: &Ws| {
        let (db, log) = (
            all_tables(&ws.state),
            fs::read(v2_log_path(&ws.state)).unwrap(),
        );
        let err = migrate_to_v3(&ws.state).unwrap_err().to_string();
        assert_eq!(all_tables(&ws.state), db);
        assert_eq!(fs::read(v2_log_path(&ws.state)).unwrap(), log);
        assert!(!v3_dir(&ws.state).exists());
        err
    };
    let marker = ws.state.join("recovery").join("main.needs_sync");
    fs::create_dir_all(marker.parent().unwrap()).unwrap();
    fs::write(&marker, b"").unwrap();
    assert!(refusal(&ws).contains("branch 'main' was not unmounted cleanly"));
    fs::remove_file(&marker).unwrap();

    let journal = ws.open();
    assert!(migrate_to_v3(&ws.state).is_err(), "branch is locked");
    drop(journal);

    let hash = blake3::hash(b"content 2").to_hex().to_string();
    let object = ws.state.join("cas").join(&hash[..2]).join(&hash);
    let object = if object.exists() {
        object
    } else {
        ws.cas.object_path(&hash.parse().unwrap())
    };
    let content = fs::read(&object).unwrap();
    fs::remove_file(&object).unwrap();
    assert!(refusal(&ws).contains(&hash));
    fs::write(&object, content).unwrap();

    let mut log = OpenOptions::new()
        .append(true)
        .open(v2_log_path(&ws.state))
        .unwrap();
    log.write_all(b"EPO").unwrap();
    assert!(refusal(&ws).contains("unfinished end"));
    drop(ws.open());
    migrate_to_v3(&ws.state).unwrap();
}

#[test]
fn backup_brings_back_the_state_before_the_migration() {
    let mut ws = Ws::v2(5);
    let before = all_tables(&ws.state);
    let log = fs::read(v2_log_path(&ws.state)).unwrap();
    migrate_to_v3(&ws.state).unwrap();
    let mut journal = ws.open();
    ws.add(&mut journal, 5);
    drop(journal);
    let marker = ws.state.join("recovery").join("main.mounted");
    fs::write(&marker, b"").unwrap();
    assert!(restore_v2_backup(&ws.state).is_err());
    fs::remove_file(&marker).unwrap();

    restore_v2_backup(&ws.state).unwrap();
    assert_eq!(all_tables(&ws.state), before);
    assert_eq!(fs::read(v2_log_path(&ws.state)).unwrap(), log);
    ws.files = 5;
    let mut journal = ws.open();
    ws.add(&mut journal, 1);
    drop(journal);

    migrate_to_v3(&ws.state).unwrap();
    assert!(drop_v2_backup(&ws.state).unwrap());
    assert!(!drop_v2_backup(&ws.state).unwrap());
    assert!(restore_v2_backup(&ws.state).is_err());
    assert_eq!(ws.format(), FormatVersion::V3);
}

/// The commit point is passed, but an old program that had the log open still managed to commit.
#[test]
fn write_by_an_old_program_after_the_commit_point_undoes_the_migration() {
    let ws = Ws::v2(5);
    let before = ws.history();
    let log_path = v2_log_path(&ws.state);
    let log = fs::read(&log_path).unwrap();
    migrate_to_v3(&ws.state).unwrap();

    // Back to the moment after step 3.
    fs::remove_dir(&log_path).unwrap();
    fs::write(&log_path, &log).unwrap();
    let LogLayout::V3(mut m) = LogLayout::read(&ws.state).unwrap() else {
        panic!("not v3");
    };
    m.state = super::segment::ManifestState::Migrating;
    m.write(&ws.state).unwrap();

    let mut ev = write_event(&ws.cas, "late", b"late");
    let (mut writer, _) = WalWriter::open(&log_path).unwrap();
    let tx = writer.next_tx_id().unwrap();
    (ev.seq, ev.tx_id) = (6, tx);
    writer.append(FrameKind::Prepare, tx, &[]).unwrap();
    writer
        .append(FrameKind::Payload, tx, &encode_event(&ev).unwrap())
        .unwrap();
    writer.append(FrameKind::Commit, tx, &[]).unwrap();
    writer.sync().unwrap();
    drop(writer);

    drop(ws.open());
    assert_eq!(ws.format(), FormatVersion::V2);
    assert!(!v3_dir(&ws.state).exists());
    let after = ws.history();
    assert_eq!(after[0][..5], before[0][..]);
    assert_eq!(after[0].len(), 6, "the late event is kept");
    migrate_to_v3(&ws.state).unwrap();
    assert!(matches!(settle(&ws.state).unwrap(), LogLayout::V3(_)));
}

#[test]
fn branches_made_after_the_migration_are_moved_away_on_restore() {
    let ws = Ws::v3(2);
    let db_path = ws.state.join("meta.db");
    let branch = BranchId::new("late");
    let opts = crate::version::ForkOptions {
        new_branch: "late".into(),
        source_rev: "cp".into(),
        actor_id: None,
        session_id: None,
        tool: None,
        trust_level: None,
        evidence: None,
    };
    let lower = ws.state.parent().unwrap().join("lower");
    fs::create_dir_all(&lower).unwrap();
    for i in 1..=2 {
        fs::write(lower.join(format!("f{i}")), format!("content {i}")).unwrap();
    }
    let checkpoint = crate::version::CheckpointOptions {
        name: "cp".into(),
        ..Default::default()
    };
    crate::version::create_checkpoint(&ws.state, &BranchId::new("main"), &checkpoint).unwrap();
    crate::version::fork_branch(&ws.state, &lower, &BranchId::new("main"), &opts).unwrap();
    assert!(
        MetaDb::open_read_only(&db_path)
            .unwrap()
            .get_branch(&branch)
            .unwrap()
            .is_some()
    );
    let report = restore_v2_backup(&ws.state).unwrap();
    assert_eq!(report.moved_branches.len(), 1);
    assert!(!ws.state.join("forks").join("late").exists());
}
