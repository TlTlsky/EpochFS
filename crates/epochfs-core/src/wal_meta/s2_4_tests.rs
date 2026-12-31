//! v3 schema, event, and intent encodings (S2-4).

use rusqlite::params;

use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError};

use super::journal::{MergeIntent, PrepareIntent, RestoreIntent};
use super::sqlite::{FormatVersion, MetaDb};
use super::{Journal, decode_event};

fn is_upgrade_error<T: std::fmt::Debug>(res: Result<T, EpochError>) -> bool {
    let err = res.unwrap_err().to_string();
    err.contains("newer version of EpochFS; please upgrade")
}

/// Definition of every table and index, as SQLite stores it.
fn schema_dump(db: &MetaDb) -> Vec<(String, Option<String>)> {
    let mut stmt = db
        .conn()
        .prepare("SELECT name, sql FROM sqlite_master ORDER BY name")
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn schema_upgrade_reverses_exactly_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    let mut db = MetaDb::open(&path).unwrap();
    db.conn()
        .execute(
            "INSERT INTO readsets (session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns) VALUES ('s','main','a','00',1,2)",
            [],
        )
        .unwrap();
    let before = schema_dump(&db);
    assert_eq!(db.format().unwrap(), FormatVersion::V2);

    db.upgrade_schema_to_v3(77).unwrap();
    drop(db);
    let mut db = MetaDb::open(&path).unwrap();
    assert_eq!(db.format().unwrap(), FormatVersion::V3);
    let read: (i64, i64) = db
        .conn()
        .query_row("SELECT sources, first_read_ns FROM readsets", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(read, (0, 0));
    let gap: (String, i64, i64, String) = db
        .conn()
        .query_row(
            "SELECT branch_id, end_seq, end_ns, reason FROM readset_gaps",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(gap, ("main".into(), 0, 77, "before_migration".into()));

    db.downgrade_schema_to_v2().unwrap();
    assert_eq!(schema_dump(&db), before);
    drop(db);
    let db = MetaDb::open(&path).unwrap();
    assert_eq!(db.format().unwrap(), FormatVersion::V2);
    assert_eq!(schema_dump(&db), before);
}

#[test]
fn databases_of_other_versions_are_refused_before_any_change() {
    for (version, newer) in [("4", true), ("bogus", false)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.db");
        // Only `meta_kv` exists: opening must not add the other tables.
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE meta_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);")
            .unwrap();
        conn.execute(
            "INSERT INTO meta_kv VALUES ('schema_version', ?1)",
            params![version],
        )
        .unwrap();
        drop(conn);
        let bytes = std::fs::read(&path).unwrap();
        for res in [
            MetaDb::open(&path),
            MetaDb::open_read_only(&path),
            MetaDb::open_read_only_offline(&path),
        ] {
            let res = res.map(|_| ());
            assert!(res.is_err());
            assert_eq!(is_upgrade_error(res), newer);
        }
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}

fn restore_intent() -> RestoreIntent {
    RestoreIntent {
        branch_id: BranchId::new("b"),
        target_rev: "cp".into(),
        target_seq: 4,
        paths: Vec::new(),
    }
}

#[test]
fn prepare_intents_keep_the_v2_bytes_and_are_tagged_in_v3() {
    let merge = PrepareIntent::Merge(MergeIntent {
        merge_id: "m".into(),
        branch_id: BranchId::new("b"),
        source_branch: BranchId::new("side"),
        source_seq: 2,
        target_seq: 3,
        result_root: ContentHash::of(b"x"),
    });
    let restore = PrepareIntent::Restore(restore_intent());
    let resolve = PrepareIntent::ConflictResolve(restore_intent());

    let old = serde_json::to_vec(&restore_intent()).unwrap();
    for intent in [&restore, &resolve] {
        assert_eq!(intent.encode(FormatVersion::V2).unwrap(), old);
    }
    assert_eq!(PrepareIntent::decode(&old).unwrap(), Some(restore.clone()));
    assert!(merge.encode(FormatVersion::V2).is_err());

    for intent in [restore, resolve, merge] {
        let bytes = intent.encode(FormatVersion::V3).unwrap();
        assert_eq!(intent.branch_id().as_str(), "b");
        assert_eq!(PrepareIntent::decode(&bytes).unwrap(), Some(intent));
    }
    assert!(is_upgrade_error(PrepareIntent::decode(
        br#"{"kind":"rebase","branch_id":"b"}"#
    )));
    assert_eq!(PrepareIntent::decode(b"not json").unwrap(), None);
}

#[test]
fn events_from_a_newer_version_ask_for_an_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let (mut journal, _) = Journal::open(dir.path()).unwrap();
    let mut ev = super::s2_1_tests::merge_event();
    assert!(
        journal.commit(vec![ev.clone()]).is_err(),
        "a v2 workspace must not accept a merge event"
    );
    assert_eq!(journal.next_seq(), 1);

    ev.timestamp_ns = fsutil::now_unix_ns();
    let mut json = serde_json::to_value(&ev).unwrap();
    assert_eq!(decode_event(json.to_string().as_bytes()).unwrap(), ev);
    json["meta"]["merge"]["version"] = 2.into();
    assert!(is_upgrade_error(decode_event(json.to_string().as_bytes())));
    json["op"] = "Rebase".into();
    assert!(is_upgrade_error(decode_event(json.to_string().as_bytes())));
    assert!(!is_upgrade_error(decode_event(b"{\"op\":\"Write\"}")));
}
