//! S2-7: files above the large-file threshold in a v3 workspace are stored in chunks, so they can be
//! restored and forked; gc and purge respect chunks shared between files; killing the process at any
//! step of a chunked write loses nothing that was committed.

use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

use epochfs_core::cas::{CasConfig, CasStore, DEFAULT_LARGE_FILE_THRESHOLD};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::hash_file_blake3;
use epochfs_core::model::{BranchId, ContentHash, EpochError, OpKind, RelPath, UnstoredReason};
use epochfs_core::security_gc::gc::{GcOptions, GcReport, run_gc};
use epochfs_core::security_gc::purge::{PurgeOptions, PurgeReport, run_purge};
use epochfs_core::version::{
    CheckpointOptions, ForkOptions, RestoreOptions, create_checkpoint, diff_revisions, fork_branch,
    restore_workspace,
};
use epochfs_core::wal_meta::{
    FsckReport, Journal, MetaDb, check_offline_read_only, open_and_recover_branch_for_mount,
    record_unstored_from_history,
};
use epochfs_core::workspace::write_workspace_json;
use tempfile::TempDir;

const MIB: usize = 1024 * 1024;
const CHILD_DIR: &str = "EPOCHFS_TEST_S2_7_DIR";

struct Ws {
    _tmp: Option<TempDir>,
    lower: PathBuf,
    state: PathBuf,
}

fn main_branch() -> BranchId {
    BranchId::new("main")
}

/// `mib` MiB in which every MiB differs from the others and from those of another `seed`.
fn big(seed: u8, mib: usize) -> Vec<u8> {
    let mut out = vec![seed; mib * MIB];
    for (i, block) in out.chunks_mut(MIB).enumerate() {
        block[..8].copy_from_slice(&(i as u64).to_le_bytes());
    }
    out
}

fn file_hash(path: &Path) -> ContentHash {
    hash_file_blake3(&fs::File::open(path).unwrap()).unwrap().0
}

impl Ws {
    fn at(root: &Path) -> Self {
        Self {
            _tmp: None,
            lower: root.join("lower"),
            state: root.join("state"),
        }
    }

    fn new(v3: bool, files: &[(&str, &[u8])]) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mut ws = Self::at(tmp.path());
        ws._tmp = Some(tmp);
        fs::create_dir_all(&ws.lower).unwrap();
        write_workspace_json(&ws.state, "s2-7", &ws.lower).unwrap();
        drop(Journal::open(&ws.state).unwrap());
        if v3 {
            ws.upgrade();
        }
        for (name, data) in files {
            ws.put(name, data);
        }
        let router = PathRouter::load(&ws.lower).unwrap();
        let (mut journal, _) = Journal::open(&ws.state).unwrap();
        journal
            .ensure_baseline_seeded(&ws.lower, &ws.cas(), &router, &main_branch())
            .unwrap();
        ws
    }

    fn upgrade(&self) {
        let mut db = MetaDb::open(self.state.join("meta.db")).unwrap();
        db.upgrade_schema_to_v3(0).unwrap();
        // What the migration has to do in its commit transaction.
        let tx = db.conn().unchecked_transaction().unwrap();
        record_unstored_from_history(&tx, &self.cas()).unwrap();
        tx.commit().unwrap();
    }

    fn put(&self, name: &str, data: &[u8]) {
        let path = self.lower.join(name);
        let _ = fs::remove_file(&path);
        fs::write(path, data).unwrap();
    }

    fn cas(&self) -> CasStore {
        CasStore::open(&self.state, CasConfig::default()).unwrap()
    }

    fn db(&self) -> MetaDb {
        MetaDb::open_read_only(self.state.join("meta.db")).unwrap()
    }

    /// Opens the workspace like a mount does, which commits what changed in `lower` meanwhile.
    fn try_settle(&self) -> Result<FsckReport, EpochError> {
        let router = PathRouter::load(&self.lower)?;
        open_and_recover_branch_for_mount(
            &self.state,
            &self.lower,
            &main_branch(),
            &self.cas(),
            &router,
        )
        .map(|(_, _, report)| report)
    }

    fn settle(&self) -> FsckReport {
        let report = self.try_settle().unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        report
    }

    fn checkpoint(&self, name: &str) {
        let opts = CheckpointOptions {
            name: name.into(),
            ..CheckpointOptions::default()
        };
        create_checkpoint(&self.state, &main_branch(), &opts).unwrap();
    }

    fn restore(&self, rev: &str) -> Result<(), EpochError> {
        let opts = RestoreOptions {
            rev: rev.into(),
            ..RestoreOptions::default()
        };
        restore_workspace(&self.state, &self.lower, &main_branch(), &opts).map(drop)
    }

    fn fork(&self, name: &str, rev: &str) -> Result<PathBuf, EpochError> {
        let opts = ForkOptions {
            new_branch: name.into(),
            source_rev: rev.into(),
            actor_id: None,
            session_id: None,
            tool: None,
            trust_level: None,
            evidence: None,
        };
        fork_branch(&self.state, &self.lower, &main_branch(), &opts)?;
        Ok(self.state.join("forks").join(name))
    }

    fn gc(&self, keep_events: Option<u64>) -> GcReport {
        let opts = GcOptions {
            grace_secs: 0,
            keep_events,
            ..GcOptions::default()
        };
        run_gc(&self.state, &opts).unwrap()
    }

    fn purge(&self, path: &str) -> Result<PurgeReport, EpochError> {
        let opts = PurgeOptions {
            path: RelPath::new(path).unwrap(),
            dry_run: false,
            actor_id: None,
            session_id: None,
            tool: None,
        };
        run_purge(&self.state, &self.lower, &opts)
    }

    fn fsck(&self, verify_content: bool) -> FsckReport {
        check_offline_read_only(&self.state, &self.lower, &main_branch(), verify_content).unwrap()
    }

    /// Names of all files in the shard directories of the CAS.
    fn cas_files(&self) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for shard in fs::read_dir(self.state.join("cas")).unwrap() {
            let shard = shard.unwrap();
            if shard.file_name() == "tmp" {
                continue;
            }
            for entry in fs::read_dir(shard.path()).unwrap() {
                out.insert(entry.unwrap().file_name().into_string().unwrap());
            }
        }
        out
    }

    fn cas_file(&self, name: &str) -> PathBuf {
        self.state.join("cas").join(&name[..2]).join(name)
    }

    fn manifest_of(&self, data: &[u8]) -> PathBuf {
        self.cas_file(&format!("{}.chunks", ContentHash::of(data).to_hex()))
    }
}

fn overwrite(path: &Path, bytes: &[u8]) {
    fs::remove_file(path).unwrap();
    fs::write(path, bytes).unwrap();
}

#[test]
fn file_of_200_mib_can_be_restored_and_forked() {
    let old = big(1, 200);
    let ws = Ws::new(true, &[("db", &old), ("small", b"s")]);
    ws.checkpoint("before");
    let baseline = ws.cas_files();

    // One changed byte and one appended line.
    let mut new = old.clone();
    new[100 * MIB + 5] ^= 1;
    new.extend_from_slice(b"one more line\n");
    ws.put("db", &new);
    ws.settle();
    let added: Vec<String> = ws.cas_files().difference(&baseline).cloned().collect();
    assert_eq!(added.len(), 3, "two chunks and a manifest: {added:?}");

    // The source directory holds the new version, so the fork must come from the chunks.
    let kid = ws.fork("kid", "before").unwrap();
    assert_eq!(file_hash(&kid.join("db")), ContentHash::of(&old));
    let head = ws.fork("head", "main@head").unwrap();
    assert_eq!(file_hash(&head.join("db")), ContentHash::of(&new));

    ws.restore("before").unwrap();
    assert_eq!(file_hash(&ws.lower.join("db")), ContentHash::of(&old));
    let report = ws.fsck(true);
    assert!(report.ok, "{:?} {:?}", report.errors, report.warnings);
}

#[test]
fn deleted_large_file_comes_back_and_diff_does_not_load_it() {
    let data = big(2, 65);
    let ws = Ws::new(true, &[("db", &data), ("keep", b"k")]);
    ws.checkpoint("c");
    fs::remove_file(ws.lower.join("db")).unwrap();
    ws.settle();
    let diff = diff_revisions(&ws.state, &ws.lower, &main_branch(), "main@head", "c", &[]).unwrap();
    assert!(diff.files[0].is_binary && diff.unified_text.len() < 1000);
    ws.restore("c").unwrap();
    assert_eq!(file_hash(&ws.lower.join("db")), ContentHash::of(&data));
}

#[test]
fn v2_workspace_keeps_its_behaviour() {
    let old = big(3, 65);
    let ws = Ws::new(false, &[("db", &old)]);
    ws.checkpoint("c");
    ws.put("db", &big(4, 65));
    ws.settle();
    assert!(ws.cas_files().is_empty());
    let err = ws.restore("c").unwrap_err().to_string();
    assert!(
        err.contains("'db'") && err.contains("never stored"),
        "{err}"
    );
    assert!(ws.fsck(true).ok);
    let raw: String = ws
        .db()
        .conn()
        .query_row(
            "SELECT meta FROM events ORDER BY seq DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        !raw.contains("unstored"),
        "v2 events must not change: {raw}"
    );
}

#[test]
fn content_from_before_the_migration_is_not_reported_as_lost() {
    let (first, second) = (big(5, 65), big(6, 65));
    let ws = Ws::new(false, &[("db", &first)]);
    ws.checkpoint("c");
    ws.put("db", &second);
    ws.settle();
    ws.upgrade();

    let report = ws.fsck(true);
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.cas.unstored_refs, 2);
    let err = ws.restore("c").unwrap_err().to_string();
    assert!(err.contains("never stored"), "{err}");
    // The next version is stored as usual.
    let third = big(7, 65);
    ws.put("db", &third);
    ws.settle();
    ws.checkpoint("d");
    ws.put("db", b"tiny");
    ws.settle();
    ws.restore("d").unwrap();
    assert_eq!(file_hash(&ws.lower.join("db")), ContentHash::of(&third));
}

#[test]
fn content_left_out_by_setting_is_told_apart_from_lost_content() {
    let (small, large) = (big(8, 65), big(9, 67));
    let ws = Ws::new(true, &[("a", b"a")]);
    MetaDb::open(ws.state.join("meta.db"))
        .unwrap()
        .set_large_file_limit(Some(66 * MIB as u64))
        .unwrap();
    ws.put("small", &small);
    ws.put("large", &large);
    ws.settle();
    ws.checkpoint("c");

    let events = ws.db().events_after(0, 100).unwrap();
    let reason = |name: &str| {
        let ev = events.iter().find(|e| e.rel_path.as_str() == name);
        ev.unwrap().meta.unstored
    };
    assert_eq!(reason("small"), None);
    assert_eq!(reason("large"), Some(UnstoredReason::SizeLimit));
    let report = ws.fsck(true);
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.cas.unstored_refs, 1);

    // Now the stored one really gets lost.
    fs::remove_file(ws.manifest_of(&small)).unwrap();
    let report = ws.fsck(false);
    assert_eq!(report.dangling_refs, 1, "{:?}", report.errors);
    ws.put("small", b"x");
    ws.put("large", b"x");
    let _ = ws.try_settle();
    let err = ws.restore("c").unwrap_err().to_string();
    assert!(
        err.contains("'large' (file is above the large-file limit")
            && err.contains("'small' (CAS object is missing"),
        "{err}"
    );
}

#[test]
fn gc_keeps_shared_chunks_and_deletes_the_rest() {
    let old = big(10, 65);
    let mut new = old.clone();
    new[9] ^= 1;
    let ws = Ws::new(true, &[("db", b"tiny")]);
    ws.put("db", &old);
    ws.settle();
    ws.put("db", &new);
    ws.settle();
    let before = ws.cas_files().len();
    assert_eq!(ws.gc(None).deleted_objects, 0, "history still needs both");

    let report = ws.gc(Some(0));
    // The changed chunk and the baseline content go, the 64 shared chunks stay.
    assert_eq!(
        (report.deleted_manifests, report.unreadable_manifests),
        (1, 0)
    );
    assert_eq!(ws.cas_files().len(), before - 3, "{report:?}");
    assert!(!ws.manifest_of(&old).exists());
    assert!(ws.cas().verify(&ContentHash::of(&new)).unwrap());
    assert!(ws.db().is_tombstoned(&ContentHash::of(&old)).unwrap());
    let fsck = ws.fsck(true);
    assert!(fsck.ok, "{:?}", fsck.errors);
}

#[test]
fn gc_deletes_nothing_while_a_manifest_is_unreadable() {
    let (keep, other) = (big(11, 65), big(12, 65));
    let ws = Ws::new(true, &[("keep", &keep), ("other", &other)]);
    ws.cas().put_bytes(b"orphan").unwrap();
    let manifest = ws.manifest_of(&other);
    let good = fs::read(&manifest).unwrap();
    overwrite(&manifest, &good[..good.len() - 1]);
    let before = ws.cas_files();
    let report = ws.gc(Some(0));
    assert_eq!(
        (report.deleted_objects, report.unreadable_manifests),
        (0, 1)
    );
    assert_eq!(ws.cas_files(), before);
    let fsck = ws.fsck(false);
    assert!(!fsck.ok && fsck.cas.hash_mismatches == 1, "{fsck:?}");

    overwrite(&manifest, &good);
    assert_eq!(ws.gc(Some(0)).deleted_objects, 1);
    assert!(ws.fsck(true).ok);
}

#[test]
fn purge_removes_chunks_no_other_file_uses() {
    let secret = big(13, 66);
    let mut other = secret[..65 * MIB].to_vec();
    other[9] ^= 1;
    let ws = Ws::new(true, &[("secret", &secret), ("other", &other)]);
    // Left behind by a crash: another version of the secret file that was never committed.
    let mut leftover = secret.clone();
    leftover.extend_from_slice(b"unfinished");
    ws.cas().put_bytes(&leftover).unwrap();
    fs::remove_file(ws.lower.join("secret")).unwrap();
    ws.settle();

    let report = ws.purge("secret").unwrap();
    // Chunks 1..=64 are shared with `other`; 0, 65 and the unfinished tail are not.
    assert_eq!((report.purged_chunks, report.shared_chunks_kept), (3, 64));
    assert!(!ws.manifest_of(&secret).exists() && !ws.manifest_of(&leftover).exists());
    for gone in [&secret[..MIB], &secret[65 * MIB..], b"unfinished"] {
        assert!(!ws.cas().contains(&ContentHash::of(gone)));
    }
    assert!(ws.cas().verify(&ContentHash::of(&other)).unwrap());
    assert_eq!(fs::read_dir(ws.cas().tmp_dir()).unwrap().count(), 0);
    let fsck = ws.fsck(true);
    assert!(fsck.ok, "{:?}", fsck.errors);
}

#[test]
fn purge_refuses_before_any_change_when_sharing_is_unknown() {
    let (secret, other) = (big(14, 65), big(15, 65));
    let ws = Ws::new(true, &[("secret", &secret), ("other", &other)]);
    fs::remove_file(ws.lower.join("secret")).unwrap();
    ws.settle();
    overwrite(&ws.manifest_of(&other), b"garbage");
    let before = ws.cas_files();
    let err = ws.purge("secret").unwrap_err().to_string();
    assert!(err.contains("nothing was changed"), "{err}");
    assert_eq!(ws.cas_files(), before);
}

#[test]
fn damaged_chunk_blocks_restore_but_not_opening() {
    let data = big(16, 65);
    let ws = Ws::new(true, &[("db", &data), ("a", b"1")]);
    ws.checkpoint("c");
    ws.put("db", b"tiny");
    ws.settle();
    let chunk = ws.cas_file(&ContentHash::of(&data[..MIB]).to_hex());
    overwrite(&chunk, &vec![0; MIB]);
    ws.put("a", b"2");
    ws.settle();
    let err = ws.restore("c").unwrap_err().to_string();
    assert!(err.contains("'db' (CAS object is damaged"), "{err}");
    assert_eq!(fs::read(ws.lower.join("a")).unwrap(), b"2");
    let err = ws.fork("kid", "c").unwrap_err().to_string();
    assert!(err.contains("'db'"), "{err}");
}

#[test]
fn crash_recovery_rolls_a_large_file_back_to_the_committed_version() {
    let (old, new) = (big(17, 65), big(18, 65));
    for damage in [false, true] {
        let ws = Ws::new(true, &[("db", &old), ("a", b"1")]);
        ws.put("db", &new);
        // As after a kill: the new version is on disk, its event is not in the log.
        fs::create_dir_all(ws.state.join("recovery")).unwrap();
        fs::write(ws.state.join("recovery/main.mounted"), b"").unwrap();
        if damage {
            fs::remove_file(ws.cas_file(&ContentHash::of(&old[..MIB]).to_hex())).unwrap();
        }
        let report = ws.try_settle().unwrap();
        let on_disk = file_hash(&ws.lower.join("db"));
        if damage {
            // Nothing to roll back to, so the newer content has to stay.
            assert!(report.errors.iter().any(|e| e.contains("large file")));
            assert_eq!(on_disk, ContentHash::of(&new));
        } else {
            assert!(report.errors.is_empty(), "{:?}", report.errors);
            assert_eq!(on_disk, ContentHash::of(&old));
        }
    }
}

/// Runs in a child process that is killed at a failpoint.
#[test]
fn child_that_stores_a_large_file() {
    let Some(root) = std::env::var_os(CHILD_DIR) else {
        return;
    };
    Ws::at(Path::new(&root)).settle();
}

#[test]
fn killed_at_any_step_of_a_chunked_write_loses_nothing_committed() {
    let old = big(19, 65);
    let mut new = old.clone();
    new[9] ^= 1;
    new[30 * MIB + 9] ^= 1;
    new.extend_from_slice(b"tail");
    let steps = [
        ("chunk_tmp_partial", 3),
        ("chunk_linked", 3),
        ("chunk_before_manifest", 1),
        ("chunk_manifest_partial", 1),
        ("chunk_after_manifest", 1),
        ("before_wal_commit", 1),
        ("after_wal_commit_before_sqlite", 1),
    ];
    for (name, hits) in steps {
        for hit in 1..=hits {
            let failpoint = format!("{name}@{hit}");
            let ws = Ws::new(true, &[("db", &old)]);
            ws.checkpoint("c");
            fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(ws.lower.join("db"))
                .unwrap()
                .write_all(&new)
                .unwrap();
            let status = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "child_that_stores_a_large_file", "--nocapture"])
                .env(CHILD_DIR, ws.lower.parent().unwrap())
                .env("EPOCHFS_FAILPOINT", &failpoint)
                .output()
                .unwrap()
                .status;
            assert!(!status.success(), "{failpoint} was not reached");

            // Whatever has a manifest is complete, and nothing committed is missing.
            let events = ws.db().events_after(0, 10).unwrap();
            let committed = events.iter().any(|e| e.op == OpKind::Write);
            let cas = ws.cas();
            assert!(cas.verify(&ContentHash::of(&old)).unwrap(), "{failpoint}");
            if ws.manifest_of(&new).exists() {
                assert!(cas.verify(&ContentHash::of(&new)).unwrap(), "{failpoint}");
            } else {
                assert!(!committed, "{failpoint}");
            }
            // Leftovers do not survive a gc, and what is committed does.
            ws.gc(None);
            assert!(cas.verify(&ContentHash::of(&old)).unwrap(), "{failpoint}");

            let report = ws.settle();
            // An unfinished commit of the offline edit either lets recovery record the edit again or
            // makes it go back to the committed version. The newer file is then in lost+found.
            let rolled_back = file_hash(&ws.lower.join("db")) == ContentHash::of(&old);
            assert!(!rolled_back || name == "before_wal_commit", "{failpoint}");
            let (db, files) = if rolled_back {
                let dir = report.lower_sync.lost_found_dir.unwrap();
                assert_eq!(
                    file_hash(&Path::new(&dir).join("lower/db")),
                    ContentHash::of(&new),
                    "{failpoint}"
                );
                (&old, 65 + 1)
            } else {
                // Two changed chunks and the tail, one more manifest.
                (&new, 65 + 1 + 3 + 1)
            };
            assert_eq!(
                file_hash(&ws.lower.join("db")),
                ContentHash::of(db),
                "{failpoint}"
            );
            assert_eq!(fs::read_dir(cas.tmp_dir()).unwrap().count(), 0);
            assert_eq!(ws.cas_files().len(), files, "{failpoint}");
            ws.restore("c").unwrap();
            assert_eq!(
                file_hash(&ws.lower.join("db")),
                ContentHash::of(&old),
                "{failpoint}"
            );
            let fsck = ws.fsck(false);
            assert!(fsck.ok, "{failpoint}: {:?}", fsck.errors);
        }
    }
    assert!(DEFAULT_LARGE_FILE_THRESHOLD < 65 * MIB as u64);
}
