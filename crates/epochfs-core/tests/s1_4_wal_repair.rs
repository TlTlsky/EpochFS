//! S1-4: damaged `wal.log` is reported at the first mount and rebuilt from complete metadata (N2);
//! changes made to the lower directory while unmounted are recorded, not silently reverted (N4).

use std::fs;
use std::path::{Path, PathBuf};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{
    ActorId, BranchId, EpochError, EventMeta, EvidenceSource, FileKind, FileState, InodeId, OpKind,
    RelPath, SessionId, ToolContext, TrustLevel, WorkspaceEvent,
};
use epochfs_core::wal_meta::{
    FrameKind, FsckMode, FsckReport, Journal, MetaDb, RecoveryOptions, RestoreIntent, TailState,
    WalWriter, check_offline_read_only_with_options, decode_event, detect_wal_damage, encode_event,
    open_and_recover_branch_for_mount, rebuild_damaged_wal, record_clean_unmount, scan,
    verify_online,
};
use tempfile::{TempDir, tempdir};

struct Ws {
    _tmp: TempDir,
    state: PathBuf,
    lower: PathBuf,
    main: BranchId,
}

impl Ws {
    /// Baseline of two files, then `files` committed one transaction each, then a clean unmount.
    fn sealed(files: &[&str]) -> Self {
        let tmp = tempdir().unwrap();
        let ws = Self {
            state: tmp.path().join("state"),
            lower: tmp.path().join("lower"),
            main: BranchId::new("main"),
            _tmp: tmp,
        };
        fs::create_dir_all(ws.lower.join("dir")).unwrap();
        fs::write(ws.lower.join("base.txt"), b"base").unwrap();
        fs::write(ws.lower.join("dir/nested.txt"), b"nested").unwrap();
        {
            let (mut journal, _) = Journal::open_for_branch(&ws.state, &ws.main).unwrap();
            let cas = ws.cas();
            journal
                .ensure_baseline_seeded(&ws.lower, &cas, &ws.router(), &ws.main)
                .unwrap();
            for name in files {
                fs::write(ws.lower.join(name), name.as_bytes()).unwrap();
                let hash = cas.put_file(&ws.lower.join(name)).unwrap().hash;
                let after = FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: name.len() as u64,
                    mode: mode(&ws.lower.join(name)),
                    content_hash: Some(hash),
                };
                journal.commit(vec![event(name, after)]).unwrap();
            }
        }
        ws.seal();
        ws
    }

    fn cas(&self) -> CasStore {
        CasStore::open(&self.state, CasConfig::default()).unwrap()
    }

    fn router(&self) -> PathRouter {
        PathRouter::load(&self.lower).unwrap()
    }

    fn seal(&self) {
        record_clean_unmount(&self.state, &self.lower, &self.main).unwrap();
    }

    fn mount(&self) -> Result<FsckReport, EpochError> {
        open_and_recover_branch_for_mount(
            &self.state,
            &self.lower,
            &self.main,
            &self.cas(),
            &self.router(),
        )
        .map(|(_, _, report)| report)
    }

    fn check(&self, incremental: bool) -> FsckReport {
        check_offline_read_only_with_options(
            &self.state,
            &self.lower,
            &self.main,
            &RecoveryOptions {
                mode: FsckMode::OfflineCheck,
                verify_content: false,
                incremental,
            },
        )
        .unwrap()
    }

    fn wal(&self) -> PathBuf {
        self.state.join("wal/wal.log")
    }

    fn seal_path(&self) -> PathBuf {
        self.state.join("recovery/main.clean_unmount.json")
    }

    fn events(&self) -> Vec<WorkspaceEvent> {
        MetaDb::open_read_only(self.state.join("meta.db"))
            .unwrap()
            .events_after(0, 10_000)
            .unwrap()
    }

    fn backups(&self) -> usize {
        fs::read_dir(self.state.join("recovery"))
            .unwrap()
            .filter(|e| {
                let name = e.as_ref().unwrap().file_name();
                name.to_str().unwrap().starts_with("wal-backup-")
            })
            .count()
    }

    fn sql(&self, sql: &str) {
        let conn = rusqlite::Connection::open(self.state.join("meta.db")).unwrap();
        conn.execute_batch(sql).unwrap();
    }
}

fn event(path: &str, after: FileState) -> WorkspaceEvent {
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: 1,
        actor_id: ActorId::new("agent:a"),
        session_id: SessionId::new("s"),
        tool: ToolContext {
            tool_name: "t".into(),
            pid: 7,
            ppid: 6,
            exe_basename: "t".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: OpKind::Create,
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new(path).unwrap(),
        dst_path: None,
        inode_id: InodeId(1),
        before_state: FileState::default(),
        after_state: after,
        meta: EventMeta::default(),
    }
}

#[cfg(unix)]
fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

#[cfg(not(unix))]
fn mode(_path: &Path) -> u32 {
    0o644
}

fn flip(path: &Path, at: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[at] = !bytes[at];
    fs::write(path, bytes).unwrap();
}

/// Offset of the first payload containing `needle`.
fn find(path: &Path, needle: &str) -> usize {
    fs::read(path)
        .unwrap()
        .windows(needle.len())
        .position(|w| w == needle.as_bytes())
        .unwrap()
}

/// `(offset, end)` of every frame.
fn frames(path: &Path) -> Vec<(usize, usize)> {
    let mut at = 0;
    scan(path)
        .unwrap()
        .frames
        .iter()
        .map(|f| {
            let start = at;
            at += 32 + f.payload.len();
            (start, at)
        })
        .collect()
}

fn wal_events(path: &Path) -> Vec<WorkspaceEvent> {
    let rep = scan(path).unwrap();
    assert_eq!(rep.tail, TailState::Clean);
    rep.committed_tx_payloads()
        .iter()
        .flat_map(|(_, payloads)| payloads.iter().map(|p| decode_event(p).unwrap()))
        .collect()
}

#[test]
fn damage_in_any_sealed_frame_is_refused_at_first_mount_and_rebuilt_from_meta_db() {
    let ws = Ws::sealed(&["f1", "f2", "f3"]);
    let intact = fs::read(ws.wal()).unwrap();
    let seal = fs::read(ws.seal_path()).unwrap();
    let watermark = fs::read(ws.state.join("fsck_watermark.json")).unwrap();
    let before = ws.events();
    assert_eq!(detect_wal_damage(&ws.state).unwrap(), None);

    // Header and last byte of every frame. The last frame matters most: with nothing after it, a
    // plain scan takes it for a torn tail and would truncate a committed transaction.
    for (start, end) in frames(&ws.wal()) {
        for at in [start, end - 1] {
            fs::write(ws.wal(), &intact).unwrap();
            fs::write(ws.seal_path(), &seal).unwrap();
            fs::write(ws.state.join("fsck_watermark.json"), &watermark).unwrap();
            flip(&ws.wal(), at);
            let damaged = fs::read(ws.wal()).unwrap();

            for _ in 0..2 {
                let err = ws.mount().unwrap_err().to_string();
                assert!(
                    err.contains(&format!("WAL corrupt at offset {start}"))
                        && err.contains("epochfs fsck"),
                    "byte {at}: {err}"
                );
                assert_eq!(fs::read(ws.wal()).unwrap(), damaged, "byte {at}");
            }
            for incremental in [false, true] {
                let check = ws.check(incremental);
                assert!(!check.ok, "byte {at} incremental={incremental}");
            }

            let rep = rebuild_damaged_wal(&ws.state).unwrap();
            assert!(rep.rebuilt, "byte {at}: {:?}", rep.gaps);
            assert_eq!((rep.rebuilt_txs, rep.rebuilt_events), (3, 3));
            let backup = PathBuf::from(rep.backup_dir.unwrap());
            assert_eq!(fs::read(backup.join("wal.log")).unwrap(), damaged);
            assert_eq!(wal_events(&ws.wal()), before);
            assert_eq!(ws.events(), before);
            assert!(!rebuild_damaged_wal(&ws.state).unwrap().rebuilt);
            let mounted = ws.mount().unwrap();
            assert!(mounted.ok && mounted.warnings.is_empty(), "{mounted:?}");
        }
    }
}

#[test]
fn shortened_or_missing_sealed_wal_is_damage_but_torn_append_after_the_seal_is_not() {
    let ws = Ws::sealed(&["f1", "f2"]);
    let intact = fs::read(ws.wal()).unwrap();
    let last_start = frames(&ws.wal()).last().unwrap().0;

    // An unfinished append after the sealed part is still repaired by truncation.
    let mut torn = intact.clone();
    torn.extend_from_slice(b"EPWL\x01");
    fs::write(ws.wal(), &torn).unwrap();
    assert_eq!(detect_wal_damage(&ws.state).unwrap(), None);
    assert!(ws.mount().unwrap().ok);
    assert_eq!(fs::read(ws.wal()).unwrap(), intact);
    ws.seal();

    fs::write(ws.wal(), &intact[..last_start]).unwrap();
    assert!(ws.mount().is_err());
    assert_eq!(fs::read(ws.wal()).unwrap().len(), last_start);
    assert!(rebuild_damaged_wal(&ws.state).unwrap().rebuilt);
    assert!(ws.mount().unwrap().ok);
    ws.seal();

    fs::remove_file(ws.wal()).unwrap();
    assert!(ws.mount().is_err());
    assert!(!ws.wal().exists(), "a refused mount must not create a log");
    assert!(rebuild_damaged_wal(&ws.state).unwrap().rebuilt);
    assert_eq!(wal_events(&ws.wal()), ws.events());
}

#[test]
fn incomplete_metadata_refuses_the_rebuild_and_lists_the_gaps() {
    let refused = |ws: &Ws, expected: &str| {
        let wal = fs::read(ws.wal()).unwrap();
        let rep = rebuild_damaged_wal(&ws.state).unwrap();
        assert!(!rep.rebuilt && rep.damage.is_some());
        assert!(
            rep.gaps.iter().any(|g| g.contains(expected)),
            "expected '{expected}' in {:?}",
            rep.gaps
        );
        assert_eq!(fs::read(ws.wal()).unwrap(), wal, "log must stay as it was");
        assert_eq!(ws.backups(), 0);
        assert!(!ws.state.join("wal/wal.log.rebuild").exists());
    };

    let ws = Ws::sealed(&["f1", "f2", "f3"]);
    flip(&ws.wal(), find(&ws.wal(), "f1"));
    ws.sql("DELETE FROM events WHERE seq = 2");
    refused(&ws, "no events for seq 2..=2");

    // A lost baseline entry: no event mentions it, only the sealed tree root does.
    let ws = Ws::sealed(&["f1", "f2"]);
    flip(&ws.wal(), find(&ws.wal(), "f1"));
    ws.sql("DELETE FROM tree_entries WHERE rel_path = 'base.txt'");
    refused(&ws, "file tree of branch 'main'");

    let ws = Ws::sealed(&["f1", "f2"]);
    flip(&ws.wal(), find(&ws.wal(), "f1"));
    for name in ["meta.db", "meta.db-wal", "meta.db-shm"] {
        let _ = fs::remove_file(ws.state.join(name));
    }
    refused(&ws, "meta.db cannot be opened");

    // A commit that reached the log but not meta.db.
    let ws = Ws::sealed(&["f1", "f2"]);
    {
        let (mut wal, _) = WalWriter::open(ws.wal()).unwrap();
        let mut ev = event("late", FileState::default());
        (ev.seq, ev.tx_id) = (3, 3);
        wal.append_tx(&[encode_event(&ev).unwrap()]).unwrap();
    }
    flip(&ws.wal(), find(&ws.wal(), "f1"));
    refused(&ws, "transaction 3 is committed in wal.log");

    // Same commit, but now it is the unreadable part: nothing proves what was in there.
    let ws = Ws::sealed(&["f1", "f2"]);
    {
        let (mut wal, _) = WalWriter::open(ws.wal()).unwrap();
        let mut ev = event("late", FileState::default());
        (ev.seq, ev.tx_id) = (3, 3);
        wal.append_tx(&[encode_event(&ev).unwrap()]).unwrap();
    }
    let (commit_start, _) = *frames(&ws.wal()).last().unwrap();
    flip(&ws.wal(), find(&ws.wal(), "late"));
    let mut bytes = fs::read(ws.wal()).unwrap();
    bytes[commit_start] = 0;
    fs::write(ws.wal(), bytes).unwrap();
    refused(&ws, "may hold transactions newer than meta.db");
}

#[test]
fn rebuild_keeps_an_unfinished_restore_and_waits_for_mounted_branches() {
    let ws = Ws::sealed(&["f1", "f2"]);
    let intent = RestoreIntent {
        branch_id: ws.main.clone(),
        target_rev: "main@1".into(),
        target_seq: 1,
        paths: Vec::new(),
    };
    {
        let (mut wal, _) = WalWriter::open(ws.wal()).unwrap();
        let tx = wal.next_tx_id().unwrap();
        wal.append(
            FrameKind::Prepare,
            tx,
            &serde_json::to_vec(&intent).unwrap(),
        )
        .unwrap();
        wal.sync().unwrap();
    }
    let holder = Journal::open_for_branch(&ws.state, &ws.main).unwrap();
    flip(&ws.wal(), find(&ws.wal(), "f1"));
    assert!(matches!(
        rebuild_damaged_wal(&ws.state),
        Err(EpochError::Conflict(_))
    ));
    drop(holder);

    assert!(rebuild_damaged_wal(&ws.state).unwrap().rebuilt);
    assert_eq!(scan(ws.wal()).unwrap().incomplete_txs, vec![3]);
    fs::write(ws.lower.join("f1"), b"half restored").unwrap();
    let rep = ws.mount().unwrap();
    assert_eq!(
        rep.lower_sync.reason.as_deref(),
        Some("interrupted_restore")
    );
    assert_eq!(fs::read(ws.lower.join("f1")).unwrap(), b"f1");
}

#[test]
fn online_verify_reports_damage_before_an_incremental_watermark() {
    let ws = Ws::sealed(&["f1", "f2"]);
    flip(&ws.wal(), find(&ws.wal(), "f1"));
    for incremental in [false, true] {
        let rep = verify_online(
            &ws.state,
            &ws.lower,
            &ws.main,
            &RecoveryOptions {
                mode: FsckMode::OnlineVerify,
                verify_content: false,
                incremental,
            },
        )
        .unwrap();
        assert_eq!(rep.incremental_used, incremental);
        assert!(!rep.ok);
        assert_eq!(rep.errors.len(), 1, "{:?}", rep.errors);
    }
}

#[cfg(unix)]
#[test]
fn offline_changes_of_every_kind_are_reported_recorded_and_survive_a_crash() {
    let ws = Ws::sealed(&["edit", "gone", "mode", "to_dir"]);
    fs::write(ws.lower.join("edit"), b"EDIT").unwrap(); // same length, in place
    fs::remove_file(ws.lower.join("gone")).unwrap();
    let mut perm = fs::metadata(ws.lower.join("mode")).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o755);
    fs::set_permissions(ws.lower.join("mode"), perm).unwrap();
    fs::remove_file(ws.lower.join("to_dir")).unwrap();
    fs::create_dir(ws.lower.join("to_dir")).unwrap();
    fs::write(ws.lower.join("to_dir/new"), b"new").unwrap();
    fs::remove_dir_all(ws.lower.join("dir")).unwrap();
    std::os::unix::fs::symlink("edit", ws.lower.join("link")).unwrap();

    let check = ws.check(false);
    assert!(!check.ok && check.errors.is_empty());

    let rep = ws.mount().unwrap();
    assert!(rep.ok, "{rep:?}");
    assert_eq!(rep.warnings.len(), 1, "{:?}", rep.warnings);
    let mut got: Vec<_> = ws
        .events()
        .into_iter()
        .skip(4)
        .map(|e| {
            assert_eq!(e.actor_id.as_str(), "unknown:offline");
            assert!(rep.warnings[0].contains(e.rel_path.as_str()));
            (e.op, e.rel_path.as_str().to_string())
        })
        .collect();
    got.sort_by(|a, b| {
        a.1.cmp(&b.1)
            .then_with(|| format!("{:?}", a.0).cmp(&format!("{:?}", b.0)))
    });
    let want = [
        (OpKind::Rmdir, "dir"),
        (OpKind::Unlink, "dir/nested.txt"),
        (OpKind::Write, "edit"),
        (OpKind::Unlink, "gone"),
        (OpKind::Symlink, "link"),
        (OpKind::Chmod, "mode"),
        (OpKind::Mkdir, "to_dir"),
        (OpKind::Unlink, "to_dir"),
        (OpKind::Create, "to_dir/new"),
    ];
    assert_eq!(got, want.map(|(op, p)| (op, p.to_string())));
    assert!(ws.check(false).ok);

    // Crash: only what was not committed is reverted.
    epochfs_core::wal_meta::mark_mounted(&ws.state, &ws.main).unwrap();
    fs::write(ws.lower.join("base.txt"), b"uncommitted").unwrap();
    let events = ws.events().len();
    let rep = ws.mount().unwrap();
    assert_eq!(rep.lower_sync.reverted_paths, 1);
    assert_eq!(
        ws.events().len(),
        events + 1,
        "one RecoverySync, no offline change"
    );
    assert_eq!(fs::read(ws.lower.join("base.txt")).unwrap(), b"base");
    assert_eq!(fs::read(ws.lower.join("edit")).unwrap(), b"EDIT");
    assert!(!ws.lower.join("gone").exists());

    ws.seal();
    let rep = ws.mount().unwrap();
    assert!(rep.incremental_used && rep.warnings.is_empty(), "{rep:?}");
}

#[test]
fn fast_mount_needs_unchanged_files_and_accepts_seals_of_older_versions() {
    let ws = Ws::sealed(&["f1"]);
    assert!(ws.mount().unwrap().incremental_used);

    // An in-place edit of a nested file changes no directory timestamp.
    fs::write(ws.lower.join("dir/nested.txt"), b"NESTED").unwrap();
    let rep = ws.mount().unwrap();
    assert!(!rep.incremental_used);
    assert!(rep.warnings[0].contains("dir/nested.txt"));

    ws.seal();
    let mut seal: serde_json::Value =
        serde_json::from_slice(&fs::read(ws.seal_path()).unwrap()).unwrap();
    seal.as_object_mut()
        .unwrap()
        .remove("tracked_stat_root")
        .unwrap();
    fs::write(ws.seal_path(), serde_json::to_vec(&seal).unwrap()).unwrap();
    let rep = ws.mount().unwrap();
    assert!(rep.ok && !rep.incremental_used);
}

#[test]
fn empty_lower_directory_is_not_recorded_as_a_mass_deletion() {
    let ws = Ws::sealed(&["f1"]);
    fs::remove_dir_all(&ws.lower).unwrap();
    fs::create_dir(&ws.lower).unwrap();
    let rep = ws.mount().unwrap();
    assert!(!rep.ok);
    assert!(rep.warnings.iter().any(|w| w.contains("is empty")));
    assert_eq!(ws.events().len(), 1);
}
