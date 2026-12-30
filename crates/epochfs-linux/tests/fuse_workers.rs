//! Functional and concurrency tests for opt-in bounded FUSE multi-thread offload (`B-2`:
//! `MountConfig` / `EPOCHFS_FUSE_WORKERS`) vs default single-threaded `session.run()`.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{ActorId, BranchId, ContentHash, SessionId};
use epochfs_core::wal_meta::{Journal, MetaDb, check_offline_read_only};
use epochfs_linux::fuse_fs::InterceptConfig;
use epochfs_linux::mount::{
    DaemonRequest, DaemonResponse, MAX_FUSE_WORKERS, MountConfig, TtlPolicy, build_multiview_probe,
    parse_fuse_workers_env, run_mount_multiview_with_config, send_daemon_request, unmount,
};
use tempfile::TempDir;

fn fuse_available() -> bool {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
        .is_ok()
        && Command::new("fusermount3")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
}

struct MountEnv {
    root: TempDir,
    lower: PathBuf,
    mnt: PathBuf,
    state_dir: PathBuf,
    daemon: Option<thread::JoinHandle<epochfs_core::model::Result<()>>>,
}

impl MountEnv {
    fn start(seed: &[(&str, &[u8])], mount_cfg: MountConfig) -> Self {
        let root = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let lower = root.path().join("lower");
        let mnt = root.path().join("mnt");
        let state_dir = root.path().join("state");
        let runtime_dir = root.path().join("runtime");
        let ready = root.path().join("ready");
        for d in [&lower, &mnt, &state_dir, &runtime_dir] {
            fs::create_dir_all(d).unwrap();
        }
        for (rel, bytes) in seed {
            let p = lower.join(rel);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            fs::write(&p, bytes).unwrap();
        }
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let router = PathRouter::load(&lower).unwrap();
        journal
            .ensure_baseline_seeded(&lower, &cas, &router, &BranchId::new("main"))
            .unwrap();
        let (probe, callbacks) = build_multiview_probe(&mnt, Some(runtime_dir), None).unwrap();
        let (lower_bg, mnt_bg, state_bg, ready_bg) =
            (lower.clone(), mnt.clone(), state_dir.clone(), ready.clone());
        let daemon = thread::spawn(move || {
            run_mount_multiview_with_config(
                &lower_bg,
                &mnt_bg,
                "b2-ws",
                Some(&ready_bg),
                journal,
                cas,
                InterceptConfig {
                    state_dir: state_bg,
                    branch_id: BranchId::new("main"),
                    coalesce_window: Duration::from_millis(50),
                },
                probe,
                callbacks,
                mount_cfg,
            )
        });
        let start = Instant::now();
        while !ready.exists() {
            assert!(!daemon.is_finished(), "daemon exited before ready");
            assert!(start.elapsed() < Duration::from_secs(10), "mount timeout");
            thread::sleep(Duration::from_millis(10));
        }
        Self {
            lower: fs::canonicalize(&lower).unwrap(),
            mnt: fs::canonicalize(&mnt).unwrap(),
            state_dir: fs::canonicalize(&state_dir).unwrap(),
            root,
            daemon: Some(daemon),
        }
    }

    fn create_view(&self, id: &str) -> PathBuf {
        let resp = send_daemon_request(
            &self.state_dir,
            &DaemonRequest::CreateView {
                view_id: Some(id.to_string()),
                mountpoint: self.root.path().join(format!("mnt_{id}")),
                actor_id: ActorId::new(format!("agent:{id}")),
                session_id: SessionId::new(format!("{id}-s")),
            },
        )
        .unwrap();
        match resp {
            DaemonResponse::ViewCreated { view } => view.mountpoint,
            other => panic!("CreateView failed: {other:?}"),
        }
    }

    fn stop(&mut self) {
        if let Some(d) = self.daemon.take() {
            unmount(&self.mnt).unwrap();
            d.join().unwrap().unwrap();
        }
    }
}

impl Drop for MountEnv {
    fn drop(&mut self) {
        if let Some(d) = self.daemon.take() {
            let _ = unmount(&self.mnt);
            let _ = d.join();
        }
    }
}

#[test]
fn mount_config_defaults_to_single_threaded_and_parses_env_bounds() {
    assert_eq!(MountConfig::default().fuse_workers, 1);
    assert_eq!(parse_fuse_workers_env(None), 1);
    assert_eq!(parse_fuse_workers_env(Some("")), 1);
    assert_eq!(parse_fuse_workers_env(Some("0")), 1);
    assert_eq!(parse_fuse_workers_env(Some("1")), 1);
    assert_eq!(parse_fuse_workers_env(Some("invalid")), 1);
    assert_eq!(parse_fuse_workers_env(Some("4")), 4);
    assert_eq!(parse_fuse_workers_env(Some("9999")), MAX_FUSE_WORKERS);

    assert_eq!(MountConfig::default().with_fuse_workers(0).fuse_workers, 1);
    assert_eq!(MountConfig::default().with_fuse_workers(4).fuse_workers, 4);
    assert_eq!(
        MountConfig::default().with_fuse_workers(999).fuse_workers,
        MAX_FUSE_WORKERS
    );
}

#[test]
fn pooled_fuse_workers_handle_concurrent_read_write_fsync_and_metadata_load() {
    if !fuse_available() {
        return;
    }

    let seed_blob: Vec<u8> = (0..512 * 1024u32).map(|i| ((i * 19) % 251) as u8).collect();
    let seed_hash = ContentHash::of(&seed_blob);

    for workers in [1usize, 4usize] {
        let cfg = MountConfig::default()
            .with_fuse_workers(workers)
            .with_cache(Duration::ZERO, TtlPolicy::Fixed);
        let mut env = MountEnv::start(
            &[
                ("seed/a.bin", &seed_blob),
                ("seed/b.bin", &seed_blob),
                ("meta/m0.txt", b"m0"),
                ("meta/m1.txt", b"m1"),
            ],
            cfg,
        );
        let view = env.create_view("pool-v1");
        let barrier = Arc::new(Barrier::new(6));
        let mut threads = Vec::new();

        // 2 writer threads doing multi-chunk writes + explicit fsync.
        for w in 0..2usize {
            let mnt = view.clone();
            let b = Arc::clone(&barrier);
            threads.push(thread::spawn(move || {
                b.wait();
                let payload = vec![b'A' + w as u8; 256 * 1024];
                for iter in 0..6u32 {
                    let p = mnt.join(format!("w_{w}_{iter}.bin"));
                    let mut f = OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(&p)
                        .unwrap();
                    f.write_all(&payload).unwrap();
                    f.sync_all().unwrap();
                    drop(f);
                    let mut back = Vec::new();
                    File::open(&p).unwrap().read_to_end(&mut back).unwrap();
                    assert_eq!(back.len(), payload.len());
                    assert_eq!(back[0], b'A' + w as u8);
                }
            }));
        }

        // 2 reader threads reading seeded files concurrently.
        for r in 0..2usize {
            let mnt = view.clone();
            let b = Arc::clone(&barrier);
            threads.push(thread::spawn(move || {
                b.wait();
                let target = if r == 0 { "seed/a.bin" } else { "seed/b.bin" };
                for _ in 0..12 {
                    let bytes = fs::read(mnt.join(target)).unwrap();
                    assert_eq!(ContentHash::of(&bytes), seed_hash);
                }
            }));
        }

        // 2 metadata threads hammering lookup / getattr / readdir / create+rename+unlink.
        for m in 0..2usize {
            let mnt = view.clone();
            let b = Arc::clone(&barrier);
            threads.push(thread::spawn(move || {
                b.wait();
                for iter in 0..25u32 {
                    assert_eq!(fs::metadata(mnt.join("meta/m0.txt")).unwrap().len(), 2);
                    assert_eq!(fs::metadata(mnt.join("meta/m1.txt")).unwrap().len(), 2);
                    assert!(fs::read_dir(mnt.join("meta")).unwrap().count() >= 2);
                    let tmp = mnt.join(format!("meta/tmp_{m}_{iter}.txt"));
                    let dst = mnt.join(format!("meta/dst_{m}_{iter}.txt"));
                    fs::write(&tmp, format!("m-{m}-{iter}")).unwrap();
                    fs::rename(&tmp, &dst).unwrap();
                    assert_eq!(fs::read_to_string(&dst).unwrap(), format!("m-{m}-{iter}"));
                    fs::remove_file(&dst).unwrap();
                }
            }));
        }

        for t in threads {
            t.join().unwrap();
        }

        env.stop();
        let fsck =
            check_offline_read_only(&env.state_dir, &env.lower, &BranchId::new("main"), true)
                .unwrap();
        assert!(fsck.ok, "workers={workers}: fsck failed: {fsck:?}");
        assert_eq!(
            fsck.lower_sync.drifted_paths, 0,
            "workers={workers}: drifted_paths != 0"
        );
        let db = MetaDb::open_read_only(env.state_dir.join("meta.db")).unwrap();
        let tree = db.list_tree_entries(&BranchId::new("main")).unwrap();
        for w in 0..2usize {
            for iter in 0..6u32 {
                let rel = format!("w_{w}_{iter}.bin");
                assert!(
                    tree.iter().any(|e| e.rel_path.as_str() == rel),
                    "workers={workers}: missing {rel} in tree_entries"
                );
            }
        }
    }
}
