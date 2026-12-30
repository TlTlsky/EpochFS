//! S2-7: files above 64 MiB written through a real mount of a v3 workspace are stored in chunks and
//! can be restored and forked, also after the daemon was killed while storing them.

#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use epochfs_core::hash_file_blake3;
use epochfs_core::model::ContentHash;
use epochfs_core::wal_meta::MetaDb;

const MIB: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(60);

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Ws {
    root: PathBuf,
    daemon: Option<Child>,
}

impl Ws {
    fn new(v3: bool) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/s2-7-tmp")
            .join(format!("{}-{id}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        for sub in ["lower", "mnt", "xdg", "run"] {
            fs::create_dir(root.join(sub)).unwrap();
        }
        let ws = Self { root, daemon: None };
        fs::write(ws.path("lower/a"), b"1").unwrap();
        ws.ok(&["init", "--lower", "lower", "--state-dir", "state"]);
        if v3 {
            MetaDb::open(ws.path("state/meta.db"))
                .unwrap()
                .upgrade_schema_to_v3(0)
                .unwrap();
        }
        ws
    }

    fn path(&self, sub: &str) -> PathBuf {
        self.root.join(sub)
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_epochfs"));
        cmd.args(args)
            .current_dir(&self.root)
            .env("XDG_STATE_HOME", self.path("xdg"))
            .env("EPOCHFS_RUNTIME_DIR", self.path("run"))
            .env("EPOCHFS_LANG", "en")
            .env_remove("EPOCHFS_FAILPOINT")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR");
        cmd
    }

    fn cli(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) {
        let out = self.cli(args);
        assert!(out.status.success(), "{args:?}: {out:?}");
    }

    fn mount(&mut self, failpoint: Option<&str>) {
        let _ = fs::remove_file(self.path("ready"));
        let mut cmd = self.cmd(&["mount", "--lower", "lower", "--state-dir", "state"]);
        if let Some(failpoint) = failpoint {
            cmd.env("EPOCHFS_FAILPOINT", failpoint);
        }
        let mut child = cmd
            .args(["--mountpoint", "mnt", "--ready-file", "ready"])
            .stdout(Stdio::null())
            .stderr(File::create(self.path("mount.log")).unwrap())
            .spawn()
            .unwrap();
        let start = Instant::now();
        while !fs::metadata(self.path("ready")).is_ok_and(|m| m.len() > 0) {
            assert!(
                child.try_wait().unwrap().is_none() && start.elapsed() < TIMEOUT,
                "mount failed: {}",
                fs::read_to_string(self.path("mount.log")).unwrap_or_default()
            );
            sleep(Duration::from_millis(5));
        }
        self.daemon = Some(child);
    }

    fn unmount(&mut self) {
        let start = Instant::now();
        loop {
            let out = self.cli(&["unmount", "--mountpoint", "mnt"]);
            if out.status.success() {
                break;
            }
            // The kernel reports the last close of a file asynchronously.
            assert!(start.elapsed() < TIMEOUT, "unmount failed: {out:?}");
            sleep(Duration::from_millis(20));
        }
        assert!(self.daemon.take().unwrap().wait().unwrap().success());
    }

    fn drop_dead_mount(&self) {
        let _ = Command::new("fusermount3")
            .arg("-uz")
            .arg(self.path("mnt"))
            .stderr(Stdio::null())
            .status();
    }

    fn wait_until_killed(&mut self) {
        let mut child = self.daemon.take().unwrap();
        let start = Instant::now();
        while child.try_wait().unwrap().is_none() {
            if start.elapsed() > TIMEOUT {
                self.daemon = Some(child);
                panic!("the failpoint was not reached");
            }
            sleep(Duration::from_millis(5));
        }
        self.drop_dead_mount();
    }

    fn cas_files(&self) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for dir in fs::read_dir(self.path("state/cas")).unwrap() {
            let dir = dir.unwrap();
            if dir.file_name() != "tmp" {
                for file in fs::read_dir(dir.path()).unwrap() {
                    out.insert(file.unwrap().file_name().into_string().unwrap());
                }
            }
        }
        out
    }

    fn checkpoint(&self, name: &str) {
        self.ok(&["checkpoint", "create", "--state-dir", "state", name]);
    }

    fn fsck(&self) {
        self.ok(&["fsck", "--state-dir", "state", "--verify-content"]);
    }
}

impl Drop for Ws {
    fn drop(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            let _ = child.kill();
            let _ = child.wait();
            self.drop_dead_mount();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn big(mib: usize) -> Vec<u8> {
    let mut out = vec![7; mib * MIB];
    for (i, block) in out.chunks_mut(MIB).enumerate() {
        block[..8].copy_from_slice(&(i as u64).to_le_bytes());
    }
    out
}

fn append(path: &Path, data: &[u8]) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(data).unwrap();
}

fn file_hash(path: &Path) -> ContentHash {
    hash_file_blake3(&File::open(path).unwrap()).unwrap().0
}

fn fuse_available() -> bool {
    let ok = File::open("/dev/fuse").is_ok()
        && Command::new("fusermount3")
            .arg("-V")
            .output()
            .is_ok_and(|o| o.status.success());
    if !ok {
        eprintln!("FUSE unavailable, test skipped");
    }
    ok
}

#[test]
fn file_of_200_mib_written_through_the_mount_can_be_restored_and_forked() {
    if !fuse_available() {
        return;
    }
    let mut data = big(200);
    let first = ContentHash::of(&data);
    let mut ws = Ws::new(true);
    ws.mount(None);
    fs::write(ws.path("mnt/log"), &data).unwrap();
    ws.checkpoint("one");
    let before = ws.cas_files();

    append(&ws.path("mnt/log"), b"one more line\n");
    data.extend_from_slice(b"one more line\n");
    let second = ContentHash::of(&data);
    ws.checkpoint("two");
    let after = ws.cas_files();
    // The new tail and the new manifest.
    assert_eq!(after.difference(&before).count(), 2);

    // Online, then offline.
    ws.ok(&["restore", "--state-dir", "state", "one"]);
    assert_eq!(file_hash(&ws.path("mnt/log")), first);
    ws.unmount();
    assert_eq!(file_hash(&ws.path("lower/log")), first);
    ws.ok(&["restore", "--state-dir", "state", "two"]);
    assert_eq!(file_hash(&ws.path("lower/log")), second);
    ws.ok(&["fork", "--state-dir", "state", "--name", "kid", "one"]);
    assert_eq!(file_hash(&ws.path("state/forks/kid/log")), first);
    ws.fsck();
}

#[test]
fn v2_workspace_still_keeps_only_the_hash() {
    if !fuse_available() {
        return;
    }
    let mut ws = Ws::new(false);
    ws.mount(None);
    fs::write(ws.path("mnt/log"), big(65)).unwrap();
    ws.checkpoint("one");
    append(&ws.path("mnt/log"), b"x");
    ws.unmount();
    assert!(ws.cas_files().len() < 5, "{:?}", ws.cas_files());
    assert!(
        !ws.cli(&["restore", "--state-dir", "state", "one"])
            .status
            .success()
    );
    ws.fsck();
}

#[test]
fn killing_the_daemon_while_it_stores_a_large_file_keeps_the_committed_version() {
    if !fuse_available() {
        return;
    }
    let old = big(65);
    let mut new = old.clone();
    new.extend_from_slice(b"tail");
    let (old_hash, new_hash) = (ContentHash::of(&old), ContentHash::of(&new));
    for (failpoint, sync) in [
        ("chunk_tmp_partial", false),
        ("chunk_linked", true),
        ("chunk_before_manifest", false),
        ("chunk_manifest_partial", true),
        ("chunk_after_manifest", false),
        ("before_wal_commit", true),
        ("after_wal_commit_before_sqlite", false),
    ] {
        let mut ws = Ws::new(true);
        ws.mount(None);
        fs::write(ws.path("mnt/log"), &old).unwrap();
        ws.checkpoint("one");
        ws.unmount();

        ws.mount(Some(failpoint));
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(ws.path("mnt/log"))
                .unwrap();
            file.write_all(b"tail").unwrap();
            if sync {
                assert!(file.sync_all().is_err(), "{failpoint}");
            }
        }
        ws.wait_until_killed();

        ws.mount(None);
        let committed = failpoint == "after_wal_commit_before_sqlite";
        let expected = if committed { new_hash } else { old_hash };
        assert_eq!(file_hash(&ws.path("mnt/log")), expected, "{failpoint}");
        ws.unmount();
        ws.ok(&["restore", "--state-dir", "state", "one"]);
        assert_eq!(file_hash(&ws.path("lower/log")), old_hash, "{failpoint}");
        ws.fsck();
    }
}
