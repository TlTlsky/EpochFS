//! S3-3: a v3 workspace records every way a file was read, directory listings, queries for missing
//! paths, and gaps, driven through the real daemon and kernel.

#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use epochfs_core::model::{
    BranchId, ContentHash, LookupKind, ReadSetEntry, ReadSources, ReadsetCoverage, SessionId,
};
use epochfs_core::readset::{ReadEvidence, read_evidence};
use epochfs_core::wal_meta::{MetaDb, ReadsetGapReason};

const TIMEOUT: Duration = Duration::from_secs(20);

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Ws {
    root: PathBuf,
    daemons: Vec<(&'static str, Child)>,
}

impl Ws {
    /// `None` when this machine cannot mount FUSE.
    fn new(v3: bool) -> Option<Self> {
        if File::options()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .is_err()
        {
            eprintln!("skipped: /dev/fuse unavailable");
            return None;
        }
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/s3-3-tmp")
            .join(format!("{}-{id}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        for sub in [
            "lower",
            "mnt",
            "fork",
            "fork-mnt",
            "xdg",
            "run",
            "lower/sub",
        ] {
            fs::create_dir(root.join(sub)).unwrap();
        }
        let ws = Self {
            root,
            daemons: Vec::new(),
        };
        fs::write(ws.path("lower/a.py"), "print('a')\n").unwrap();
        fs::write(ws.path("lower/b.py"), "print('b')\n").unwrap();
        fs::write(ws.path("pytest"), "import sys\nopen(sys.argv[1]).read()\n").unwrap();
        ws.ok(&["init", "--lower", "lower", "--state-dir", "state"]);
        if v3 {
            ws.ok(&["migrate", "--state-dir", "state"]);
        }
        Some(ws)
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
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR");
        cmd
    }

    fn ok(&self, args: &[&str]) -> Output {
        let out = self.cmd(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
        out
    }

    /// Runs `command` as an agent session. The launcher also bounds the search for a build tool among
    /// the ancestors, which would otherwise find the `cargo` running this test.
    fn agent(&self, session: &str, command: &[&str]) {
        let mut args = vec!["run", "--session", session, "--actor", "agent:t", "--"];
        args.extend(command);
        self.ok(&args);
    }

    fn mount(&mut self, branch: &'static str) {
        let mnt = "mnt";
        let ready = self.path(&format!("ready-{branch}"));
        let _ = fs::remove_file(&ready);
        let log = self.path(&format!("{branch}.log"));
        let mut child = self
            .cmd(&["mount", "--lower", "lower", "--state-dir", "state"])
            .args(["--branch", branch, "--mountpoint", mnt])
            .arg("--ready-file")
            .arg(&ready)
            .stdout(Stdio::null())
            .stderr(File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let start = Instant::now();
        while !fs::metadata(&ready).is_ok_and(|m| m.len() > 0) {
            assert!(
                child.try_wait().unwrap().is_none() && start.elapsed() < TIMEOUT,
                "mount failed: {}",
                fs::read_to_string(&log).unwrap_or_default()
            );
            sleep(Duration::from_millis(5));
        }
        self.daemons.push((mnt, child));
    }

    /// Unmounts everything normally, which stores all buffered reads.
    fn unmount(&mut self) {
        for (mnt, mut child) in std::mem::take(&mut self.daemons) {
            let start = Instant::now();
            while !self
                .cmd(&["unmount", "--mountpoint", mnt])
                .output()
                .unwrap()
                .status
                .success()
            {
                assert!(start.elapsed() < TIMEOUT, "unmount failed");
                sleep(Duration::from_millis(20));
            }
            assert!(child.wait().unwrap().success());
        }
    }

    fn kill(&mut self) {
        for (mnt, mut child) in std::mem::take(&mut self.daemons) {
            child.kill().unwrap();
            child.wait().unwrap();
            Command::new("fusermount3")
                .args(["-uz"])
                .arg(self.path(mnt))
                .status()
                .unwrap();
        }
    }

    fn db(&self) -> MetaDb {
        MetaDb::open(self.path("state/meta.db")).unwrap()
    }

    fn evidence(&self, session: &str, branch: &str) -> ReadEvidence {
        read_evidence(
            &self.db(),
            Some(&SessionId::new(session)),
            &BranchId::new(branch),
        )
        .unwrap()
    }
}

impl Drop for Ws {
    fn drop(&mut self) {
        for (mnt, child) in &mut self.daemons {
            let _ = child.kill();
            let _ = child.wait();
            let _ = Command::new("fusermount3")
                .arg("-uz")
                .arg(self.root.join(*mnt))
                .stderr(Stdio::null())
                .status();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn entry<'a>(evidence: &'a ReadEvidence, path: &str) -> &'a ReadSetEntry {
    let mut found = evidence
        .entries
        .iter()
        .filter(|e| e.rel_path.as_str() == path);
    let first = found
        .next()
        .unwrap_or_else(|| panic!("no entry for {path}: {evidence:?}"));
    assert!(found.next().is_none(), "several entries for {path}");
    first
}

fn has_lookup(evidence: &ReadEvidence, path: &str, kind: LookupKind) -> bool {
    evidence
        .lookups
        .iter()
        .any(|l| l.rel_path.as_str() == path && l.kind == kind)
}

const SED: &[&str] = &["sed", "-n", "1p", "mnt/a.py"];
const PYTEST: &[&str] = &["python3", "pytest", "mnt/a.py"];

#[test]
fn git_then_sed_then_pytest_on_one_file_all_leave_their_source() {
    let Some(mut ws) = Ws::new(true) else { return };
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .current_dir(ws.path("lower"))
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    };
    git(&["init", "-q"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "x"]);
    ws.mount("main");
    // The mount shows other inode numbers, so Git reads every file again.
    let status: &[&str] = &["git", "-C", "mnt", "status", "--short"];
    for command in [status, SED, PYTEST] {
        ws.agent("forward", command);
    }
    for command in [
        PYTEST,
        SED,
        &["git", "-C", "mnt", "hash-object", "a.py"][..],
    ] {
        ws.agent("backward", command);
    }
    ws.agent("search", &["grep", "-r", "print", "mnt"]);
    ws.unmount();

    let all = ReadSources::GIT
        .union(ReadSources::DIRECT)
        .union(ReadSources::BUILD);
    for session in ["forward", "backward"] {
        let evidence = ws.evidence(session, "main");
        let e = entry(&evidence, "a.py");
        assert_eq!(e.sources, all, "{session}");
        assert_eq!(e.content_hash, ContentHash::of(b"print('a')\n"));
        assert!(e.first_read_ns > 0 && e.first_read_ns < e.last_read_ns);
    }
    let forward = ws.evidence("forward", "main");
    assert_eq!(entry(&forward, "b.py").sources, ReadSources::GIT);
    let search = ws.evidence("search", "main");
    assert_eq!(entry(&search, "a.py").sources, ReadSources::SEARCH);

    let out = ws.ok(&[
        "readset",
        "show",
        "--state-dir",
        "state",
        "--session",
        "forward",
    ]);
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("sources=direct,git,build"), "{text}");
}

#[test]
fn listings_and_missing_paths_are_recorded_without_command_lines() {
    let Some(mut ws) = Ws::new(true) else { return };
    ws.mount("main");
    ws.agent("s", &["ls", "mnt/sub"]);
    ws.agent("s", &["sh", "-c", "cat mnt/sub/none.py SECRET-ARG; true"]);
    ws.unmount();

    let evidence = ws.evidence("s", "main");
    assert!(has_lookup(&evidence, "sub", LookupKind::List));
    assert!(has_lookup(&evidence, "sub/none.py", LookupKind::Missing));
    assert!(!has_lookup(&evidence, "sub", LookupKind::Missing));
    let missing = evidence
        .lookups
        .iter()
        .find(|l| l.kind == LookupKind::Missing)
        .unwrap();
    assert_eq!(missing.sources, ReadSources::DIRECT);
    for name in ["meta.db", "meta.db-wal"] {
        let bytes = fs::read(ws.path("state").join(name)).unwrap_or_default();
        assert!(!bytes.windows(10).any(|w| w == b"SECRET-ARG"), "{name}");
    }
}

#[test]
fn reads_before_a_fork_are_visible_from_the_child_and_later_ones_are_not() {
    let Some(mut ws) = Ws::new(true) else { return };
    ws.mount("main");
    ws.agent("s", SED);
    ws.unmount();
    ws.ok(&["fork", "@head", "--name", "child", "--state-dir", "state"]);
    ws.mount("main");
    ws.agent("s", &["cat", "mnt/b.py"]);
    ws.agent("s", &["ls", "mnt/sub"]);
    ws.unmount();

    let child = ws.evidence("s", "child");
    let e = entry(&child, "a.py");
    assert_eq!(e.branch_id, BranchId::new("main"));
    assert!(
        !child.entries.iter().any(|e| e.rel_path.as_str() == "b.py"),
        "read on the parent after the fork"
    );
    // History from before the migration was recorded without sources.
    assert_eq!(child.coverage, ReadsetCoverage::Incomplete);
    assert_eq!(child.gaps[0].reason, ReadsetGapReason::BeforeMigration);
    assert!(ws.evidence("s", "main").entries.len() == 2);
}

#[test]
fn killed_daemon_leaves_a_gap_from_the_last_stored_read() {
    let Some(mut ws) = Ws::new(true) else { return };
    ws.mount("main");
    ws.agent("s", SED);
    ws.unmount();
    let stored = entry(&ws.evidence("s", "main"), "a.py").last_read_ns;
    let gaps = |ws: &Ws| {
        ws.db()
            .list_readset_gaps(&BranchId::new("main"))
            .unwrap()
            .into_iter()
            .filter(|g| g.reason == ReadsetGapReason::UncleanShutdown)
            .collect::<Vec<_>>()
    };
    assert_eq!(gaps(&ws), [], "a clean unmount is not a gap");

    ws.mount("main");
    ws.kill();
    ws.mount("main");
    let found = gaps(&ws);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].start_ns, stored);
    assert!(found[0].end_ns.unwrap() > stored && found[0].end_seq.is_some());
    ws.unmount();
    ws.mount("main");
    ws.unmount();
    assert_eq!(gaps(&ws), found, "clean mounts add nothing");
}

/// Both sessions read the same files, list the same directories and miss different paths, all at the
/// same time as a large write keeps request threads busy.
#[test]
fn concurrent_readers_keep_their_own_sources() {
    const FILES: usize = 12;
    let Some(mut ws) = Ws::new(true) else { return };
    for i in 0..FILES {
        fs::write(ws.path(&format!("lower/f{i}")), format!("{i}\n")).unwrap();
        fs::create_dir(ws.path(&format!("lower/d{i}"))).unwrap();
    }
    ws.mount("main");
    let everything_in_parallel = |session: &str, tool: &str| {
        format!(
            "for i in $(seq 0 {}); do {tool} mnt/f$i & cat mnt/{session}-$i 2>/dev/null & \
             ls mnt/d$i & done; wait",
            FILES - 1
        )
    };
    let [direct, build] = [
        everything_in_parallel("direct", "sed -n 1p"),
        everything_in_parallel("build", "python3 pytest"),
    ];
    std::thread::scope(|s| {
        s.spawn(|| fs::write(ws.path("mnt/big"), vec![7u8; 64 << 20]).unwrap());
        s.spawn(|| ws.agent("direct", &["sh", "-c", &direct]));
        s.spawn(|| ws.agent("build", &["sh", "-c", &build]));
    });
    ws.unmount();

    for (session, other, sources) in [
        ("direct", "build", ReadSources::DIRECT),
        ("build", "direct", ReadSources::BUILD),
    ] {
        let evidence = ws.evidence(session, "main");
        for i in 0..FILES {
            let e = entry(&evidence, &format!("f{i}"));
            assert_eq!(e.sources, sources, "{session} f{i}");
            assert!(has_lookup(
                &evidence,
                &format!("{session}-{i}"),
                LookupKind::Missing
            ));
            assert!(!has_lookup(
                &evidence,
                &format!("{other}-{i}"),
                LookupKind::Missing
            ));
            assert!(has_lookup(&evidence, &format!("d{i}"), LookupKind::List));
        }
        assert_eq!(evidence.entries.len(), FILES, "{session}: {evidence:?}");
        assert!(
            evidence
                .gaps
                .iter()
                .all(|g| g.reason == ReadsetGapReason::BeforeMigration)
        );
    }
}

/// Before an online restore the daemon opens the view's root itself, to wait for queued closes.
#[test]
fn internal_probes_of_the_daemon_are_not_reads() {
    let Some(mut ws) = Ws::new(true) else { return };
    ws.mount("main");
    ws.ok(&["checkpoint", "create", "cp", "--mount", "mnt"]);
    fs::write(ws.path("mnt/a.py"), "changed\n").unwrap();
    ws.ok(&["restore", "cp", "--mount", "mnt"]);
    ws.unmount();
    let root_listings = |ws: &Ws| {
        let evidence = read_evidence(&ws.db(), None, &BranchId::new("main")).unwrap();
        let mut found = evidence.lookups;
        found.retain(|l| l.rel_path.is_root() && l.kind == LookupKind::List);
        found
    };
    assert_eq!(root_listings(&ws), []);
    ws.mount("main");
    ws.agent("s", &["ls", "mnt"]);
    ws.unmount();
    assert_eq!(root_listings(&ws).len(), 1, "a real listing is recorded");
}

#[test]
fn v2_workspace_is_unchanged() {
    let Some(mut ws) = Ws::new(false) else { return };
    ws.mount("main");
    ws.agent("s", SED);
    ws.agent("s", PYTEST);
    ws.agent("s", &["ls", "mnt/sub"]);
    ws.unmount();
    let evidence = ws.evidence("s", "main");
    let e = entry(&evidence, "a.py");
    assert_eq!((e.sources, e.first_read_ns), (ReadSources::UNKNOWN, 0));
    assert_eq!(e.last_tool_name, "sed", "v2 keeps the first reader");
    assert!(evidence.lookups.is_empty() && evidence.gaps.is_empty());
    assert_eq!(evidence.coverage, ReadsetCoverage::Unknown);
    let out = ws.ok(&[
        "readset",
        "show",
        "--state-dir",
        "state",
        "--session",
        "s",
        "--json",
    ]);
    let json = String::from_utf8(out.stdout).unwrap();
    assert!(!json.contains("sources") && !json.contains("first_read_ns"));
}
