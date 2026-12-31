//! The JSON interface of `epochfs ui` that the run chart, the decision about conflicts, and the
//! restore of single files are built on.
#![cfg(target_os = "linux")]

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::sleep;
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::model::{
    ActorId, BranchId, ConflictEventMeta, ConflictMode, ConflictStatus, ContentHash, EventMeta,
    EvidenceSource, FileKind, FileState, InodeId, OpKind, RelPath, SessionId, ToolContext,
    TrustLevel, WorkspaceEvent,
};
use epochfs_core::wal_meta::Journal;
use serde_json::{Value, json};

/// One test at a time: a child spawned by a parallel test would inherit locks held here.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Ws {
    _serial: MutexGuard<'static, ()>,
    root: PathBuf,
    daemon: Option<Child>,
}

impl Ws {
    fn new(files: &[(&str, &str)], v3: bool) -> Self {
        let serial = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!("epochfs_ui_api_{}_{id}", std::process::id()));
        for sub in ["lower", "mnt", "xdg", "run"] {
            fs::create_dir_all(root.join(sub)).unwrap();
        }
        let ws = Self {
            _serial: serial,
            root,
            daemon: None,
        };
        for (path, text) in files {
            ws.write("lower", path, text);
        }
        ws.ok(&["init", "--lower", "lower", "--state-dir", "state"]);
        if v3 {
            ws.ok(&["migrate", "--state-dir", "state"]);
        }
        ws
    }

    fn write(&self, dir: &str, path: &str, text: &str) {
        let to = self.root.join(dir).join(path);
        fs::create_dir_all(to.parent().unwrap()).unwrap();
        fs::write(to, text).unwrap();
    }

    fn read(&self, path: &str) -> String {
        fs::read_to_string(self.root.join(path)).unwrap()
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_epochfs"));
        cmd.args(args)
            .current_dir(&self.root)
            .env("XDG_STATE_HOME", self.root.join("xdg"))
            .env("EPOCHFS_RUNTIME_DIR", self.root.join("run"))
            .env("EPOCHFS_LANG", "en")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR")
            .env_remove("EPOCHFS_FAILPOINT");
        cmd
    }

    fn ok(&self, args: &[&str]) {
        let out = self.cmd(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
    }

    /// `false` when this machine cannot mount FUSE.
    fn mount(&mut self) -> bool {
        self.mount_with(&[])
    }

    fn mount_with(&mut self, extra: &[&str]) -> bool {
        let fuse = fs::File::options().read(true).write(true).open("/dev/fuse");
        if fuse.is_err() {
            eprintln!("skipped: /dev/fuse unavailable");
            return false;
        }
        let ready = self.root.join("ready");
        let mut child = self
            .cmd(&["mount", "--lower", "lower", "--state-dir", "state"])
            .args(["--branch", "main", "--mountpoint", "mnt"])
            .args(extra)
            .args(["--coalesce-ms", "60000", "--ready-file"])
            .arg(&ready)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        wait_until("mounted", || {
            assert!(child.try_wait().unwrap().is_none(), "mount failed");
            fs::metadata(&ready).is_ok_and(|m| m.len() > 0)
        });
        self.daemon = Some(child);
        true
    }

    fn commit(&self, events: Vec<WorkspaceEvent>) -> Vec<u64> {
        let (mut journal, _) = Journal::open(self.root.join("state")).unwrap();
        journal.commit(events).unwrap().seqs
    }

    fn put(&self, text: &[u8]) -> FileState {
        let cas = CasStore::open(self.root.join("state"), CasConfig::default()).unwrap();
        FileState {
            exists: true,
            kind: Some(FileKind::File),
            size: text.len() as u64,
            mode: 0o644,
            content_hash: Some(cas.put_bytes(text).unwrap().hash),
        }
    }

    /// Writes `path` in the work directory and records it as a change by `session`.
    fn change(
        &self,
        session: &str,
        path: &str,
        before: &FileState,
        text: &[u8],
    ) -> (u64, FileState) {
        fs::write(self.root.join("lower").join(path), text).unwrap();
        let after = self.put(text);
        let ev = event(session, path, before.clone(), after.clone());
        (self.commit(vec![ev])[0], after)
    }

    /// `a.txt` is written by s1 and then by s2, who knew neither.
    fn conflict(&self, base: &FileState) -> u64 {
        let (_, prev) = self.change("s1", "a.txt", base, b"one\n");
        fs::write(self.root.join("lower/a.txt"), "two\n").unwrap();
        fs::write(self.root.join("lower/a.txt.epochfs-conflict.s1.7"), "one\n").unwrap();
        let curr = self.put(b"two\n");
        let hash = |state: &FileState| state.content_hash;
        let mut ev = event("s2", "a.txt", prev.clone(), curr.clone());
        ev.meta.conflict_status = ConflictStatus::WriteWriteConflict {
            base: hash(base),
            prev: hash(&prev),
            curr: hash(&curr),
        };
        ev.meta.conflict = Some(ConflictEventMeta {
            conflict_id: Some("cfl-7".into()),
            mode: ConflictMode::Sidecar,
            base_hash: hash(base),
            prev_hash: hash(&prev),
            curr_hash: hash(&curr),
            base_mode: Some(0o644),
            base_size: Some(base.size),
            prev_mode: Some(0o644),
            prev_size: Some(prev.size),
            curr_mode: Some(0o644),
            curr_size: Some(curr.size),
            prev_actor: Some(ActorId::new("agent:codex")),
            prev_session: Some(SessionId::new("s1")),
            sidecar_path: Some(RelPath::new("a.txt.epochfs-conflict.s1.7").unwrap()),
        });
        // A real sidecar bypasses tracking; only the conflicting write has an event.
        self.commit(vec![ev])[0]
    }
}

impl Drop for Ws {
    fn drop(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            let _ = self.cmd(&["unmount", "--mountpoint", "mnt"]).output();
            let _ = Command::new("fusermount3")
                .args(["-u", "-z"])
                .arg(self.root.join("mnt"))
                .stderr(Stdio::null())
                .status();
            let _ = child.kill();
            let _ = child.wait();
        }
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "timed out: {what}"
        );
        sleep(Duration::from_millis(10));
    }
}

fn event(session: &str, path: &str, before: FileState, after: FileState) -> WorkspaceEvent {
    static CLOCK: AtomicU64 = AtomicU64::new(1_700_000_000);
    WorkspaceEvent {
        seq: 0,
        tx_id: 0,
        timestamp_ns: CLOCK.fetch_add(1, Ordering::Relaxed) as i64 * 1_000_000_000,
        actor_id: ActorId::new("agent:codex"),
        session_id: SessionId::new(session),
        tool: ToolContext {
            tool_name: "edit".into(),
            pid: 1,
            ppid: 1,
            exe_basename: "codex".into(),
        },
        trust_level: TrustLevel::L3,
        evidence: EvidenceSource::MountView,
        op: match (before.exists, after.exists) {
            (false, _) => OpKind::Create,
            (_, false) => OpKind::Unlink,
            _ => OpKind::Write,
        },
        branch_id: BranchId::new("main"),
        rel_path: RelPath::new(path).unwrap(),
        dst_path: None,
        inode_id: InodeId(7),
        before_state: before,
        after_state: after,
        meta: EventMeta::default(),
    }
}

struct Ui {
    child: Child,
    addr: String,
    csrf: String,
}

impl Ui {
    fn start(ws: &Ws, more: &[&str]) -> Self {
        let mut child = ws
            .cmd(&["ui", "--state-dir", "state", "--port", "0"])
            .args(more)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut banner = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut banner)
            .unwrap();
        let (_, rest) = banner.split_once("http://").unwrap();
        let addr = rest.split([' ', '\n']).next().unwrap().to_owned();
        let mut ui = Self {
            child,
            addr,
            csrf: String::new(),
        };
        let (_, page) = ui.http("GET", "/", &[], "");
        let (_, rest) = page
            .split_once("name=\"epochfs-ui-token\" content=\"")
            .unwrap();
        ui.csrf = rest.split('"').next().unwrap().to_owned();
        ui
    }

    fn http(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, String) {
        let mut request = format!(
            "{method} {path} HTTP/1.1\r\nContent-Length: {}\r\n",
            body.len()
        );
        if !headers.iter().any(|(name, _)| *name == "Host") {
            request += &format!("Host: {}\r\n", self.addr);
        }
        for (name, value) in headers {
            request += &format!("{name}: {value}\r\n");
        }
        request += "\r\n";
        request += body;
        let mut stream = TcpStream::connect(&self.addr).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        (status, body.to_owned())
    }

    fn try_get(&self, path: &str) -> (u16, Value) {
        let (status, body) = self.http("GET", path, &[], "");
        (status, serde_json::from_str(&body).unwrap())
    }

    fn get(&self, path: &str) -> Value {
        let (status, body) = self.try_get(path);
        assert_eq!(status, 200, "{path}: {body}");
        body
    }

    fn post(&self, path: &str, body: &Value) -> (u16, Value) {
        let token = [("X-EpochFS-UI-Token", self.csrf.as_str())];
        let (status, body) = self.http("POST", path, &token, &body.to_string());
        (status, serde_json::from_str(&body).unwrap())
    }

    fn done(&self, path: &str, body: &Value) -> Value {
        let (status, body) = self.post(path, body);
        assert_eq!(status, 200, "{path}: {body}");
        body
    }

    fn refused(&self, path: &str, body: &Value, status: u16, code: &str) {
        let (got, answer) = self.post(path, body);
        assert_eq!((got, &answer["code"]), (status, &json!(code)), "{answer}");
    }

    /// What a page of another site, or one without the token of this server, can send.
    fn refuses_forged(&self, path: &str, body: &Value) {
        let body = body.to_string();
        let csrf = ("X-EpochFS-UI-Token", self.csrf.as_str());
        let wrong = ("X-EpochFS-UI-Token", "0000");
        let origin = ("Origin", "http://attacker.example");
        let host = ("Host", "attacker.example");
        for headers in [&[][..], &[wrong], &[csrf, origin], &[csrf, host]] {
            assert_eq!(
                self.http("POST", path, headers, &body).0,
                403,
                "{path} {headers:?}"
            );
        }
    }

    fn conflict(&self) -> Value {
        self.get("/api/conflicts?conflict_id=cfl-7")["conflicts"][0].clone()
    }
}

impl Drop for Ui {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn seqs(page: &Value) -> Vec<u64> {
    let events = page["events"].as_array().unwrap();
    events
        .iter()
        .map(|ev| ev["seq"].as_u64().unwrap())
        .collect()
}

fn set(mut value: Value, key: &str, to: impl Into<Value>) -> Value {
    value[key] = to.into();
    value
}

fn numbered(lines: usize) -> String {
    (0..lines).map(|i| format!("line {i}\n")).collect()
}

/// Whether the rows of a comparison contain `text` as the new version of a line.
fn shows(diff: &Value, text: &str) -> bool {
    let rows = diff["rows"]
        .as_array()
        .or(diff["sidecar_diff_rows"].as_array());
    rows.unwrap().iter().any(|r| r["right_text"] == text)
}

#[test]
fn changes_far_down_in_a_long_file_are_shown() {
    for v3 in [false, true] {
        let old = numbered(20_000);
        let ws = Ws::new(&[("log.txt", &old)], v3);
        let before = ws.put(old.as_bytes());
        let new = old.replace("line 19990\n", "late\n");
        let (seq, _) = ws.change("s1", "log.txt", &before, new.as_bytes());
        let ui = Ui::start(&ws, &[]);
        let revisions = format!("from=@seq:{}&to=@seq:{seq}&path=log.txt", seq - 1);
        for query in [format!("seq={seq}"), revisions] {
            let diff = ui.get(&format!("/api/diff?{query}"));
            assert!(shows(&diff, "late"), "{query}");
            assert_eq!(diff["truncated"], false);
            assert_eq!(diff["modified_lines"], 1);
            assert_eq!(diff["left_total_lines"], 20_000);
            let omitted = &diff["omitted"][0];
            assert_eq!(
                (&omitted["row"], &omitted["changed"]),
                (&json!(0), &json!(false))
            );
            let first = diff["rows"][0]["left_lineno"].as_u64().unwrap();
            assert_eq!(omitted["left_lines"], first - 1);
        }
    }
}

#[test]
fn a_file_stored_in_chunks_is_marked_as_not_fully_compared() {
    let ws = Ws::new(&[("big.txt", "x\n")], true);
    let cas = CasStore::open(ws.root.join("state"), CasConfig::new(1 << 20)).unwrap();
    let old = numbered(1_000_000);
    let new = old.clone() + "late\n";
    let state = |text: &str| FileState {
        exists: true,
        kind: Some(FileKind::File),
        size: text.len() as u64,
        mode: 0o644,
        content_hash: Some(cas.put_bytes(text.as_bytes()).unwrap().hash),
    };
    let seq = ws.commit(vec![event("s1", "big.txt", state(&old), state(&new))])[0];
    let ui = Ui::start(&ws, &[]);
    let diff = ui.get(&format!("/api/diff?seq={seq}"));
    assert_eq!(diff["truncated"], true);
    let unread = |side: &str| diff[side].as_u64().unwrap();
    assert_eq!(
        unread("right_unread_bytes"),
        unread("left_unread_bytes") + 5
    );
    assert_eq!(unread("left_unread_bytes"), old.len() as u64 - (8 << 20));
}

#[test]
fn a_conflict_shows_what_a_decision_discards_in_long_files() {
    let ws = Ws::new(&[("a.txt", "zero\n")], true);
    ws.conflict(&ws.put(b"zero\n"));
    let curr = ws.put(b"two\n");
    let ui = Ui::start(&ws, &[]);

    // Small texts are sent whole, and the page compares them.
    let (_, small) = ws.change("s2", "a.txt", &curr, b"three\n");
    let shown = ui.conflict();
    assert_eq!(
        (&shown["truncated"], &shown["omitted"]),
        (&json!(false), &json!([]))
    );
    assert_eq!(shown["texts_truncated"]["current"], false);
    assert_eq!(shown["current_diff"], Value::Null);

    // Of a long one the end is not in `current_text`, and the comparison says how much is missing.
    let long = numbered(300_000) + "late\n";
    ws.change("s2", "a.txt", &small, long.as_bytes());
    let shown = ui.conflict();
    assert_eq!(shown["texts_truncated"]["current"], true);
    assert_eq!(shown["texts_truncated"]["curr"], false);
    let diff = &shown["current_diff"];
    assert_eq!(diff["truncated"], true);
    assert_eq!(diff["rows"].as_array().unwrap().len(), 4_000);
    assert_eq!(diff["omitted"][0]["right_lines"], 300_001 - 4_000);
}

/// Let the UI finish its own checks, then write through FUSE before forwarding the actual
/// request. The mount's 60-second coalescer may still hold this write when the request arrives.
fn write_during_dispatch(ws: &Ws, ui: &Ui, endpoint: &str, body: &Value, path: &str) {
    use std::os::unix::net::{UnixListener, UnixStream};

    let socket = ws.root.join("state/daemon.sock");
    let original = ws.root.join("real.sock");
    fs::rename(&socket, &original).unwrap();
    let proxy = UnixListener::bind(&socket).unwrap();
    proxy.set_nonblocking(true).unwrap();
    let mut wrote = false;
    let (status, reply) = std::thread::scope(|scope| {
        let request = scope.spawn(|| ui.post(endpoint, body));
        wait_until("UI request", || {
            if request.is_finished() {
                return true;
            }
            let (mut client, _) = match proxy.accept() {
                Ok(pair) => pair,
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return false,
                Err(err) => panic!("{err}"),
            };
            let mut line = String::new();
            BufReader::new(&client).read_line(&mut line).unwrap();
            // Flush is the UI's initial read barrier. Only delay the mutating request.
            if serde_json::from_str::<Value>(&line).unwrap().is_object() {
                assert!(!wrote);
                ws.write("mnt", path, "new\n");
                wrote = true;
            }
            let mut daemon = UnixStream::connect(&original).unwrap();
            daemon.write_all(line.as_bytes()).unwrap();
            line.clear();
            BufReader::new(daemon).read_line(&mut line).unwrap();
            client.write_all(line.as_bytes()).unwrap();
            false
        });
        request.join().unwrap()
    });
    fs::rename(original, socket).unwrap();
    assert!(wrote, "request did not reach the daemon: {reply}");
    assert_eq!(
        (status, &reply["code"]),
        (409, &json!("PREVIEW_STALE")),
        "{reply}"
    );
    assert_eq!(ws.read(&format!("mnt/{path}")), "new\n");
}

#[test]
fn online_restore_checks_the_preview_after_dispatch() {
    for v3 in [false, true] {
        let mut ws = Ws::new(&[("a.txt", "zero\n")], v3);
        if !ws.mount() {
            return;
        }
        let ui = Ui::start(&ws, &[]);
        ui.done("/api/checkpoints", &json!({ "name": "cp" }));
        ws.write("mnt", "a.txt", "one\n");
        let ask = json!({ "rev": "cp", "paths": ["a.txt"], "force": true });
        let confirm = || {
            let preview = ui.done("/api/restore/preview", &ask);
            set(
                ask.clone(),
                "preview_token",
                preview["preview_token"].clone(),
            )
        };
        write_during_dispatch(&ws, &ui, "/api/restore", &confirm(), "a.txt");
        assert_eq!(ui.get("/api/history?op=Restore")["events"], json!([]));
        ui.done("/api/restore", &confirm());
        assert_eq!(ws.read("mnt/a.txt"), "zero\n");
    }
}

#[test]
fn online_decision_checks_the_preview_after_dispatch() {
    for v3 in [false, true] {
        let mut ws = Ws::new(&[("a.txt", "zero\n")], v3);
        ws.conflict(&ws.put(b"zero\n"));
        if !ws.mount() {
            return;
        }
        let ui = Ui::start(&ws, &[]);
        let confirm = || {
            json!({ "target": "cfl-7", "keep": "prev", "force": true,
                "preview_token": ui.conflict()["preview_token"] })
        };
        write_during_dispatch(&ws, &ui, "/api/conflicts/resolve", &confirm(), "a.txt");
        assert_eq!(ui.conflict()["status"], "Open");
        assert_eq!(ws.read("mnt/a.txt.epochfs-conflict.s1.7"), "one\n");
        ui.done("/api/conflicts/resolve", &confirm());
        assert_eq!(ws.read("mnt/a.txt"), "one\n");
    }
}

#[test]
fn online_decision_preserves_an_edited_untracked_sidecar() {
    for v3 in [false, true] {
        let mut ws = Ws::new(&[("a.txt", "zero\n")], v3);
        ws.conflict(&ws.put(b"zero\n"));
        if !ws.mount() {
            return;
        }
        let ui = Ui::start(&ws, &[]);
        let sidecar = "a.txt.epochfs-conflict.s1.7";
        let shown = ui.conflict();
        assert_eq!(shown["sidecar_exists_on_disk"], true);
        let body = json!({ "target": "cfl-7", "keep": "prev", "force": true,
            "preview_token": shown["preview_token"] });
        write_during_dispatch(&ws, &ui, "/api/conflicts/resolve", &body, sidecar);
        assert_eq!(ws.read("mnt/a.txt"), "two\n");
        assert_eq!(ui.conflict()["status"], "Open");
        assert_eq!(ui.get("/api/history?op=Restore")["events"], json!([]));
    }
}

#[test]
fn conflict_preview_tracks_sidecar_presence_and_link_itself() {
    use std::os::unix::fs::symlink;
    let ws = Ws::new(&[("a.txt", "zero\n")], true);
    ws.conflict(&ws.put(b"zero\n"));
    let ui = Ui::start(&ws, &[]);
    let path = ws.root.join("lower/a.txt.epochfs-conflict.s1.7");
    let before = ui.conflict();
    fs::remove_file(&path).unwrap();
    let absent = ui.conflict();
    assert_eq!(absent["sidecar_exists_on_disk"], false);
    assert_ne!(before["preview_token"], absent["preview_token"]);
    let external = ws.root.join("external");
    fs::write(&external, "one\n").unwrap();
    symlink(&external, &path).unwrap();
    let linked = ui.conflict();
    assert_ne!(linked["preview_token"], absent["preview_token"]);
    assert_ne!(linked["preview_token"], before["preview_token"]);
    fs::write(external, "different\n").unwrap();
    assert_eq!(linked["preview_token"], ui.conflict()["preview_token"]);
}

#[test]
fn whole_preview_does_not_delete_an_unseen_lower_file() {
    let mut ws = Ws::new(&[("a.txt", "zero\n")], true);
    if !ws.mount() {
        return;
    }
    let ui = Ui::start(&ws, &[]);
    ui.done("/api/checkpoints", &json!({ "name": "cp" }));
    let shown = ui.get("/api/checkpoints?preview_cp=cp");
    ws.write("lower", "unseen.txt", "preserve\n");
    ui.refused(
        "/api/restore",
        &json!({"rev": "cp", "preview_token": shown["preview_token"]}),
        409,
        "PREVIEW_STALE",
    );
    assert_eq!(ws.read("lower/unseen.txt"), "preserve\n");
}

#[test]
fn whole_preview_uses_the_mounts_no_bypass_policy() {
    for v3 in [false, true] {
        let mut ws = Ws::new(&[("a.txt", "zero\n")], v3);
        if !ws.mount_with(&["--no-bypass"]) {
            return;
        }
        let ui = Ui::start(&ws, &[]);
        ui.done("/api/checkpoints", &json!({ "name": "cp" }));
        ws.write("mnt", "built.o", "tracked\n");
        let ask = json!({ "rev": "cp" });
        let shown = ui.get("/api/checkpoints?preview_cp=cp");
        assert_eq!(shown["affected_files"][0]["rel_path"], "built.o", "{shown}");
        assert_eq!(
            ui.done("/api/restore/preview", &ask)["preview_token"],
            shown["preview_token"]
        );
        ui.done(
            "/api/restore",
            &set(ask, "preview_token", shown["preview_token"].clone()),
        );
        assert!(!ws.root.join("mnt/built.o").exists());
    }
}

#[test]
fn a_conflict_is_only_decided_as_it_was_shown() {
    for v3 in [false, true] {
        let ws = Ws::new(&[("a.txt", "zero\n")], v3);
        let base = ws.put(b"zero\n");
        let seq = ws.conflict(&base);
        let ui = Ui::start(&ws, &[]);

        let shown = ui.conflict();
        assert_eq!(shown["current_is"], "curr", "{shown}");
        assert_eq!(shown["outcomes"]["curr"]["changes_file"], false);
        assert_eq!(shown["outcomes"]["prev"]["changes_file"], true);
        assert_eq!(shown["events"]["prev"]["seq"], seq - 1);
        assert_eq!(shown["events"]["prev"]["session_id"], "s1");
        // The first version was there before the history began.
        assert_eq!(shown["events"]["base"], Value::Null);
        let light = &ui.get("/api/conflicts?texts=0")["conflicts"][0];
        assert_eq!(light["preview_token"], shown["preview_token"]);
        assert_eq!(
            (&light["curr_text"], &light["sidecar_diff_rows"]),
            (&Value::Null, &json!([]))
        );

        let decide = |keep: &str, token: &Value| json!({ "target": "cfl-7", "keep": keep, "preview_token": token });
        let path = "/api/conflicts/resolve";
        ui.refuses_forged(path, &decide("prev", &shown["preview_token"]));
        assert_eq!(ui.post(path, &decide("prev", &json!(7))).0, 400);
        ui.refused(path, &decide("prev", &Value::Null), 400, "PREVIEW_REQUIRED");
        ui.refused(path, &decide("prev", &json!("0")), 409, "PREVIEW_STALE");

        // Somebody goes on working on the file.
        let curr = ws.put(b"two\n");
        ws.change("s2", "a.txt", &curr, b"three\n");
        ui.refused(
            path,
            &decide("prev", &shown["preview_token"]),
            409,
            "PREVIEW_STALE",
        );
        assert_eq!(ws.read("lower/a.txt"), "three\n");

        let again = ui.conflict();
        assert_eq!(again["current_is"], "other");
        assert_eq!(again["current_text"], "three\n");
        assert_eq!(again["outcomes"]["curr"]["changes_file"], true);

        // A change that no mount has seen is only noticed when the decision is about to be made.
        fs::write(ws.root.join("lower/a.txt"), "four\n").unwrap();
        ui.refused(
            path,
            &decide("prev", &again["preview_token"]),
            409,
            "PREVIEW_STALE",
        );
        assert_eq!(ws.read("lower/a.txt"), "four\n");

        let last = ui.conflict();
        assert_eq!(last["current_text"], "four\n");
        ui.done(path, &decide("prev", &last["preview_token"]));
        assert_eq!(ws.read("lower/a.txt"), "one\n");
        let decided = ui.conflict();
        assert_eq!(
            (&decided["preview_token"], &decided["outcomes"]),
            (&Value::Null, &Value::Null)
        );
        ui.refused(
            path,
            &decide("base", &last["preview_token"]),
            409,
            "PREVIEW_STALE",
        );
        assert_eq!(ws.read("lower/a.txt"), "one\n");

        let page = ui.get("/api/timeline");
        let events = page["events"].as_array().unwrap();
        let resolution = &events.last().unwrap()["resolution"];
        assert_eq!(resolution["conflict_id"], "cfl-7");
        assert_eq!(resolution["conflict_seq"], seq);
        let marked = events.iter().find(|ev| ev["seq"] == seq).unwrap();
        assert_eq!(
            (&marked["conflict_id"], &marked["conflict_open"]),
            (&json!("cfl-7"), &json!(false))
        );
    }
}

#[test]
fn single_files_are_restored_as_previewed() {
    for v3 in [false, true] {
        let files = [
            ("a.txt", "a\n"),
            ("b.txt", "b\n"),
            ("sub/deep/c.txt", "c\n"),
        ];
        let ws = Ws::new(&files, v3);
        let ui = Ui::start(&ws, &[]);
        ui.done("/api/checkpoints", &json!({ "name": "cp" }));
        ws.write("lower", "a.txt", "changed\n");
        ws.write("lower", "b.txt", "changed\n");
        fs::remove_dir_all(ws.root.join("lower/sub")).unwrap();

        let ask = |paths: &[&str]| json!({ "rev": "cp", "paths": paths });
        let preview = |ask: &Value| ui.done("/api/restore/preview", ask);
        let names = |preview: &Value| -> Vec<String> {
            let files = preview["affected_files"].as_array().unwrap();
            let name =
                |f: &Value| format!("{} {}", f["rel_path"], f["delta_kind"]).replace('"', "");
            files.iter().map(name).collect()
        };

        // Nothing is restored without a preview, or with that of something else.
        for body in [ask(&[]), ask(&["a.txt"])] {
            ui.refused("/api/restore", &body, 400, "PREVIEW_REQUIRED");
        }
        let only_a = preview(&ask(&["a.txt"]));
        assert_eq!(names(&only_a), ["a.txt Modified"]);
        assert_eq!(only_a["affected_files"][0]["content"], "ok");
        let everything = ui.get("/api/checkpoints?preview_cp=cp");
        assert_eq!(names(&everything).len(), 3, "{everything}");
        assert_eq!(
            preview(&ask(&[]))["preview_token"],
            everything["preview_token"]
        );
        for (paths, token) in [
            (&["b.txt"][..], &only_a),
            (&["a.txt", "b.txt"], &only_a),
            (&[], &only_a),
            (&["a.txt"], &everything),
        ] {
            let body = set(ask(paths), "preview_token", token["preview_token"].clone());
            ui.refused("/api/restore", &body, 409, "PREVIEW_STALE");
        }
        let body = set(
            ask(&["a.txt"]),
            "preview_token",
            only_a["preview_token"].clone(),
        );
        ui.refuses_forged("/api/restore", &body);
        ui.refuses_forged("/api/restore/preview", &body);
        // A list that is not understood must not turn into "everything".
        for paths in [
            json!("a.txt"),
            json!([""]),
            json!(["a.txt", 1]),
            json!(["../x"]),
        ] {
            for path in ["/api/restore", "/api/restore/preview"] {
                assert_eq!(
                    ui.post(path, &set(body.clone(), "paths", paths.clone())).0,
                    400
                );
            }
        }

        // Another file does not matter, this one does.
        ws.write("lower", "b.txt", "changed again\n");
        ui.done("/api/restore", &body);
        assert_eq!(ws.read("lower/a.txt"), "a\n");
        assert_eq!(ws.read("lower/b.txt"), "changed again\n");
        ws.write("lower", "a.txt", "changed later\n");
        ui.refused("/api/restore", &body, 409, "PREVIEW_STALE");
        assert_eq!(ws.read("lower/a.txt"), "changed later\n");

        // A file whose directories are gone.
        let deep = preview(&ask(&["sub/deep/c.txt"]));
        assert_eq!(names(&deep), ["sub/deep/c.txt RestoreDeleted"]);
        let token = deep["preview_token"].clone();
        let body = set(ask(&["sub/deep/c.txt"]), "preview_token", token);
        let done = ui.done("/api/restore", &body);
        assert_eq!(ws.read("lower/sub/deep/c.txt"), "c\n");

        // To the state before that restore.
        let seq = done["restore_event_seq"].as_u64().unwrap();
        let back = json!({ "rev": format!("@seq:{}", seq - 1), "paths": ["sub"] });
        let shown = preview(&back);
        assert_eq!(names(&shown), ["sub/deep/c.txt DeleteExtra"]);
        ui.done(
            "/api/restore",
            &set(back, "preview_token", shown["preview_token"].clone()),
        );
        assert!(!ws.root.join("lower/sub").exists());
        let page = ui.get("/api/timeline?op=restore");
        let restore = &page["events"].as_array().unwrap().last().unwrap()["restore"];
        assert_eq!(restore["target_seq"], seq - 1);
        assert_eq!(restore["paths"], json!(["sub"]));
        assert_eq!(restore["changed_paths"], 3);

        assert_eq!(
            ui.post("/api/restore/preview", &json!({ "rev": "@work" }))
                .0,
            400
        );
        assert_eq!(
            ui.post("/api/restore/preview", &json!({ "rev": "nope" })).0,
            404
        );
    }
}

#[test]
fn the_timeline_is_read_in_pages_and_continued_from_a_known_event() {
    for v3 in [false, true] {
        let ws = Ws::new(&[], v3);
        let states = [ws.put(b"1\n"), ws.put(b"2\n")];
        let events = (0..60).map(|i| {
            let session = if i % 3 == 0 { "s1" } else { "s2" };
            let path = if i == 5 {
                "rare.txt".to_owned()
            } else {
                format!("f{}.txt", i % 4)
            };
            event(
                session,
                &path,
                states[i % 2].clone(),
                states[(i + 1) % 2].clone(),
            )
        });
        let all = ws.commit(events.collect());
        let ui = Ui::start(&ws, &[]);

        let whole = ui.get("/api/timeline?limit=2000");
        assert!(seqs(&whole).ends_with(&all));
        assert_eq!(
            (&whole["has_more"], &whole["next_before_seq"]),
            (&json!(false), &Value::Null)
        );
        assert_eq!(whole["head_seq"], *all.last().unwrap());

        // Backwards, with and without a filter: every event once.
        for (filter, expected) in [
            ("", seqs(&whole)),
            ("&session=s1", all.iter().copied().step_by(3).collect()),
            ("&file=rare.txt", vec![all[5]]),
            ("&file=nowhere", vec![]),
        ] {
            let (mut found, mut from) = (Vec::new(), String::new());
            loop {
                let page = ui.get(&format!("/api/timeline?limit=7{filter}{from}"));
                assert!(seqs(&page).len() <= 7);
                found.splice(0..0, seqs(&page));
                if page["next_before_seq"].is_null() {
                    break;
                }
                from = format!("&before_seq={}", page["next_before_seq"]);
            }
            assert_eq!(found, expected, "{filter}");

            // Forwards.
            let (mut found, mut after) = (Vec::new(), 0);
            loop {
                let page = ui.get(&format!("/api/timeline?limit=7{filter}&after_seq={after}"));
                found.extend(seqs(&page));
                after = page["next_after_seq"].as_u64().unwrap();
                if page["has_more"] == false {
                    break;
                }
            }
            assert_eq!(found, expected, "{filter}");
            assert_eq!(after, *all.last().unwrap());
        }

        // Nothing new, then one more event.
        let head = *all.last().unwrap();
        let next = format!("/api/timeline?after_seq={head}");
        assert_eq!(seqs(&ui.get(&next)), [0; 0]);
        assert_eq!(ui.get("/api/pulse")["head_seq"], head);
        let new = ws.commit(vec![event(
            "s3",
            "new.txt",
            FileState::default(),
            states[0].clone(),
        )]);
        assert_eq!(ui.get("/api/pulse")["head_seq"], new[0]);
        assert_eq!(seqs(&ui.get(&next)), new);

        let summary = ui.get("/api/timeline/summary?buckets=10");
        let sessions = summary["sessions"].as_array().unwrap();
        let of = |name: &str| sessions.iter().find(|s| s["session_id"] == name).unwrap();
        assert_eq!(
            (&of("s1")["events"], &of("s2")["events"]),
            (&json!(20), &json!(40))
        );
        assert_eq!(of("s1")["first_seq"], all[0]);
        assert_eq!(summary["files"][0]["path"], "new.txt");
        let buckets = summary["buckets"].as_array().unwrap();
        let sum: u64 = buckets.iter().map(|b| b["events"].as_u64().unwrap()).sum();
        assert_eq!(json!(sum), summary["events_covered"]);
        assert!(buckets.iter().all(|b| b["index"].as_u64().unwrap() < 10));

        for bad in [
            "after_seq=1&before_seq=2",
            "after_seq=x",
            "limit=-1",
            "op=nonsense",
            "file=../x",
            "branch=a/b",
        ] {
            assert_eq!(ui.try_get(&format!("/api/timeline?{bad}")).0, 400, "{bad}");
        }
        // Nothing before the first event, and no overflow at the ends.
        assert_eq!(seqs(&ui.get("/api/timeline?before_seq=0")), [0; 0]);
        let end = u64::MAX;
        assert_eq!(
            seqs(&ui.get(&format!("/api/timeline?after_seq={end}"))),
            [0; 0]
        );
        assert_eq!(
            ui.get(&format!("/api/timeline?before_seq={end}"))["head_seq"],
            new[0]
        );
        for path in [
            "/api/pulse",
            "/api/timeline",
            "/api/timeline/summary",
            "/api/line-stats?seqs=1",
        ] {
            assert_eq!(
                ui.http("GET", path, &[("Host", "attacker.example")], "").0,
                403
            );
        }
    }
}

#[test]
fn changed_lines_are_counted_like_the_diff_counts_them() {
    let ws = Ws::new(&[], true);
    let none = FileState::default;
    let old = ws.put(b"a\nb\nc\n");
    let new = ws.put(b"a\nB\nc\nd\n");
    let binary = ws.put(b"\0\x01");
    let big = ws.put("line\n".repeat(200_000).as_bytes());
    let mut lost = ws.put(b"x");
    lost.content_hash = Some(ContentHash::of(b"never stored"));
    let mut dir = none();
    (dir.exists, dir.kind) = (true, Some(FileKind::Dir));
    let all = ws.commit(vec![
        event("s", "f", none(), old.clone()),
        event("s", "f", old.clone(), new.clone()),
        event("s", "f", new.clone(), none()),
        event("s", "bin", none(), binary),
        event("s", "big", none(), big),
        event("s", "lost", none(), lost),
        event("s", "dir", none(), dir),
        event("s", "mode", old.clone(), old),
    ]);
    let ui = Ui::start(&ws, &[]);
    let list = |seqs: &[u64]| {
        seqs.iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",")
    };
    // The second time from the cache.
    for _ in 0..2 {
        let answer = ui.get(&format!("/api/line-stats?seqs={}", list(&all)));
        assert_eq!(answer["pending"], json!([]));
        let stats = answer["stats"].as_array().unwrap();
        let states: Vec<_> = stats.iter().map(|s| s["state"].as_str().unwrap()).collect();
        assert_eq!(
            states,
            [
                "ok",
                "ok",
                "ok",
                "binary",
                "too_large",
                "unavailable",
                "ok",
                "ok"
            ]
        );
        for (stat, lines) in stats.iter().zip([[3, 0, 0], [1, 0, 1], [0, 4, 0]]) {
            assert_eq!(
                json!([stat["added"], stat["deleted"], stat["modified"]]),
                json!(lines)
            );
            let diff = ui.get(&format!("/api/diff?seq={}", stat["seq"]));
            for kind in ["added", "deleted", "modified"] {
                assert_eq!(stat[kind], diff[format!("{kind}_lines")], "{stat}");
            }
        }
        assert_eq!(stats[7]["modified"], 0);
    }
    let missing = ui.get("/api/line-stats?seqs=999999");
    assert_eq!(missing["stats"][0]["state"], "not_found");
    for bad in [
        "",
        "?seqs=",
        "?seqs=1,x",
        &format!("?seqs={}", list(&[1; 201])),
    ] {
        assert_eq!(ui.try_get(&format!("/api/line-stats{bad}")).0, 400);
    }
}

#[test]
fn a_merge_names_its_source_and_shows_what_its_test_printed() {
    let ws = Ws::new(&[("a.txt", "a\n")], true);
    ws.ok(&["fork", "@head", "--name", "work", "--state-dir", "state"]);
    let _ = fs::remove_file(ws.root.join("state/forks/work/a.txt"));
    ws.write("state/forks/work", "a.txt", "a\nmore\n");
    let go = ws.root.join("go");
    let test = format!(
        "echo checking; while [ ! -e {} ]; do sleep 0.01; done; echo wrong >&2; cat verdict 2>/dev/null; exit $(cat {})",
        go.display(),
        go.display()
    );
    let ui = Ui::start(&ws, &["--merge-test", &test]);
    let ask = json!({ "source": "work", "target": "main" });
    let finished = || {
        wait_until("merge job", || {
            ui.get("/api/merge")["job"]["state"] != "running"
        });
        ui.get("/api/merge")["job"].clone()
    };

    ui.done("/api/merge/preview", &set(ask.clone(), "run_test", true));
    // While it runs.
    wait_until("output", || {
        ui.get("/api/merge")["job"]["test_output"]["text"] == "checking\n"
    });
    let pulse = ui.get("/api/pulse")["merge"].clone();
    assert_eq!(
        (&pulse["state"], &pulse["action"]),
        (&json!("running"), &json!("preview"))
    );
    fs::write(&go, "3").unwrap();
    let failed = finished();
    assert_eq!(failed["report"]["status"], "test_failed");
    assert_eq!(failed["report"]["test"]["exit_code"], 3);
    assert_eq!(failed["test_output"]["text"], "checking\nwrong\n");
    assert_eq!(failed["test_output"]["truncated"], false);

    // Without a test there is no output, least of all the earlier one.
    ui.done("/api/merge/preview", &ask);
    let ready = finished();
    assert_eq!(ready["test_output"], Value::Null);

    fs::write(&go, "0").unwrap();
    let token = ready["report"]["plan_token"].clone();
    ui.done("/api/merge/execute", &set(ask, "plan_token", token));
    let merged = finished();
    assert_eq!(merged["report"]["status"], "merged", "{merged}");
    assert_eq!(merged["test_output"]["text"], "checking\nwrong\n");

    let page = ui.get("/api/timeline?branch=*");
    let events = page["events"].as_array().unwrap();
    let merge = &events.last().unwrap()["merge"];
    assert_eq!(merge["source_branch"], "work");
    assert_eq!(merge["source_seq"], merged["report"]["source"]["seq"]);
    assert_eq!(merge["changed_paths"], 1);
    assert_eq!(merge["test"]["exit_code"], 0);
    let fork = events.iter().find(|ev| ev["op"] == "Fork").unwrap();
    assert_eq!(fork["fork"]["parent_branch"], "main");
    // The older interface says the same, and only the merge is on the target branch.
    let history = ui.get("/api/history?op=merge");
    assert_eq!(&history["events"][0]["merge"], merge);
    let on_main = ui.get("/api/timeline?branch=main");
    assert!(
        on_main["events"]
            .as_array()
            .unwrap()
            .iter()
            .all(|ev| ev["branch_id"] == "main")
    );
    let seq = merged["report"]["merge_seq"].as_u64().unwrap();
    let lines = &ui.get(&format!("/api/line-stats?seqs={seq}"))["stats"][0];
    assert_eq!((&lines["added"], &lines["files"]), (&json!(1), &json!(1)));
}

/// Polling must leave the writes alone that the daemon is still joining.
#[test]
fn polling_a_mounted_branch_flushes_nothing_and_agrees_with_the_overview() {
    let mut ws = Ws::new(&[("a.txt", "a\n"), ("b.txt", "b\n")], true);
    if !ws.mount() {
        return;
    }
    let ui = Ui::start(&ws, &[]);
    ui.done("/api/checkpoints", &json!({ "name": "cp" }));
    ws.read("mnt/a.txt");
    ws.read("mnt/b.txt");
    // Who the reads are attributed to depends on what the tests were started from.
    let read = ui.get("/api/readsets")["entries"][0].clone();
    let session = read["session_id"].as_str().unwrap();
    let mut claim = vec!["claim", "add", "--state-dir", "state", "--session", session];
    claim.extend([
        "--kind",
        "summary",
        "--summary",
        "about both",
        "--paths",
        "a.txt",
        "b.txt",
    ]);
    ws.ok(&claim);

    let agrees = || {
        let (pulse, overview) = (ui.get("/api/pulse"), ui.get("/api/overview"));
        for (one, other) in [
            ("open_conflicts", "open_conflicts"),
            ("checkpoints", "checkpoints_count"),
            ("claims", "total_claims"),
            ("stale_claims", "stale_claims"),
            ("daemon_online", "daemon_online"),
        ] {
            assert_eq!(pulse[one], overview[other], "{one}");
        }
        pulse
    };
    let before = agrees();
    assert_eq!(
        (&before["claims"], &before["stale_claims"]),
        (&json!(1), &json!(0))
    );
    assert_eq!(before["daemon_online"], true);

    ws.write("mnt", "a.txt", "changed\n");
    let head = before["head_seq"].clone();
    for _ in 0..3 {
        assert_eq!(ui.get("/api/pulse")["head_seq"], head);
        assert_eq!(
            seqs(&ui.get(&format!("/api/timeline?after_seq={head}"))),
            [0; 0]
        );
        ui.get("/api/timeline/summary");
    }
    // The preview of a restore has to see everything, so it does flush.
    let ask = json!({ "rev": "cp", "paths": ["a.txt"] });
    let preview = ui.done("/api/restore/preview", &ask);
    assert_eq!(preview["affected_files"].as_array().unwrap().len(), 1);
    assert_eq!(
        seqs(&ui.get(&format!("/api/timeline?after_seq={head}"))).len(),
        1
    );
    assert_eq!(agrees()["stale_claims"], 1);

    // What changed after the claim had become stale is explained as well.
    ws.write("mnt", "b.txt", "changed\n");
    let claim = ui.get("/api/claims")["claims"][0].clone();
    let last = ui.get("/api/pulse")["head_seq"].as_u64().unwrap();
    let reasons = claim["stale_reasons"].as_array().unwrap();
    let culprits: Vec<_> = reasons
        .iter()
        .map(|r| (&r["path"], &r["culprit_seq"]))
        .collect();
    assert_eq!(
        culprits,
        [
            (&json!("a.txt"), &json!(last - 1)),
            (&json!("b.txt"), &json!(last))
        ]
    );

    ws.write("mnt", "a.txt", "changed after the preview\n");
    let body = set(
        ask.clone(),
        "preview_token",
        preview["preview_token"].clone(),
    );
    ui.refused("/api/restore", &body, 409, "PREVIEW_STALE");
    assert_eq!(ws.read("mnt/a.txt"), "changed after the preview\n");
    let fresh = ui.done("/api/restore/preview", &ask);
    ui.done(
        "/api/restore",
        &set(ask, "preview_token", fresh["preview_token"].clone()),
    );
    assert_eq!(ws.read("mnt/a.txt"), "a\n");
}
