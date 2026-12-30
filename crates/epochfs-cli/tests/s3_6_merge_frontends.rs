//! S3-6: the command line, MCP and the workbench come to the same conclusion about a merge, and the
//! latter two only execute a merge that was previewed.

#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use epochfs_core::wal_meta::MetaDb;
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(30);
const WORK: &str = "state/forks/work";

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct Ws {
    root: PathBuf,
    daemon: Option<Child>,
}

impl Ws {
    /// `main` with `files`, and a fork `work` of it.
    fn new(files: &[(&str, &str)]) -> Self {
        let ws = Self::v2(files);
        MetaDb::open(ws.path("state/meta.db"))
            .unwrap()
            .upgrade_schema_to_v3(1)
            .unwrap();
        ws.ok(&["fork", "@head", "--name", "work", "--state-dir", "state"]);
        ws
    }

    fn v2(files: &[(&str, &str)]) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/s3-6-tmp")
            .join(format!("{}-{id}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let ws = Self {
            root: fs::canonicalize(root).unwrap(),
            daemon: None,
        };
        for sub in ["lower", "mnt", "xdg", "run"] {
            fs::create_dir(ws.path(sub)).unwrap();
        }
        for (path, text) in files {
            ws.write("lower", path, text);
        }
        ws.ok(&["init", "--lower", "lower", "--state-dir", "state"]);
        ws
    }

    fn path(&self, sub: &str) -> PathBuf {
        self.root.join(sub)
    }

    fn read(&self, path: &str) -> String {
        fs::read_to_string(self.path(path)).unwrap()
    }

    fn write(&self, dir: &str, path: &str, text: impl AsRef<[u8]>) {
        let to = self.path(dir).join(path);
        fs::create_dir_all(to.parent().unwrap()).unwrap();
        // Unmounted branches can share inodes, so a file has to be replaced, not changed.
        if dir != "mnt" {
            let _ = fs::remove_file(&to);
        }
        fs::write(to, text).unwrap();
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_epochfs"));
        cmd.args(args)
            .current_dir(&self.root)
            .env("XDG_STATE_HOME", self.path("xdg"))
            .env("EPOCHFS_RUNTIME_DIR", self.path("run"))
            .env("EPOCHFS_LANG", "en")
            .env_remove("EPOCHFS_SESSION")
            .env_remove("EPOCHFS_ACTOR");
        cmd
    }

    fn ok(&self, args: &[&str]) {
        let out = self.cmd(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
    }

    /// `false` when this machine cannot mount FUSE.
    fn mount_main(&mut self) -> bool {
        let fuse = File::options().read(true).write(true).open("/dev/fuse");
        if fuse.is_err() {
            eprintln!("skipped: /dev/fuse unavailable");
            return false;
        }
        let ready = self.path("ready");
        let mut child = self
            .cmd(&["mount", "--lower", "lower", "--state-dir", "state"])
            .args(["--branch", "main", "--mountpoint", "mnt", "--ready-file"])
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
}

impl Drop for Ws {
    fn drop(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            let _ = self.cmd(&["unmount", "--mountpoint", "mnt"]).output();
            let _ = Command::new("fusermount3")
                .args(["-u", "-z"])
                .arg(self.path("mnt"))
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
        assert!(start.elapsed() < TIMEOUT, "timed out: {what}");
        sleep(Duration::from_millis(5));
    }
}

/// One merge, as every front end can be asked for it.
#[derive(Clone, Default)]
struct Ask {
    source: &'static str,
    target: &'static str,
    union: Vec<&'static str>,
    /// Path, choice, token.
    resolve: Vec<(String, &'static str, String)>,
    allow_reintroduce: bool,
    test: Option<&'static str>,
}

impl Ask {
    fn work_into_main() -> Self {
        Self {
            source: "work",
            target: "main",
            ..Self::default()
        }
    }

    fn json(&self) -> Value {
        let resolve: Vec<Value> = self
            .resolve
            .iter()
            .map(|(path, choice, token)| json!({ "path": path, "choice": choice, "token": token }))
            .collect();
        json!({
            "source": self.source,
            "target": self.target,
            "union": self.union,
            "resolve": resolve,
            "allow_reintroduce": self.allow_reintroduce,
        })
    }
}

fn with(mut value: Value, key: &str, more: impl Into<Value>) -> Value {
    value[key] = more.into();
    value
}

trait FrontEnd {
    fn preview(&mut self, ask: &Ask) -> Value;
    fn execute(&mut self, ask: &Ask, plan_token: &str) -> Value;
}

struct Cli<'a>(&'a Ws);

impl Cli<'_> {
    fn run(&self, ask: &Ask, more: &[&str]) -> Value {
        let mut cmd = self
            .0
            .cmd(&["merge", ask.source, "--into", ask.target, "--json"]);
        cmd.args(["--state-dir", "state"]).args(more);
        for path in &ask.union {
            cmd.args(["--union", path]);
        }
        for (path, choice, token) in &ask.resolve {
            cmd.arg("--resolve").arg(format!("{path}={choice}@{token}"));
        }
        if ask.allow_reintroduce {
            cmd.arg("--allow-reintroduce");
        }
        if let Some(test) = ask.test {
            cmd.args(["--test", test]);
        }
        let out = cmd.output().unwrap();
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{e}: {out:?}"))
    }
}

impl FrontEnd for Cli<'_> {
    fn preview(&mut self, ask: &Ask) -> Value {
        self.run(ask, &["--dry-run", "--conflict-text"])
    }

    fn execute(&mut self, ask: &Ask, plan_token: &str) -> Value {
        self.run(ask, &["--expect-plan", plan_token])
    }
}

struct Mcp {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Mcp {
    fn start(ws: &Ws, test: Option<&str>) -> Self {
        let mut cmd = ws.cmd(&["mcp", "--state-dir", "state"]);
        if let Some(test) = test {
            cmd.args(["--merge-test", test]);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut mcp = Self {
            stdin: child.stdin.take().unwrap(),
            stdout: BufReader::new(child.stdout.take().unwrap()),
            child,
        };
        mcp.request(
            "initialize",
            json!({ "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": { "name": "t", "version": "1" } }),
        );
        mcp
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        let request = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        writeln!(self.stdin, "{request}").unwrap();
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    }

    fn call(&mut self, tool: &str, args: Value) -> Value {
        self.request("tools/call", json!({ "name": tool, "arguments": args }))
    }

    /// The report, after checking that an unfinished merge cannot be taken for a finished one.
    fn report(&mut self, tool: &str, args: Value) -> Value {
        let result = self.call(tool, args)["result"].clone();
        let report = result["structuredContent"].clone();
        let text: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, report);
        let merged = matches!(report["status"].as_str(), Some("merged" | "up_to_date"));
        assert_eq!(
            result["isError"],
            tool == "merge_apply" && !merged,
            "{result}"
        );
        report
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl FrontEnd for Mcp {
    fn preview(&mut self, ask: &Ask) -> Value {
        self.report(
            "merge_preview",
            with(ask.json(), "run_test", ask.test.is_some()),
        )
    }

    fn execute(&mut self, ask: &Ask, plan_token: &str) -> Value {
        self.report("merge_apply", with(ask.json(), "plan_token", plan_token))
    }
}

struct Web {
    child: Child,
    addr: String,
    csrf: String,
}

impl Web {
    fn start(ws: &Ws, test: Option<&str>) -> Self {
        let mut cmd = ws.cmd(&["ui", "--state-dir", "state", "--port", "0"]);
        if let Some(test) = test {
            cmd.args(["--merge-test", test]);
        }
        let mut child = cmd.stdout(Stdio::piped()).spawn().unwrap();
        let mut banner = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut banner)
            .unwrap();
        let (_, rest) = banner.split_once("http://").unwrap();
        let addr = rest.split([' ', '\n']).next().unwrap().to_owned();
        let mut web = Self {
            child,
            addr,
            csrf: String::new(),
        };
        let (_, page) = web.http("GET", "/", &[], "");
        let (_, rest) = page
            .split_once("name=\"epochfs-ui-token\" content=\"")
            .unwrap();
        web.csrf = rest.split('"').next().unwrap().to_owned();
        web
    }

    /// `headers` can replace `Host`.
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

    fn post(&self, path: &str, body: &Value) -> (u16, Value) {
        let token = [("X-EpochFS-UI-Token", self.csrf.as_str())];
        let (status, body) = self.http("POST", path, &token, &body.to_string());
        (status, serde_json::from_str(&body).unwrap())
    }

    fn job(&self) -> Value {
        let (status, body) = self.http("GET", "/api/merge", &[], "");
        assert_eq!(status, 200);
        serde_json::from_str::<Value>(&body).unwrap()["job"].clone()
    }

    fn report(&self, path: &str, body: &Value) -> Value {
        let (status, started) = self.post(path, body);
        assert_eq!(status, 200, "{started}");
        let mut job = Value::Null;
        wait_until("merge job", || {
            job = self.job();
            job["state"] != "running"
        });
        assert_eq!(job["id"], started["job"]["id"]);
        assert_eq!(job["state"], "done", "{job}");
        job["report"].clone()
    }
}

impl Drop for Web {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl FrontEnd for Web {
    fn preview(&mut self, ask: &Ask) -> Value {
        self.report(
            "/api/merge/preview",
            &with(ask.json(), "run_test", ask.test.is_some()),
        )
    }

    fn execute(&mut self, ask: &Ask, plan_token: &str) -> Value {
        self.report(
            "/api/merge/execute",
            &with(ask.json(), "plan_token", plan_token),
        )
    }
}

fn front_ends<'a>(ws: &'a Ws, test: Option<&str>) -> [(&'static str, Box<dyn FrontEnd + 'a>); 3] {
    [
        ("cli", Box::new(Cli(ws))),
        ("mcp", Box::new(Mcp::start(ws, test))),
        ("web", Box::new(Web::start(ws, test))),
    ]
}

/// What a front end adds to the report by itself, or what differs from run to run.
fn conclusion(mut report: Value) -> Value {
    let fields = report.as_object_mut().unwrap();
    fields.remove("exit_code");
    fields.remove("test_output_tail");
    if let Some(copy) = report.pointer_mut("/test/copy") {
        *copy = json!(!copy.is_null());
    }
    report
}

/// Previews `ask` everywhere, and requires the same report from all.
fn preview_everywhere(ws: &Ws, ask: &Ask) -> Value {
    // Records changes made without a mount, so that everyone starts from the same versions.
    let _ = Cli(ws).run(ask, &["--dry-run"]);
    let mut first = None;
    for (name, mut front_end) in front_ends(ws, ask.test) {
        let report = conclusion(front_end.preview(ask));
        let expected = first.get_or_insert_with(|| report.clone());
        assert_eq!(&report, expected, "{name}");
    }
    first.unwrap()
}

/// Builds the workspace once per front end, and requires the same outcome everywhere: the report
/// and the files of the target.
fn execute_everywhere(set_up: impl Fn() -> Ws, ask: &Ask) -> Value {
    let mut first = None;
    for i in 0..3 {
        let ws = set_up();
        let (name, mut front_end) = front_ends(&ws, ask.test).into_iter().nth(i).unwrap();
        let preview = front_end.preview(&Ask {
            test: None,
            ..ask.clone()
        });
        let token = preview["plan_token"].as_str().unwrap();
        let mut report = conclusion(front_end.execute(ask, token));
        // Covers modification times, which differ between the workspaces.
        report.as_object_mut().unwrap().remove("plan_token");
        let files: Vec<(String, Vec<u8>)> = files_below(&ws.path("lower"));
        let expected = first.get_or_insert_with(|| (report.clone(), files.clone()));
        assert_eq!(report, expected.0, "{name}");
        assert_eq!(files, expected.1, "{name}");
    }
    first.unwrap().0
}

fn files_below(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files_below(&path));
        } else {
            out.push((
                path.file_name().unwrap().to_str().unwrap().to_owned(),
                fs::read(&path).unwrap(),
            ));
        }
    }
    out.sort();
    out
}

const LINES: &str = "one\ntwo\nthree\nfour\nfive\n";

fn base() -> Ws {
    Ws::new(&[
        ("a.txt", LINES),
        ("log.md", "start\n"),
        ("gone.txt", "x\n"),
        ("bin", "\0 1"),
        ("lib.py", "def fetch_rows(n):\n    return n\n"),
        ("app.py", "import lib\n"),
    ])
}

/// Both sides change a file, in different places.
fn clean() -> Ws {
    let ws = base();
    ws.write("lower", "a.txt", LINES.replace("one", "ONE"));
    ws.write(WORK, "a.txt", LINES.replace("five", "FIVE"));
    ws.write(WORK, "new.txt", "new\n");
    ws
}

fn conflicting() -> Ws {
    let ws = base();
    ws.write("lower", "a.txt", LINES.replace("two", "MAIN"));
    ws.write(WORK, "a.txt", LINES.replace("two", "WORK"));
    ws.write("lower", "log.md", "start\nmain\n");
    ws.write(WORK, "log.md", "start\nwork\n");
    ws.write("lower", "gone.txt", "changed\n");
    fs::remove_file(ws.path(WORK).join("gone.txt")).unwrap();
    ws.write("lower", "bin", "\0 2");
    ws.write(WORK, "bin", "\0 3");
    ws.write("lower", "both.txt", "\0 main");
    ws.write(WORK, "both.txt", "\0 work");
    ws
}

fn renamed_function() -> Ws {
    let ws = base();
    ws.write(WORK, "lib.py", "def load_rows(n):\n    return n\n");
    ws.write("lower", "app.py", "import lib\nlib.fetch_rows(3)\n");
    ws
}

/// Chooses `choice` for every conflict of `preview`.
fn resolve_all(preview: &Value, choice: &'static str) -> Vec<(String, &'static str, String)> {
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    preview["conflicts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (text(&c["path"]), choice, text(&c["token"])))
        .collect()
}

#[test]
fn previews_are_the_same_everywhere() {
    let ask = Ask::work_into_main();

    let ready = preview_everywhere(&clean(), &ask);
    assert_eq!(ready["status"], "ready");
    assert_eq!(ready["text_merged"], json!(["a.txt"]));
    assert!(ready["plan_token"].is_string());

    let ws = conflicting();
    let conflict = preview_everywhere(&ws, &ask);
    assert_eq!(conflict["status"], "conflict");
    assert_eq!(conflict["plan_token"], Value::Null);
    let kinds: Vec<&str> = conflict["conflicts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["kind"].as_str().unwrap())
        .collect();
    for kind in ["text", "binary", "deleted_and_changed", "both_added"] {
        assert!(kinds.contains(&kind), "{kind}: {kinds:?}");
    }
    let text = conflict["conflict_texts"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("<<<<<<< main\nMAIN\n=======\nWORK\n>>>>>>> work\n"),
        "{text}"
    );
    let resolved = Ask {
        union: vec!["log.md"],
        resolve: resolve_all(&conflict, "source")
            .into_iter()
            .filter(|(path, ..)| path != "log.md")
            .collect(),
        ..ask.clone()
    };
    assert_eq!(preview_everywhere(&ws, &resolved)["status"], "ready");

    let alerts = preview_everywhere(&renamed_function(), &ask);
    assert_eq!(alerts["status"], "ready");
    assert_eq!(alerts["alerts"][0]["name"], "fetch_rows");
    assert_ne!(alerts["readset_coverage"], "complete");

    assert_eq!(preview_everywhere(&base(), &ask)["status"], "up_to_date");

    let same = Ask {
        source: "main",
        ..ask.clone()
    };
    let refused = preview_everywhere(&base(), &same);
    assert_eq!(refused["refusal"]["code"], "same_branch");
    let refused = preview_everywhere(&Ws::v2(&[("a", "a")]), &same);
    assert_eq!(refused["refusal"]["code"], "needs_v3");
}

#[test]
fn merges_and_their_tests_end_the_same_everywhere() {
    let ask = Ask::work_into_main();
    let merged = execute_everywhere(clean, &ask);
    assert_eq!(merged["status"], "merged");
    assert_eq!(merged["test"], Value::Null);

    let passing = Ask {
        test: Some("grep -q ONE a.txt && grep -q FIVE a.txt"),
        ..ask.clone()
    };
    let passed = execute_everywhere(clean, &passing);
    assert_eq!(passed["status"], "merged");
    assert_eq!(passed["test"]["passed"], true);

    let failing = Ask {
        test: Some("echo why >&2; exit 7"),
        ..ask.clone()
    };
    let failed = execute_everywhere(clean, &failing);
    assert_eq!(failed["status"], "test_failed");
    assert_eq!(failed["test"]["exit_code"], 7);
    let failed = preview_everywhere(&clean(), &failing);
    assert_eq!(failed["status"], "test_failed");
    assert_eq!(failed["plan_token"], Value::Null);

    // An agent has to see why.
    let ws = clean();
    let report = Mcp::start(&ws, failing.test).preview(&failing);
    let output = report["test_output_tail"].as_str().unwrap();
    assert!(output.ends_with("why"), "{output}");
}

#[test]
fn a_restore_that_dropped_changes_is_respected_everywhere() {
    let ws = clean();
    let ask = Ask::work_into_main();
    // `work` is forked again after the change, and `main` then goes back to before it.
    let merged = Cli(&ws).run(&ask, &[]);
    assert_eq!(merged["status"], "merged");
    ws.ok(&["fork", "@head", "--name", "later", "--state-dir", "state"]);
    ws.write("state/forks/later", "later.txt", "x\n");
    let undo = merged["undo_revision"].as_str().unwrap();
    ws.ok(&["restore", undo, "--branch", "main", "--state-dir", "state"]);

    let ask = Ask {
        source: "later",
        ..ask
    };
    let refused = preview_everywhere(&ws, &ask);
    assert_eq!(refused["refusal"]["code"], "reintroduces", "{refused}");
    let allowed = Ask {
        allow_reintroduce: true,
        ..ask
    };
    assert_eq!(preview_everywhere(&ws, &allowed)["status"], "ready");
}

#[test]
fn a_change_to_either_branch_needs_a_new_preview() {
    let ask = Ask::work_into_main();
    for i in 0..3 {
        for changed in ["lower", WORK] {
            let ws = clean();
            let (name, mut front_end) = front_ends(&ws, None).into_iter().nth(i).unwrap();
            let old = front_end.preview(&ask)["plan_token"].clone();
            let old = old.as_str().unwrap();
            ws.write(changed, "unrelated.txt", "x\n");
            let before = files_below(&ws.path("lower"));
            let stale = front_end.execute(&ask, old);
            assert_eq!(stale["status"], "refused", "{name} {changed}");
            assert_eq!(stale["refusal"]["code"], "plan_changed", "{name} {changed}");
            assert_eq!(files_below(&ws.path("lower")), before, "{name} {changed}");

            let new = front_end.preview(&ask)["plan_token"].clone();
            let merged = front_end.execute(&ask, new.as_str().unwrap());
            assert_eq!(merged["status"], "merged", "{name} {changed}");
            // Sending it again must not merge anything else.
            let again = front_end.execute(&ask, new.as_str().unwrap());
            assert_eq!(again["status"], "up_to_date", "{name} {changed}");
        }
    }
}

/// The merge is worked out again when the target moves on, and nobody has agreed to that plan.
#[test]
fn a_change_after_the_check_and_before_the_commit_needs_a_new_preview() {
    let ask = Ask::work_into_main();
    for i in 0..3 {
        let ws = clean();
        let test = format!(
            "touch {0}/started; while [ ! -e {0}/go ]; do sleep 0.01; done",
            ws.root.display()
        );
        let (started, go) = (ws.path("started"), ws.path("go"));
        let token = Cli(&ws).preview(&ask)["plan_token"].clone();
        let token = token.as_str().unwrap();
        let (name, mut front_end) = front_ends(&ws, Some(&test)).into_iter().nth(i).unwrap();
        // Only the command line takes the test with the request.
        let ask = Ask {
            test: Some(String::leak(test)),
            ..ask.clone()
        };
        let report = std::thread::scope(|scope| {
            scope.spawn(|| {
                wait_until("the test runs", || started.exists());
                ws.write("lower", "unrelated.txt", "x\n");
                File::create(&go).unwrap();
            });
            front_end.execute(&ask, token)
        });
        assert_eq!(report["status"], "refused", "{name}");
        assert_eq!(report["refusal"]["code"], "plan_changed", "{name}");
        assert_eq!(report["attempts"], 2, "{name}");
        assert_eq!(ws.read("lower/a.txt"), LINES.replace("one", "ONE"));
        assert!(!ws.path("lower/new.txt").exists(), "{name}");
    }
}

#[test]
fn a_mounted_target_shows_who_read_what_and_is_merged_by_its_daemon() {
    let mut ws = base();
    ws.write(WORK, "lib.py", "def load_rows(n):\n    return n\n");
    if !ws.mount_main() {
        return;
    }
    let edit = "cat mnt/lib.py >/dev/null; printf 'import lib\\nlib.fetch_rows(3)\\n' > mnt/app.py";
    ws.ok(&[
        "run",
        "--session",
        "s1",
        "--actor",
        "agent:t",
        "--",
        "sh",
        "-c",
        edit,
    ]);

    let ask = Ask::work_into_main();
    let preview = preview_everywhere(&ws, &ask);
    assert_eq!(preview["alerts"][0]["name"], "fetch_rows");
    assert_eq!(preview["stale_reads"][0]["session_id"], "s1");
    assert_eq!(preview["readset_coverage"], "incomplete");

    // Reading more does not invalidate the preview, writing does.
    ws.read("mnt/a.txt");
    let mut web = Web::start(&ws, None);
    let token = preview["plan_token"].as_str().unwrap();
    ws.write("mnt", "log.md", "more\n");
    let stale = web.execute(&ask, token);
    assert_eq!(stale["refusal"]["code"], "plan_changed");
    let token = web.preview(&ask)["plan_token"].clone();
    ws.read("mnt/a.txt");
    let merged = web.execute(&ask, token.as_str().unwrap());
    assert_eq!(merged["status"], "merged", "{merged}");
    assert!(ws.read("mnt/lib.py").contains("load_rows"));
}

#[test]
fn requests_cannot_choose_a_command_or_skip_the_preview() {
    let ws = clean();
    let ask = Ask::work_into_main().json();
    let marker = ws.path("ran");
    let command = format!("touch {}", marker.display());

    let web = Web::start(&ws, None);
    for path in ["/api/merge/preview", "/api/merge/execute"] {
        for (field, value) in [
            ("test", json!(command)),
            ("test_command", json!(command)),
            ("run_test", json!(command)),
            ("source", json!("../../etc")),
            (
                "resolve",
                json!([{ "path": "a", "choice": "file:/etc/passwd", "token": "0" }]),
            ),
        ] {
            let body = with(with(ask.clone(), "plan_token", "0"), field, value);
            assert_eq!(web.post(path, &body).0, 400, "{path} {field}");
        }
        let body = with(ask.clone(), "plan_token", "0").to_string();
        let csrf = ("X-EpochFS-UI-Token", web.csrf.as_str());
        assert_eq!(web.http("POST", path, &[], &body).0, 403);
        let host = ("Host", "attacker.example");
        assert_eq!(web.http("POST", path, &[csrf, host], &body).0, 403);
        let origin = ("Origin", "http://attacker.example");
        assert_eq!(web.http("POST", path, &[csrf, origin], &body).0, 403);
    }
    let host = ("Host", "attacker.example");
    assert_eq!(web.http("GET", "/api/merge", &[host], "").0, 403);
    // No preview, and no test to run.
    assert_eq!(web.post("/api/merge/execute", &ask).0, 400);
    let run_test = with(ask.clone(), "run_test", true);
    assert_eq!(web.post("/api/merge/preview", &run_test).0, 400);
    assert_eq!(web.job(), Value::Null, "nothing may have been started");

    let mut mcp = Mcp::start(&ws, None);
    let token = "0123456789abcdef";
    let file = json!([{ "path": "a=file:b", "choice": "source", "token": token }]);
    for (tool, args) in [
        ("merge_preview", with(ask.clone(), "test", command.clone())),
        ("merge_preview", with(ask.clone(), "plan_token", "0")),
        ("merge_preview", run_test),
        ("merge_preview", with(ask.clone(), "resolve", file)),
        ("merge_preview", with(ask.clone(), "source", "--test=x")),
        ("merge_apply", ask.clone()),
        (
            "merge_apply",
            with(with(ask.clone(), "plan_token", "0"), "run_test", false),
        ),
    ] {
        let response = mcp.call(tool, args.clone());
        assert_eq!(response["error"]["code"], -32602, "{tool} {args}");
    }
    assert!(!marker.exists());
    assert!(!ws.path("lower/new.txt").exists());

    let out = ws
        .cmd(&["ui", "--state-dir", "state", "--port", "0"])
        .args(["--host", "0.0.0.0", "--merge-test", "true"])
        .output()
        .unwrap();
    assert!(!out.status.success());
}

#[test]
fn the_workbench_runs_one_merge_at_a_time() {
    let ws = clean();
    let go = ws.path("go");
    let test = format!("while [ ! -e {} ]; do sleep 0.01; done", go.display());
    let web = Web::start(&ws, Some(&test));
    let ask = with(Ask::work_into_main().json(), "run_test", true);
    assert_eq!(web.post("/api/merge/preview", &ask).0, 200);
    let (status, busy) = web.post("/api/merge/preview", &ask);
    assert_eq!((status, &busy["code"]), (409, &json!("MERGE_BUSY")));
    File::create(&go).unwrap();
    wait_until("the first one is done", || web.job()["state"] == "done");
    assert_eq!(web.job()["report"]["status"], "ready");
}
