//! `epochfs mcp` stdio entry regressions that need no FUSE mount: the real binary
//! serves MCP over stdio and dispatches tools back into itself against a seeded
//! state directory.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::model::{BranchId, ContentHash, RelPath, SessionId};
use epochfs_core::wal_meta::Journal;
use epochfs_core::workspace::write_workspace_json;
use serde_json::{Value, json};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "epochfs_cli_mcp_entry_{label}_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(unix)]
const SPACE_PATH: &str = "  ";
#[cfg(not(unix))]
const SPACE_PATH: &str = "  spaced.txt";

/// Seeds a workspace whose `first` session ReadSet contains dash-leading and whitespace-leading paths.
fn seed_state(root: &Path) -> PathBuf {
    let lower = root.join("lower");
    let state = root.join("state");
    fs::create_dir_all(&lower).unwrap();
    let files: [(&str, &[u8]); 3] = [
        ("-draft.txt", b"draft\n"),
        ("-draft,old.txt", b"old\n"),
        (SPACE_PATH, b"two spaces\n"),
    ];
    for (name, data) in files {
        fs::write(lower.join(name), data).unwrap();
    }
    let branch = BranchId::new("main");
    let (mut journal, _) = Journal::open(&state).unwrap();
    let cas = CasStore::open(&state, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower).unwrap();
    journal
        .ensure_baseline_seeded(&lower, &cas, &router, &branch)
        .unwrap();
    for (ts, (name, data)) in files.into_iter().enumerate() {
        journal
            .db()
            .upsert_readset_entry(
                &SessionId::new("first"),
                &branch,
                &RelPath::new(name).unwrap(),
                &ContentHash::of(data),
                1,
                100 + ts as i64,
            )
            .unwrap();
    }
    drop(journal);
    write_workspace_json(&state, "mcp-entry-ws", &lower).unwrap();
    state
}

fn epochfs_bin() -> PathBuf {
    std::env::var_os("EPOCHFS_BIN_OVERRIDE")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_epochfs")))
}

fn run_epochfs_mcp(state: &Path, lines: &[String]) -> Vec<Value> {
    let mut child = Command::new(epochfs_bin())
        .arg("mcp")
        .arg("--state-dir")
        .arg(state)
        .env_remove("EPOCHFS_ACTOR")
        .env_remove("EPOCHFS_SESSION")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn epochfs mcp");
    {
        let mut stdin = child.stdin.take().unwrap();
        for line in lines {
            writeln!(stdin, "{line}").unwrap();
        }
    }
    let out = child.wait_with_output().expect("wait epochfs mcp");
    assert!(
        out.status.success(),
        "epochfs mcp failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("bad JSON {l}: {e}")))
        .collect()
}

fn initialize(id: u64, version: &str) -> String {
    json!({
        "jsonrpc": "2.0", "id": id, "method": "initialize",
        "params": { "protocolVersion": version, "capabilities": {}, "clientInfo": { "name": "stdio-test", "version": "1" } }
    })
    .to_string()
}

#[test]
fn epochfs_mcp_entry_accepts_batches_only_under_2025_03_26() {
    let dir = TempDir::new("batch");
    let state = seed_state(&dir.0);
    let batch = r#"[{"jsonrpc":"2.0","id":2,"method":"ping"},{"jsonrpc":"2.0","id":3,"method":"tools/list"}]"#;
    let resps = run_epochfs_mcp(
        &state,
        &[
            initialize(1, "2025-03-26"),
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#.into(),
            batch.into(),
            r#"[{"jsonrpc":"2.0","method":"notifications/initialized"}]"#.into(),
            "[]".into(),
            initialize(4, "2025-11-25"),
            batch.into(),
        ],
    );
    assert_eq!(resps.len(), 5, "responses: {resps:#?}");
    assert_eq!(resps[0]["result"]["protocolVersion"], "2025-03-26");
    let arr = resps[1].as_array().expect("batch response array");
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["id"], 2);
    assert_eq!(arr[0]["result"], json!({}));
    assert_eq!(arr[1]["id"], 3);
    assert_eq!(arr[1]["result"]["tools"].as_array().unwrap().len(), 16);
    assert_eq!(resps[2]["error"]["code"], -32600);
    assert_eq!(resps[3]["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(resps[4]["id"], Value::Null);
    assert_eq!(resps[4]["error"]["code"], -32600);
}

#[test]
fn epochfs_mcp_entry_empty_object_batches_return_invalid_request_under_2025_03_26() {
    let dir = TempDir::new("batch_empty_obj");
    let state = seed_state(&dir.0);
    let resps = run_epochfs_mcp(
        &state,
        &[
            initialize(1, "2025-03-26"),
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#.into(),
            r#"[{},{"jsonrpc":"2.0","id":2,"method":"ping"}]"#.into(),
            r#"[{}]"#.into(),
            r#"[{"jsonrpc":"2.0","method":"notifications/initialized"}]"#.into(),
            r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#.into(),
            r#"[{"jsonrpc":"2.0","id":null,"method":"ping"},{"jsonrpc":"2.0","id":[1],"method":"ping"},{"id":{"bad":true}}]"#.into(),
            r#"{"jsonrpc":"2.0","id":4,"method":"ping"}"#.into(),
        ],
    );
    assert_eq!(resps.len(), 6, "responses: {resps:#?}");
    assert_eq!(resps[0]["id"], 1);
    assert_eq!(resps[0]["result"]["protocolVersion"], "2025-03-26");

    let mixed = resps[1].as_array().expect("mixed batch response array");
    assert_eq!(mixed.len(), 2, "mixed: {mixed:#?}");
    assert_eq!(mixed[0]["id"], Value::Null);
    assert_eq!(mixed[0]["error"]["code"], -32600);
    assert_eq!(mixed[1], json!({"jsonrpc": "2.0", "id": 2, "result": {}}));

    let single_invalid = resps[2].as_array().expect("[{}] response array");
    assert_eq!(
        single_invalid.len(),
        1,
        "single_invalid: {single_invalid:#?}"
    );
    assert_eq!(single_invalid[0]["id"], Value::Null);
    assert_eq!(single_invalid[0]["error"]["code"], -32600);

    assert_eq!(resps[3], json!({"jsonrpc": "2.0", "id": 3, "result": {}}));

    let id_cases = resps[4].as_array().expect("id cases batch array");
    assert_eq!(id_cases.len(), 3, "id_cases: {id_cases:#?}");
    assert_eq!(
        id_cases[0],
        json!({"jsonrpc": "2.0", "id": null, "result": {}})
    );
    assert_eq!(id_cases[1]["id"], Value::Null);
    assert_eq!(id_cases[1]["error"]["code"], -32600);
    assert_eq!(id_cases[2]["id"], Value::Null);
    assert_eq!(id_cases[2]["error"]["code"], -32600);

    assert_eq!(resps[5], json!({"jsonrpc": "2.0", "id": 4, "result": {}}));
}

#[test]
fn epochfs_mcp_entry_claim_register_binds_dash_leading_readset_paths() {
    let dir = TempDir::new("dash");
    let state = seed_state(&dir.0);
    let call = |id: u64, name: &str, arguments: Value| {
        json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": { "name": name, "arguments": arguments } })
            .to_string()
    };
    // Exact string extraction from `workspace_readset` -> `claim_register` (and other path tools).
    let readset_resps = run_epochfs_mcp(
        &state,
        &[
            initialize(1, "2025-11-25"),
            call(2, "workspace_readset", json!({ "session": "first" })),
        ],
    );
    let entries = readset_resps[1]["result"]["structuredContent"]["data"]
        .as_array()
        .expect("readset data array");
    let rel_paths: Vec<String> = entries
        .iter()
        .map(|e| e["rel_path"].as_str().unwrap().to_string())
        .collect();
    for expected in ["-draft.txt", "-draft,old.txt", SPACE_PATH] {
        assert!(
            rel_paths.iter().any(|p| p == expected),
            "missing {expected:?} in readset {rel_paths:?}"
        );
    }

    let resps = run_epochfs_mcp(
        &state,
        &[
            initialize(1, "2025-11-25"),
            call(
                2,
                "claim_register",
                json!({ "session": "first", "kind": "TestResult", "summary": "Read file", "paths": ["-draft.txt"] }),
            ),
            call(
                3,
                "claim_register",
                json!({ "session": "first", "kind": "Summary", "summary": "comma", "paths": ["-draft,old.txt"] }),
            ),
            call(
                4,
                "claim_register",
                json!({ "session": "first", "kind": "TestResult", "summary": "Read file", "paths": [SPACE_PATH] }),
            ),
            call(
                5,
                "workspace_diff",
                json!({ "from": "@head", "to": "@work", "path": SPACE_PATH }),
            ),
            call(6, "workspace_history", json!({ "path": SPACE_PATH })),
            call(7, "conflicts_list", json!({ "path": SPACE_PATH })),
            call(
                8,
                "claim_register",
                json!({ "session": "first", "kind": "TestResult", "summary": "empty", "paths": [""] }),
            ),
        ],
    );
    assert_eq!(resps.len(), 8, "responses: {resps:#?}");

    for (resp, expected) in [
        (&resps[1], "-draft.txt"),
        (&resps[2], "-draft,old.txt"),
        (&resps[3], SPACE_PATH),
    ] {
        assert_eq!(resp["result"]["isError"], false, "claim failed: {resp}");
        let claim = &resp["result"]["structuredContent"];
        assert_eq!(claim["status"], "Fresh", "claim: {claim}");
        let deps: Vec<&str> = claim["dependencies"]
            .as_array()
            .unwrap_or_else(|| panic!("dependencies missing: {claim}"))
            .iter()
            .map(|d| d["rel_path"].as_str().unwrap())
            .collect();
        assert_eq!(deps, vec![expected]);
    }
    for resp in &resps[4..7] {
        assert_eq!(resp["result"]["isError"], false, "path tool failed: {resp}");
    }
    assert_eq!(resps[7]["error"]["code"], -32602);
}
