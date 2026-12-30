//! Exercise the actual CLI without requiring a FUSE device.
#![cfg(target_os = "linux")]

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "epochfs 课设 {} {}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        fs::create_dir(path.join("lower")).unwrap();
        for name in ["a", "文件 b"] {
            fs::write(path.join("lower").join(name), b"same").unwrap();
        }
        let ws = Self(path);
        assert!(ws.init().contains("已初始化工作区"));
        ws
    }

    fn run(&self, args: &[&str], lang: &str, expected: i32) -> String {
        let out = Command::new(env!("CARGO_BIN_EXE_epochfs"))
            .current_dir(&self.0)
            .args(args)
            .env("XDG_STATE_HOME", self.0.join("home"))
            .env("EPOCHFS_RUNTIME_DIR", self.0.join("run"))
            .env("EPOCHFS_LANG", lang)
            .env_remove("EPOCHFS_FAILPOINT")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(expected), "{args:?}: {out:?}");
        String::from_utf8(if expected == 0 {
            out.stdout
        } else {
            out.stderr
        })
        .unwrap()
    }

    fn init(&self) -> String {
        self.run(
            &[
                "init",
                "--lower",
                "lower",
                "--state-dir",
                "state",
                "--name",
                "demo",
            ],
            "zh",
            0,
        )
    }

    fn stats(&self) -> Value {
        serde_json::from_str(&self.run(&["stats", "--workspace", "demo", "--json"], "zh", 0))
            .unwrap()
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn language_precedence_json_and_human_output() {
    let ws = Workspace::new();
    let status = ["status", "--workspace", "demo"];
    for lang in ["zh", "zh_CN", "zh-CN", "zh_CN.UTF-8"] {
        assert!(ws.run(&status, lang, 0).contains("工作区：demo"));
    }
    let english = ws.run(&status, "", 0);
    assert!(english.contains("ws_id: demo"));
    assert_eq!(
        ws.run(&["--lang", "en", "status", "--workspace", "demo"], "zh", 0),
        english
    );
    let json = ["status", "--workspace", "demo", "--json"];
    let zh = ws.run(&json, "zh", 0);
    assert_eq!(zh, ws.run(&json, "en", 0));
    assert_eq!(serde_json::from_str::<Value>(&zh).unwrap()["ws_id"], "demo");
    for (mut args, expected) in [
        (vec!["history"], "暂无历史事件"),
        (vec!["conflicts", "list"], "暂无写入冲突"),
        (vec!["checkpoint", "list"], "暂无检查点"),
        (vec!["checkpoint", "create", "first"], "检查点编号"),
        (vec!["checkpoint", "inspect", "first"], "检查点编号"),
        (vec!["restore", "first"], "恢复目标"),
        (vec!["history"], "操作者"),
        (vec!["fsck", "--check-only"], "一致性检查：通过"),
        (vec!["stats"], "全生命周期"),
        (vec!["gc", "--dry-run"], "垃圾回收：试运行="),
    ] {
        args.extend(["--workspace", "demo", "--lang", "zh"]);
        let text = ws.run(&args, "en", 0);
        assert!(text.contains(expected), "{args:?}: {text}");
    }
}

#[test]
fn mount_errors_keep_errno_and_exit_status() {
    let ws = Workspace::new();
    let mut args = vec!["mount", "--workspace", "demo", "--mountpoint", "missing"];
    let error = ws.run(&args, "zh", 1);
    assert!(
        error.contains("指定的挂载目录不存在（系统错误码: ENOENT, errno=2）"),
        "{error}"
    );
    assert!(ws.run(&args, "en", 1).starts_with("error: "));
    args.extend(["--passthrough", "--attr-ttl-ms", "100"]);
    assert!(ws.run(&args, "zh", 1).contains("EINVAL, errno=22"));

    fs::write(ws.0.join("plain_file"), b"x").unwrap();
    let not_dir = ws.run(
        &["mount", "--workspace", "demo", "--mountpoint", "plain_file"],
        "zh",
        1,
    );
    assert!(not_dir.contains("ENOTDIR, errno=20"), "{not_dir}");

    fs::create_dir(ws.0.join("non_empty_mnt")).unwrap();
    fs::write(ws.0.join("non_empty_mnt/item"), b"x").unwrap();
    let non_empty = ws.run(
        &[
            "mount",
            "--workspace",
            "demo",
            "--mountpoint",
            "non_empty_mnt",
        ],
        "zh",
        1,
    );
    assert!(non_empty.contains("ENOTEMPTY, errno=39"), "{non_empty}");

    let no_cp = ws.run(
        &["checkpoint", "inspect", "--workspace", "demo", "no-such-cp"],
        "zh",
        1,
    );
    assert!(no_cp.contains("ENOENT, errno=2"), "{no_cp}");

    ws.run(&["--lang", "fr", "status"], "", 2);
}

#[test]
fn dedup_baseline_tracks_duplicate_content_and_preserves_unknowns() {
    let ws = Workspace::new();
    let stats = ws.stats();
    assert_eq!(stats["seed_logical_bytes"], 8);
    assert_eq!(stats["cas_after_init_bytes"], 4);
    assert_eq!(stats["write_naive_bytes"], 0);
    assert_eq!(stats["dedup_saving_total_pct"], 50.0);
    assert_eq!(stats["dedup_saving_delta_pct"], Value::Null);
    fs::remove_file(ws.0.join("state/stats-baseline.json")).unwrap();
    ws.init();
    let legacy = ws.stats();
    for key in [
        "seed_logical_bytes",
        "cas_after_init_bytes",
        "dedup_saving_total_pct",
        "dedup_saving_delta_pct",
    ] {
        assert_eq!(legacy.get(key), Some(&Value::Null));
    }
}

#[test]
fn incremental_fsck_and_offline_lock_stats_cli_contract() {
    let ws = Workspace::new();
    let wm_file = ws.0.join("state/fsck_watermark.json");
    assert!(!wm_file.exists());

    // 1. `--check-only --incremental` falls back cleanly and does not create `fsck_watermark.json`.
    let check_json: Value = serde_json::from_str(&ws.run(
        &[
            "fsck",
            "--workspace",
            "demo",
            "--check-only",
            "--incremental",
            "--json",
        ],
        "en",
        0,
    ))
    .unwrap();
    assert_eq!(check_json["ok"], true);
    assert_eq!(check_json["incremental_requested"], true);
    assert_eq!(check_json["incremental_used"], false);
    assert_eq!(check_json["watermark_seq"], Value::Null);
    assert!(!wm_file.exists());

    // 2. Offline full `fsck` writes `fsck_watermark.json`, then `--incremental` uses watermark.
    let full_json: Value =
        serde_json::from_str(&ws.run(&["fsck", "--workspace", "demo", "--json"], "en", 0)).unwrap();
    assert_eq!(full_json["ok"], true);
    assert!(wm_file.is_file());

    let zh_inc = ws.run(
        &[
            "--lang",
            "zh",
            "fsck",
            "--workspace",
            "demo",
            "--check-only",
            "--incremental",
        ],
        "en",
        0,
    );
    assert!(
        zh_inc.contains("增量巡检：已请求=true 实际启用=true"),
        "{zh_inc}"
    );

    // 3. Offline `stats` exposes null/0 lock metrics in JSON and localized status in En/Zh.
    let stats = ws.stats();
    assert_eq!(stats["daemon_online"], false);
    assert_eq!(stats["lock_metrics"], Value::Null);
    assert_eq!(stats["lock_acquire_count"], 0);
    assert_eq!(stats["lock_contended_count"], 0);
    assert_eq!(stats["lock_wait_avg_us"], Value::Null);
    assert_eq!(stats["lock_wait_max_us"], Value::Null);

    let stats_zh = ws.run(&["--lang", "zh", "stats", "--workspace", "demo"], "en", 0);
    assert!(
        stats_zh.contains("日志锁等待：状态=离线未挂载"),
        "{stats_zh}"
    );
    let stats_en = ws.run(&["--lang", "en", "stats", "--workspace", "demo"], "zh", 0);
    assert!(
        stats_en.contains("journal_lock: status=offline"),
        "{stats_en}"
    );
}

#[test]
fn fusermount_errno_mapping_agent_list_zh_and_localized_enum_labels() {
    use std::fs::OpenOptions;
    use std::process::Stdio;
    use std::thread;
    use std::time::{Duration, Instant};

    use epochfs_core::cas::{CasConfig, CasStore};
    use epochfs_core::model::{
        ActorId, BranchId, ConflictEventMeta, ConflictMode, ConflictStatus, EventMeta,
        EvidenceSource, FileKind, FileState, InodeId, OpKind, ReadSetEntry, RelPath, SessionId,
        ToolContext, TrustLevel, WorkspaceEvent,
    };
    use epochfs_core::wal_meta::Journal;

    let ws = Workspace::new();

    // 1. `epochfs --lang zh unmount` on non-existent directories maps fusermount3 errors to ENOENT (errno=2).
    let unmnt_missing_leaf = ws.run(
        &["--lang", "zh", "unmount", "--mountpoint", "no_such_mnt_dir"],
        "en",
        1,
    );
    assert!(
        unmnt_missing_leaf.contains("指定的挂载目录不存在（系统错误码: ENOENT, errno=2）"),
        "{unmnt_missing_leaf}"
    );
    let unmnt_missing_parent = ws.run(
        &[
            "--lang",
            "zh",
            "unmount",
            "--mountpoint",
            "no_such_parent/leaf",
        ],
        "en",
        1,
    );
    assert!(
        unmnt_missing_parent.contains("指定的挂载目录不存在（系统错误码: ENOENT, errno=2）"),
        "{unmnt_missing_parent}"
    );

    // 2. `epochfs --lang zh agent list` prints Chinese table headers & descriptions without altering En or `--json`.
    let agent_zh = ws.run(&["--lang", "zh", "agent", "list"], "en", 0);
    assert!(
        agent_zh.contains("目标标识")
            && agent_zh.contains("默认配置路径")
            && agent_zh.contains("Anthropic Claude Code 项目级 MCP 配置")
            && agent_zh.contains("通用 AGENTS.md 智能体工作流指南"),
        "{agent_zh}"
    );
    let agent_en = ws.run(&["--lang", "en", "agent", "list"], "zh", 0);
    assert!(
        agent_en.contains("Anthropic Claude Code project MCP config")
            && !agent_en.contains("目标标识"),
        "{agent_en}"
    );
    let agent_json_zh = ws.run(&["--lang", "zh", "agent", "list", "--json"], "en", 0);
    let agent_json_en = ws.run(&["--lang", "en", "agent", "list", "--json"], "zh", 0);
    assert_eq!(agent_json_zh, agent_json_en);

    // 3. Seed events, claims, conflicts, and checkpoints to verify Chinese enum labels in `output.rs` & `cmd_workspace.rs`.
    let status_zh = ws.run(&["--lang", "zh", "status", "--workspace", "demo"], "en", 0);
    assert!(status_zh.contains("挂载点：无"), "{status_zh}");
    assert!(status_zh.contains("视图：无"), "{status_zh}");
    assert!(!status_zh.contains("(none)"), "{status_zh}");

    ws.run(
        &[
            "--lang",
            "zh",
            "checkpoint",
            "create",
            "--workspace",
            "demo",
            "cp0",
        ],
        "en",
        0,
    );
    let cp_zh = ws.run(
        &[
            "--lang",
            "zh",
            "checkpoint",
            "inspect",
            "--workspace",
            "demo",
            "cp0",
        ],
        "en",
        0,
    );
    assert!(cp_zh.contains("备注：无"), "{cp_zh}");
    assert!(!cp_zh.contains("(none)"), "{cp_zh}");
    let cp_en = ws.run(
        &[
            "--lang",
            "en",
            "checkpoint",
            "inspect",
            "--workspace",
            "demo",
            "cp0",
        ],
        "zh",
        0,
    );
    assert!(cp_en.contains("note: (none)"), "{cp_en}");

    let state_dir = ws.0.join("state");
    {
        let (journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let h_v1 = cas.put_bytes(b"same").unwrap().hash;
        journal
            .db()
            .batch_upsert_readset_entries(&[ReadSetEntry {
                session_id: SessionId::new("s-zh-1"),
                branch_id: BranchId::new("main"),
                rel_path: RelPath::new("a").unwrap(),
                content_hash: h_v1,
                first_seq: 0,
                last_read_ns: 1_700_000_000_000_000_100,
                actor_id: ActorId::new("agent:antigravity"),
                last_tool_name: "pytest".to_string(),
                trust_level: TrustLevel::L3,
                sources: epochfs_core::model::ReadSources::UNKNOWN,
                first_read_ns: 0,
            }])
            .unwrap();
    }

    ws.run(
        &[
            "claim",
            "add",
            "--workspace",
            "demo",
            "--session",
            "s-zh-1",
            "--kind",
            "TestResult",
            "--summary",
            "ok",
            "--paths",
            "a",
        ],
        "en",
        0,
    );

    {
        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
        let h_v1 = cas.put_bytes(b"same").unwrap().hash;
        let h_v2 = cas.put_bytes(b"updated").unwrap().hash;
        fs::write(ws.0.join("lower/a"), b"updated").unwrap();
        journal
            .commit(vec![WorkspaceEvent {
                seq: 0,
                tx_id: 0,
                timestamp_ns: 1_700_000_000_000_000_200,
                actor_id: ActorId::new("agent:antigravity"),
                session_id: SessionId::new("s-zh-2"),
                tool: ToolContext {
                    tool_name: "editor".into(),
                    pid: 888,
                    ppid: 1,
                    exe_basename: "editor".into(),
                },
                trust_level: TrustLevel::L3,
                evidence: EvidenceSource::MountView,
                op: OpKind::Write,
                branch_id: BranchId::new("main"),
                rel_path: RelPath::new("a").unwrap(),
                dst_path: None,
                inode_id: InodeId(10),
                before_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 4,
                    mode: 0o644,
                    content_hash: Some(h_v1),
                },
                after_state: FileState {
                    exists: true,
                    kind: Some(FileKind::File),
                    size: 7,
                    mode: 0o644,
                    content_hash: Some(h_v2),
                },
                meta: EventMeta {
                    coalesced_count: 1,
                    conflict_status: ConflictStatus::WriteWriteConflict {
                        base: None,
                        prev: Some(h_v1),
                        curr: Some(h_v2),
                    },
                    conflict: Some(ConflictEventMeta {
                        conflict_id: Some("cfl-zh-1".into()),
                        mode: ConflictMode::Sidecar,
                        base_hash: None,
                        prev_hash: Some(h_v1),
                        curr_hash: Some(h_v2),
                        base_mode: None,
                        base_size: None,
                        prev_mode: Some(0o644),
                        prev_size: Some(4),
                        curr_mode: Some(0o644),
                        curr_size: Some(7),
                        prev_actor: Some(ActorId::new("agent:antigravity")),
                        prev_session: Some(SessionId::new("s-zh-1")),
                        sidecar_path: None,
                    }),
                    ..EventMeta::default()
                },
            }])
            .unwrap();
    }

    let hist_zh = ws.run(&["--lang", "zh", "history", "--workspace", "demo"], "en", 0);
    assert!(
        hist_zh.contains("修改写入") && hist_zh.contains("L3(独立挂载视图)"),
        "{hist_zh}"
    );
    assert!(
        !hist_zh.contains(" Write ") && !hist_zh.contains("MountView"),
        "{hist_zh}"
    );
    let hist_en = ws.run(&["--lang", "en", "history", "--workspace", "demo"], "zh", 0);
    assert!(
        hist_en.contains(" Write ") && hist_en.contains("L3(MountView)"),
        "{hist_en}"
    );

    let claims_zh = ws.run(
        &["--lang", "zh", "claim", "list", "--workspace", "demo"],
        "en",
        0,
    );
    assert!(
        claims_zh.contains("[已过期]") && claims_zh.contains("类别=测试结果"),
        "{claims_zh}"
    );
    assert!(!claims_zh.contains("TestResult"), "{claims_zh}");

    let verify_out = Command::new(env!("CARGO_BIN_EXE_epochfs"))
        .current_dir(&ws.0)
        .args(["--lang", "zh", "claim", "verify", "--workspace", "demo"])
        .env("XDG_STATE_HOME", ws.0.join("home"))
        .env("EPOCHFS_RUNTIME_DIR", ws.0.join("run"))
        .output()
        .unwrap();
    assert_eq!(verify_out.status.code(), Some(3));
    let verify_zh = String::from_utf8(verify_out.stdout).unwrap();
    assert!(
        verify_zh.contains("类别=测试结果")
            && verify_zh.contains("已修改：")
            && verify_zh.contains("操作=修改写入"),
        "{verify_zh}"
    );
    assert!(
        !verify_zh.contains("TestResult")
            && !verify_zh.contains("Modified")
            && !verify_zh.contains("op=Write"),
        "{verify_zh}"
    );

    let cfl_list_zh = ws.run(
        &["--lang", "zh", "conflicts", "list", "--workspace", "demo"],
        "en",
        0,
    );
    assert!(cfl_list_zh.contains("[待裁决]"), "{cfl_list_zh}");
    assert!(!cfl_list_zh.contains("[Open]"), "{cfl_list_zh}");

    let cfl_insp_zh = ws.run(
        &[
            "--lang",
            "zh",
            "conflicts",
            "inspect",
            "--workspace",
            "demo",
            "cfl-zh-1",
        ],
        "en",
        0,
    );
    assert!(
        cfl_insp_zh.contains("状态：待裁决") && cfl_insp_zh.contains("基线：无"),
        "{cfl_insp_zh}"
    );
    assert!(
        !cfl_insp_zh.contains("Open") && !cfl_insp_zh.contains("(none)"),
        "{cfl_insp_zh}"
    );

    let fsck_zh = ws.run(
        &[
            "--lang",
            "zh",
            "fsck",
            "--workspace",
            "demo",
            "--check-only",
        ],
        "en",
        0,
    );
    assert!(fsck_zh.contains("模式=离线只读检查"), "{fsck_zh}");
    assert!(!fsck_zh.contains("offline_check"), "{fsck_zh}");
    let fsck_en = ws.run(
        &[
            "--lang",
            "en",
            "fsck",
            "--workspace",
            "demo",
            "--check-only",
        ],
        "zh",
        0,
    );
    assert!(fsck_en.contains("mode=offline_check"), "{fsck_en}");

    // 4. Live FUSE check for localized view modes ("共享"/"隔离") and busy unmount/view-remove EBUSY (errno=16).
    let fuse_ok = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
        .is_ok()
        && Command::new("fusermount3")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
    if fuse_ok {
        let mnt = ws.0.join("mnt_live");
        let view_dir = ws.0.join("view_live");
        let ready = ws.0.join("mnt.ready");
        fs::create_dir_all(&mnt).unwrap();

        let mut daemon = Command::new(env!("CARGO_BIN_EXE_epochfs"))
            .current_dir(&ws.0)
            .args([
                "mount",
                "--workspace",
                "demo",
                "--mountpoint",
                mnt.to_str().unwrap(),
                "--ready-file",
                ready.to_str().unwrap(),
            ])
            .env("XDG_STATE_HOME", ws.0.join("home"))
            .env("EPOCHFS_RUNTIME_DIR", ws.0.join("run"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if ready.is_file() && fs::metadata(&ready).unwrap().len() > 0 {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        assert!(ready.is_file());

        let create_zh = ws.run(
            &[
                "--lang",
                "zh",
                "view",
                "create",
                "--workspace",
                "demo",
                "--actor",
                "agent:antigravity",
                "--session",
                "s-view-1",
                "--view-id",
                "v-zh-1",
                "--dir",
                view_dir.to_str().unwrap(),
            ],
            "en",
            0,
        );
        assert!(create_zh.contains("模式：隔离"), "{create_zh}");

        let list_zh = ws.run(
            &["--lang", "zh", "view", "list", "--workspace", "demo"],
            "en",
            0,
        );
        assert!(
            list_zh.contains("模式=共享") && list_zh.contains("模式=隔离"),
            "{list_zh}"
        );
        let list_en = ws.run(
            &["--lang", "en", "view", "list", "--workspace", "demo"],
            "zh",
            0,
        );
        assert!(
            list_en.contains("mode=shared") && list_en.contains("mode=isolated"),
            "{list_en}"
        );
        let list_json_zh = ws.run(
            &[
                "--lang",
                "zh",
                "view",
                "list",
                "--workspace",
                "demo",
                "--json",
            ],
            "en",
            0,
        );
        let list_json_en = ws.run(
            &[
                "--lang",
                "en",
                "view",
                "list",
                "--workspace",
                "demo",
                "--json",
            ],
            "zh",
            0,
        );
        assert_eq!(list_json_zh, list_json_en);

        // Hold open file in `view_dir` -> both `view remove` and `unmount` fail with EBUSY (errno=16)!
        let busy_fh = OpenOptions::new()
            .read(true)
            .open(view_dir.join("a"))
            .unwrap();
        let busy_rm = ws.run(
            &[
                "--lang",
                "zh",
                "view",
                "remove",
                "--workspace",
                "demo",
                "--view-id",
                "v-zh-1",
            ],
            "en",
            1,
        );
        assert!(
            busy_rm.contains("（系统错误码: EBUSY, errno=16）"),
            "{busy_rm}"
        );
        let busy_unmnt = ws.run(
            &[
                "--lang",
                "zh",
                "unmount",
                "--mountpoint",
                view_dir.to_str().unwrap(),
            ],
            "en",
            1,
        );
        assert!(
            busy_unmnt.contains("（系统错误码: EBUSY, errno=16）"),
            "{busy_unmnt}"
        );
        drop(busy_fh);

        let _ = ws.run(
            &[
                "view",
                "remove",
                "--workspace",
                "demo",
                "--view-id",
                "v-zh-1",
            ],
            "en",
            0,
        );
        let _ = ws.run(&["unmount", "--mountpoint", mnt.to_str().unwrap()], "en", 0);
        let _ = daemon.wait();
    }
}
