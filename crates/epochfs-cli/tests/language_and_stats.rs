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
        &["mount", "--workspace", "demo", "--mountpoint", "non_empty_mnt"],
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
    assert!(zh_inc.contains("增量巡检：已请求=true 实际启用=true"), "{zh_inc}");

    // 3. Offline `stats` exposes null/0 lock metrics in JSON and localized status in En/Zh.
    let stats = ws.stats();
    assert_eq!(stats["daemon_online"], false);
    assert_eq!(stats["lock_metrics"], Value::Null);
    assert_eq!(stats["lock_acquire_count"], 0);
    assert_eq!(stats["lock_contended_count"], 0);
    assert_eq!(stats["lock_wait_avg_us"], Value::Null);
    assert_eq!(stats["lock_wait_max_us"], Value::Null);

    let stats_zh = ws.run(&["--lang", "zh", "stats", "--workspace", "demo"], "en", 0);
    assert!(stats_zh.contains("日志锁等待：状态=离线未挂载"), "{stats_zh}");
    let stats_en = ws.run(&["--lang", "en", "stats", "--workspace", "demo"], "zh", 0);
    assert!(stats_en.contains("journal_lock: status=offline"), "{stats_en}");
}
