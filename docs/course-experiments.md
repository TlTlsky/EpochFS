# 课程实验复现

跨版本对照、二进制摘要检查和配对轮次要求见[性能基准与压力测试规范](BENCHMARKING.md)。

在 Linux 或 WSL2 的原生 ext4 工作区运行。使用普通用户，确保能读写 `/dev/fuse`，主目录缓存位于 ext4，已安装 Bash、Git、Python 3.10+（含 sqlite3）、Rust/Cargo、GCC 和静态链接库、`fusermount3`、`mountpoint`。SQLite 构建样本要求 Cargo 能离线构建。以下命令在仓库根目录的同一 Bash 会话执行，使用默认 Cargo 输出目录，每批换一个运行 ID。

```bash
cargo build --release --locked -p epochfs-cli -p epochfs-mcp
export EPOCHFS_BIN="$PWD/target/release/epochfs"
run="course_$(date +%Y%m%d_%H%M%S)_$$"
out="$PWD/eval/raw_results/$run"
mkdir -p "$out"
```

## 语言、统计和中文路径

```bash
mkdir -p "$HOME/.cache/epochfs-eval"
sample=$(mktemp -d "$HOME/.cache/epochfs-eval/stats.XXXXXXXX")
export XDG_STATE_HOME="$sample/xdg" EPOCHFS_RUNTIME_DIR="$sample/runtime"
mkdir "$sample/lower"
printf '100\n' > "$sample/lower/limit.conf"
"$EPOCHFS_BIN" --lang zh init --lower "$sample/lower" --state-dir "$sample/state" --name "$run"
EPOCHFS_LANG=zh "$EPOCHFS_BIN" stats --state-dir "$sample/state"
"$EPOCHFS_BIN" --lang en stats --state-dir "$sample/state"
"$EPOCHFS_BIN" --lang zh stats --state-dir "$sample/state" --json
bash scripts/test_spaced_zh_path.sh
```

`--lang` 优先于 `EPOCHFS_LANG`，默认英文，JSON 字段保持原样。设 S 为初始受管文件逻辑字节，W 为所有分支 Create、Write、Truncate、Symlink 事件写后文件大小之和，C₀、C 分别为初始化后和当前 CAS 内容字节。全生命周期节省率为 `100 × (1 − C/(S + W))%`，增量节省率为 `100 × (1 − max(C − C₀, 0)/W)%`。缺少对应基线或分母为零时显示 `N/A`，JSON 为 `null`。上述只初始化的样本尚无增量写入。

中文试装覆盖含空格的长路径、控制套接字、C/Rust 编译运行、跨视图原地写入与原子替换、卸载。每台机器分别执行。非零 TTL 依赖同一守护进程发送失效通知。并发请求互相等待时，20 毫秒后先放行普通请求，通知继续排队。直接修改底层目录会绕过通知，严格要求下保留默认 TTL 0。

## 属性缓存与双进程实验

```bash
python3 scripts/bench_metadata_cache.py --bin "$EPOCHFS_BIN" --files 2000 --runs 5 --out "$out/metadata.json"
python3 scripts/exp_pipe_twoproc.py --bin "$EPOCHFS_BIN" --all --attr-ttl-ms 1000 --out "$out/pipes"
python3 scripts/bench_shadow_git_inotify.py --runs 5 --bin "$EPOCHFS_BIN" --out "$out/shadow"
```

- `mount --attr-ttl-ms` 以毫秒设置内核属性缓存，默认 0，透传只允许 0。元数据实验比较 ext4、透传、TTL 0、100 和 1000 毫秒的热缓存 `git status` 与逐文件 `stat`，排除预热样本。
- 管道实验每步超时 10 秒。用 `--scenario table1` 替换 `--all` 可单跑先读后写及复测、先写后读、无关文档与改回原值三组。用 `--scenario table2` 单跑同时打开后甲先提交、乙先提交、甲提交后乙才打开三组，前两组分别裁决保留前版和当前版。核对 `summary.jsonl` 与各组 `trace.jsonl`。
- 影子 Git 与 EpochFS 默认各用 2,000 个文件、100 次保存、50 轮交替。`--runs 5` 另跑一轮预热后独立测五轮。加 `--quick` 缩为 100、10、10。影子监听通过硬链接分离读入口，限固定长度原地覆盖。误报有效率以全部交替轮次为分母，漏捕率以每轮两个真实写入版本为分母。分别查 `summary.json` 中的 `late_reads`、`missing_claims`、`false_fresh` 和 `gaps_outside_window`。晚到的摘要只有在实际裁决为 Fresh 时才算误判，缺失单列。调度可能使实际间隔超出 0.5–2 毫秒。

## E2 归因、连续保存与单库对照

```bash
python3 scripts/bench_attribution.py --run-id "$run" --runs 3 --ops 300
python3 scripts/bench_perf_storage.py --bin "$EPOCHFS_BIN" --run-id "$run" --runs 5 --only SAVE-100,SQLITE-4K
python3 scripts/calc_stats.py --input "$out" --output "eval/reports/$run"
```

- E2 优先使用 `--epochfs-bin` 或 `--bin`，再读 `EPOCHFS_BIN`，默认使用 release 构建。隔离视图共 900 次操作，共享挂载边界与 ReadSet 探针单列。按全部操作计算覆盖率 `Matched/M`，准确率为 `TP/(M + FP_spurious)`，另列已匹配样本的条件准确率 `TP/Matched`。
- SAVE-100 对比 0 和 200 毫秒写合并。每轮覆盖同一文件 100 次，每次 4 KiB，间隔 20 毫秒，仅末次显式 fsync。计时包含间隔，排除预热。独立工作区在第 50 次创建检查点，完成第 100 次后恢复并逐字节核验，详见 `save_100.jsonl`。
- SQLITE-4K 在 SQLite WAL 模式下离线回放构建产物和同批保存数据，按文件提交，分别测 `synchronous=OFF/FULL`。WAL 页写放大为帧数乘 4096 再除以输入字节，不含检查点回写。详见 `sqlite_4k.jsonl`。仅反映单库回放开销，不能代表实际 AgentFS 挂载性能。
