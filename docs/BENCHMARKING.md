# EpochFS 性能基准与压力测试规范

在 Linux 或 WSL2 的原生 ext4 上，用同一套脚本对比不同构建。为每个构建分配独立的运行 ID，保留失败轮次及原始样本。先验证文件内容、归因和恢复语义，再比较耗时和空间。本文给出本分支的执行方法、统计口径和结果检查清单。

相关说明见[环境准备](ENVIRONMENT.md)、[课程实验复现](course-experiments.md)、[格式 v3](format-v3.md)和 [Windows 环境](WINDOWS.md)。Linux FUSE 数据只覆盖实测环境，Windows 挂载需要独立验证。

## 1. 开跑前检查

- 在仓库根目录以普通用户执行。检查 `/dev/fuse` 读写权限、`fusermount3`、Bash、Git、Python 3.10+、pytest、Rust/Cargo、C 编译器和静态链接库。先准备好离线构建夹具需要的依赖。
- 仓库、工作目录、缓存和状态目录均放在原生 ext4 上。WSL2 使用 Linux 主目录。`/mnt/c`、网络盘、tmpfs 的缓存和同步特性不同，避免混入同批样本。
- 记录 CPU、内存、内核、文件系统、磁盘空间、运行时间、构建参数、Git 提交和未提交改动。正式比较使用干净源码树，说明外部二进制对应的源码版本。`git_commit` 描述的是脚本所在的检出版本。
- 固定输入、种子、初始目录和配置。E2、E3/E4、E6 的默认种子是 `20261128`，元数据实验使用 `20261226`。比较两个构建时轮换先后顺序，分别记录每轮使用的 ID 和负载。不主动清空 Linux 页缓存。
- 排除背景编译、索引和其他压测。记录 `/proc/loadavg` 和磁盘基线，先确认本批目录下没有遗留挂载。评测程序不会自动判定机器是否空闲。

```bash
set -euo pipefail
mkdir -p "$HOME/.cache/epochfs-eval"
stat -f -c '%T %n' "$PWD" "$HOME/.cache/epochfs-eval"
git status --short
git rev-parse HEAD
cat /proc/loadavg
test -r /dev/fuse && test -w /dev/fuse
```

正式比较时可以先测 100 次 4 KiB 写入加 `fsync`，另做一次预热。下列探针使用本批工作区所在的文件系统。记录 P50、P95 和最大值。为同一台机器预先约定可接受的波动范围，波动异常时保留记录并另开一批。

```bash
python3 - <<'PY'
import os, pathlib, tempfile, time

root = pathlib.Path.home() / ".cache/epochfs-eval"
with tempfile.TemporaryFile(dir=root, buffering=0) as f:
    block = os.urandom(4096)
    times = []
    for i in range(101):
        start = time.perf_counter_ns()
        if f.write(block) != len(block):
            raise IOError("short write")
        os.fsync(f.fileno())
        if i:
            times.append((time.perf_counter_ns() - start) / 1e6)
times.sort()
print(f"write+fsync n=100 P50={times[49]:.3f} P95={times[94]:.3f} max={times[-1]:.3f} ms")
PY
```

## 2. 正确性和故障恢复

[统一回归脚本](../scripts/test_all.sh)会在仓库内构建 release 二进制。显式指定新输出目录，避免覆盖仓库中的 `eval/raw_results/regression_full/`。

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
reg=$(mktemp -d "$HOME/.cache/epochfs-eval/regression.XXXXXXXX")
bash scripts/test_all.sh --full --output-dir "$reg"
bash scripts/test_spaced_zh_path.sh
```

| 检查项 | `--quick` | `--full` | 检查依据 |
| --- | --- | --- | --- |
| Rust 与 Python 测试 | 工作区和脚本测试 | 同左 | 保存通过、失败、忽略数。Rust 仅允许脚本列出的手动测试被忽略 |
| E1 兼容性 | 6 组 | 6 组 | `compat_report.json`、`git_coexist.log`。核对 POSIX、静态程序、Shell、工具链、Git 共存和边界说明 |
| E5 并发 | 5 个场景各 1 轮 | 各 3 轮 | `concurrency_trace.json`。核对每个场景的实际返回值和最终字节 |
| E5 故障恢复 | FI-1 至 FI-5 各 1 轮 | 各 3 轮 | `fault_injection_report.json`。核对重新挂载、一致性检查和每个场景通过数 |

[随机崩溃矩阵](../scripts/crash_matrix.sh)单独运行。按工作区格式分别保留种子、失败用例和重放结果。以下例子检查进程被终止后，已完成 `fsync` 的文件仍能读出原字节，未同步的文件只出现完整旧版或新版，挂载恢复后仍可写入。

```bash
for format in 2 3; do
    bash scripts/crash_matrix.sh --mode sigkill --format "$format" --cases 100 --seed 1 \
        --bin "$PWD/target/release/epochfs" --output "$reg/crash-v$format"
done
```

`SIGKILL` 后内核仍可能保留脏页。断电模型要单独记录，脚本的 `powerloss` 模式需要有权限的隔离回环 ext4 环境。报告中区分跨进程可见性和崩溃后持久性，注明测试模型、样本数及未验证边界。

## 3. 执行基准

### 整批运行

[评测流水线](../scripts/eval_all.sh)依次执行构建、E2、E3/E4、E6、元数据缓存、影子 Git 和汇总。冒烟测试用于验证流程。正式采样另起 ID，必要时在干净检出中单独运行。

```bash
run="eval_$(date -u +%Y%m%dT%H%M%S)_$$"
bash scripts/eval_all.sh --quick --run-id "smoke_$run"
bash scripts/eval_all.sh --run-id "$run"
```

`--only` 接受逗号分隔的 `build,e2,e3,e6,metadata_cache,shadow_git,stats`，其中 `e3` 同时负责 E4。`--no-passthrough` 去掉 E3 透传对照。使用自定义 CLI 时设置 `EPOCHFS_BIN`，如 `EPOCHFS_BIN=/path/to/epochfs bash scripts/eval_all.sh --only e2,stats --run-id "$run-e2"`。自定义路径相对启动目录解析。只做统计时也可直接使用 `calc_stats.py`。

### 独立运行和二进制一致性（E11）

独立脚本优先使用 `--epochfs-bin` 或同义的 `--bin`，其次读取 `EPOCHFS_BIN`。显式指定的路径必须是可执行文件。E2、E3/E4、E6 默认使用 `target/release/epochfs`，缺失时可构建。元数据脚本要求已构建，影子 Git 未指定路径时沿用 release、debug 的查找顺序。单跑 `SQLITE-4K` 无需 EpochFS。

```bash
cargo build --release --locked -p epochfs-cli -p epochfs-mcp
export EPOCHFS_BIN="$PWD/target/release/epochfs"
run="parts_$(date -u +%Y%m%dT%H%M%S)_$$"
out="$PWD/eval/raw_results/$run"

python3 scripts/bench_attribution.py --epochfs-bin "$EPOCHFS_BIN" --run-id "$run" --runs 3 --ops 300
python3 scripts/bench_perf_storage.py --run-id "$run" --include-passthrough --runs 5
python3 scripts/bench_scaling.py --run-id "$run" --runs 3 --dimensions files views history
python3 scripts/bench_metadata_cache.py --files 2000 --runs 5 --out "$out/metadata_cache.json"
python3 scripts/bench_shadow_git_inotify.py --runs 5 --out "$out/shadow_git"
python3 scripts/calc_stats.py --input "$out" --output "eval/reports/$run"
```

- `env_manifest.json` 中的 `stage_snapshots` 记录 `e2`、`e3_e4`、`e6` 的工具路径、SHA256、Git 提交和工作区。`bench_params.json` 记录各阶段负载参数。元数据与影子 Git 在各自的 JSON 中记录二进制摘要。
- 如设置 `EPOCHFS_MCP_BIN`，使用该可执行文件。否则只查找 CLI 实际路径旁边的 `epochfs-mcp`。纯 CLI 阶段允许缺少 MCP，缺失的摘要不参与比较。记录伴随程序的摘要不代表执行过 MCP 协议测试。
- 流水线还将每个阶段的路径和摘要写入 `stage_binaries.jsonl`，并在阶段结束时检查程序是否发生变化。同一阶段再次执行取最后记录。清单内的 Git 提交或二进制不一致时，`provenance_consistent` 为 `false`。
- 汇总前交叉核对清单、流水线记录、元数据缓存和影子 Git 中已知的 `epochfs_sha256` 与 `epochfs_mcp_sha256`。同类摘要冲突时停止生成报告。旧报告可能仍留在原输出目录。排查阶段和摘要后，使用相同构建重跑出错阶段并重新汇总。改变构建、工作负载子集或运行规模时换新 ID，避免残留样本。
- 在同一 ID 下重跑 E3/E4 时，脚本先把旧的两份 CSV、保存和 SQLite 审计记录及现有环境和参数清单归档到 `previous-e3-e4-*`。本轮只汇总新样本。用原入口重跑，避免独立脚本与流水线的二进制记录不一致。
- 独立重跑影子 Git 时指定新的空输出目录。非空目录会产生 `run-*` 子目录，汇总脚本读取的仍是该 ID 下的 `shadow_git/summary.json`。
- 旧记录缺少指纹时，只能说明已有记录未发现冲突。正式报告要另行核实缺失信息。

## 4. 负载规模和对照组

下表以脚本默认参数为准。`--runs` 指正式测量轮数。E3/E4 默认 5 轮，冒烟 2 轮。MA-2 和 E4 可分别用 `--ma2-runs`、`--e4-runs` 覆盖。E6 默认每档 3 轮，冒烟每档 2 轮。

| 负载 | 正式规模 | `--quick` |
| --- | --- | --- |
| E2 隔离视图、共享边界、ReadSet 探针 | 3 轮，每轮 300、50、10 | 2 轮，每轮 30、12、10 |
| MB-1 顺序读写 | 128 MiB，每块 1 MiB | 8 MiB，每块 1 MiB |
| MB-2 小文件创建、改写 3 次、删除 | 1,000 个 4 KiB 文件 | 80 个 |
| MB-3 遍历目录、读前 512 B 并查属性 | 2,000 个 4 KiB 文件 | 150 个 |
| MA-1 Git 状态、差异、提交 | 2,000 个文件，修改 20 个 | 150 个，修改 5 个 |
| MA-2 编译和测试 | Cargo 冷构建、增量构建和 pytest | 同一夹具，减少轮数 |
| MA-3 密集编辑 | 20 个文件，300 轮，每轮 4 改 5 读 | 8 个文件，100 轮 |
| OP-1 检查点、历史、差异、恢复、分叉 | 50 个基础文件，深度 500 和 2,000 | 20 个文件，深度 50 和 150 |
| SAVE-100 | 每次 4 KiB，间隔 20 ms，合并窗口 0 和 200 ms | 同一操作序列，减少轮数 |
| E4 存储 | MA-3、MA-2、三路分叉，GC 保留 1 个事件 | 缩小目录和写入规模 |
| 元数据缓存 | 2,000 个文件，5 轮，每种常规可见性探针 200 次 | 150 个文件，2 轮，探针 10 次 |
| 影子 Git + inotify | 2,000 个文件、100 次保存、50 轮交替，流水线测 5 次 | 100 个文件、10 次保存、10 轮交替，流水线测 1 次 |
| E6 文件数 | 1,000、5,000、20,000 | 50、150 |
| E6 视图数 | 1、2、4、8，每视图 200 次操作 | 1、2、4，每视图 20 次操作 |
| E6 历史（事件数，检查点数） | (100, 10)、(1000, 50)、(10000, 200) | (20, 4)、(50, 10) |

E3 以原生 ext4 的 `Baseline-0` 为参照。`Control-Passthrough` 测透传挂载，`EpochFS-Default` 测受控挂载，`EpochFS-NoBypass` 关闭构建旁路。单跑 E3 时加 `--include-passthrough` 才启用透传对照。`--only MB-1,MA-2,SAVE-100` 等子集使用单独的运行 ID。各组计时差同时受调度、页缓存和底层存储影响，归因到某个内部机制前还需独立验证。

## 5. 指标定义与原始证据

### E2 归因与 ReadSet

用 `attribution_gt.jsonl` 和 `attribution_pred.jsonl` 对齐操作。分开列出隔离视图和共享挂载的写操作、读操作与全体结果，分别看 actor、session 和 tool。设真实操作数为 M、匹配数为 K、预测中额外的记录数为 F、身份正确的匹配数为 TP。

| 指标 | 计算 | 解释 |
| --- | --- | --- |
| 覆盖率 | K / M | 缺失的操作计入分母 |
| 严格准确率 | TP / (M + F) | 漏记、错归因和额外预测都会降低分数 |
| 条件准确率 | TP / K | 仅衡量已匹配操作的归因 |

核对 `readset_probes.jsonl` 中的初始 Fresh、实验组过期召回和对照组误报。报告实际分母，逐个排查实验组仍判 Fresh 和无关写入误报。跨进程的 A → B → A、并发读写和影子监听边界见[课程实验](course-experiments.md)。

### E3 性能与缓存

`perf_raw.csv` 按实验、负载、指标、单位和配置分组。排除预热后按 `iteration` 对齐基线。耗时比为配置均值除以基线均值，越小越好。吞吐保留率为同一比值乘 100%，越大越好。检查 `paired_n` 及各组独立样本数。MB-1 在写入和 `fsync` 后读取，页缓存未清空，读写速率的数值按 MiB/s 计算。MB-2 同看吞吐及 P50、P95。MA-2 分别列出冷构建、增量构建和测试。

`metadata_cache.json` 比较原生 ext4、透传、TTL 0、100 和 1000 ms。`git_ms` 和 `stat_ms` 分别是热缓存 Git 状态和批量属性查询耗时。`git_after_pause_ms` 测缓存过期后再次查询，`single_stat_ms` 测单次调用。`--only speed` 和 `--only visibility` 可分别测速度、跨视图可见性。后者按修改方式与探针记录首次看到旧值的次数、总样本、P50 和 P99，直接修改底层目录和恢复操作的慢探针样本数为 `max(3, samples // 20)`。分别报告属性和打开读取的结果。

### E4 存储和保存

从 `storage_metrics.csv` 逐轮计算。S 为初始受管文件逻辑字节，W 为各分支已记录写事件的写后逻辑字节和，C₀、C 为初始化后和测量结束时 CAS 对象内容字节。分母为零或缺少必要计数时不报告该比率。

| 指标 | 计算 |
| --- | --- |
| 全生命周期去重节省率 | 100 × (1 − C / (S + W))% |
| 增量去重节省率 | 100 × (1 − max(C − C₀, 0) / W)% |
| 写合并倍率 | 受管路径原始写操作数 / 已记录版本事件数 |
| 存储放大 | (CAS 字节 + WAL 和 SQLite 字节) / 当前工作树字节 |
| GC 回收率 | 100 × (回收前 CAS 字节 − 回收后 CAS 字节) / 回收前 CAS 字节 |

区分逻辑长度和按文件系统块计费的 `*_disk` 指标。另查 `save_100.jsonl` 的第 50 次检查点恢复字节和 `sqlite_4k.jsonl` 的离线 SQLite 回放。后者的 WAL 页写放大不包含检查点回写。

### E6 扩展性与异步对照

- `scaling_raw.csv` 按维度和规模分组。文件数维度看启动、检查点、分叉、Git 和峰值内存。视图维度看总吞吐、操作 P95、归因和锁等待。`lock_wait_share` 为累计锁等待时间除以墙钟时间与视图数的乘积。历史维度看最近 20 项查询、差异、恢复、全量及增量 fsck、状态目录字节数。
- `shadow_git/summary.json` 分别列出保存、后台排空和检查点耗时。异步保存总延迟包含排空时间。误判 Fresh 以交替轮次为分母，漏捕版本以真实写入版本数为分母。晚到、缺失和实际误判分开报告，同时检查调度间隔越界次数。显式使用 `--runs` 时额外预热一次。

## 6. 配对、统计与验收

[汇总脚本](../scripts/calc_stats.py)生成 `eval/reports/<run_id>/summary.json` 和 `summary.md`。只跑部分实验时允许其他输入缺失。先核对要求的每个阶段和原始文件，再引用对应指标。

**缓存轮次完整性（E12）**。原始记录保留 `iteration` 和 `round_idx`，从 1 开始。计划轮数优先取 `planned_rounds`，旧数据回退到 `runs`。排除预热后，同一个模式的重复轮次保留最后一整行作描述统计，并在 `duplicate_rounds` 列出冲突。每轮要同时有有限、非负的 `git_ms` 和 `stat_ms`。

- `completed_rounds` 是各模式完成数，`paired_rounds` 是 TTL 0 和 1000 共同完成的轮号，`paired_round_count` 是其数量。只有计划已知、各模式恰好覆盖 1 至 N、两组配对达到 N、无重复及无异常行时，才展示加速比。
- 加速比为 TTL 0 延迟除以 TTL 1000 延迟，延迟降幅为 `100 × (1 − TTL1000 / TTL0)%`。缺轮、重复、轮号错误或指标无效时标记 `INCOMPLETE`，`headline_allowed=false`。主加速比、降幅和表中比值为空。`paired_only_*` 仅用于核对已配对的子样本。
- 例如计划 5 轮，TTL 0 只完成第 1 轮 100 ms，TTL 1000 完成前两轮 50 和 350 ms。只有第 1 轮可配对。此时应报告 1/5 轮配对完成，不能用两边全部均值推断性能变化。

**描述统计与版本比较**。标明样本单位、正式轮数和预热数。报告样本中位数、均值、样本标准差以及双侧 95% Student t 置信区间。区间为均值 ± `t(0.975, n−1) × s / √n`。单个样本不估计标准差和区间。小样本尾分位数需附实际样本数。汇总脚本不执行跨版本显著性检验。需要检验时预先明确主指标、配对设计和判断标准，独立样本可用双侧 Welch t 检验，配对样本按轮次分析差值。报告效应大小、区间、检验方法和 p 值。

**交付前逐项核对**

- [ ] 保存构建、环境、输入、运行 ID、各阶段退出状态及失败原因。检查 Git 状态、二进制摘要和计划轮次。
- [ ] E1、E5 的四个产物齐全，核对每组成功数、总数、跳过项和故障模型。列出尚未验证的平台。
- [ ] 核对归因、ReadSet、恢复字节和延迟可见性，保留退化、异常样本及失败的原始证据。区分冒烟与正式运行。
- [ ] 清点本批工作区挂载和守护进程。仅清理本批拥有的资源。确认卸载成功后再回收临时目录。
