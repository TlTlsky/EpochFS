# EpochFS 性能与压力测试统一标准及指标解读规范

> **适用范围**：EpochFS 全生命周期迭代版本（跨分支、跨版本回归与竞品横向评测通用）  
> **配套脚本**：[scripts/eval_all.sh](../scripts/eval_all.sh)、[scripts/test_all.sh](../scripts/test_all.sh)、[scripts/bench_attribution.py](../scripts/bench_attribution.py)、[scripts/bench_perf_storage.py](../scripts/bench_perf_storage.py)、[scripts/bench_scaling.py](../scripts/bench_scaling.py)、[scripts/bench_metadata_cache.py](../scripts/bench_metadata_cache.py)、[scripts/bench_shadow_git_inotify.py](../scripts/bench_shadow_git_inotify.py)、[scripts/exp_pipe_twoproc.py](../scripts/exp_pipe_twoproc.py)、[scripts/calc_stats.py](../scripts/calc_stats.py)  
> **关联文档**：[docs/ENVIRONMENT.md](ENVIRONMENT.md)、[docs/WINDOWS.md](WINDOWS.md)、[docs/方案规划书.md](方案规划书.md)

本文档定义 EpochFS 统一的性能与压力测试工程标准、实验公平性契约、全量负载参数矩阵、核心指标数学定义与物理瓶颈解读方法，以及统计显著性判定与版本准入红线，作为后续所有版本性能优化与回归验收的唯一基准规范。

---

## 1. 测试设计总则与公平性契约

### 1.1 六维评测体系总览

EpochFS 的质量与性能验证覆盖 **正确性门禁（E1 / E2 / E5）** 与 **性能、存储与扩展性压测（E3 / E4 / E6 + 专项消融）** 六大维度。**任何性能优化版本必须先 100% 通过正确性与持久性门禁，其性能数据方具工程有效性。**

| 维度 | 评测主题 | 对应脚本 | 核心回答的工程问题 |
| :---: | :--- | :--- | :--- |
| **E1** | POSIX / 工具链与 Git 共存兼容性 | `scripts/e1_e5_runner.py` | 静态二进制、Shell 管道、`cargo`/`pytest`、Git 分支切换/变基、`mmap` 在受控挂载下是否零语义偏差？ |
| **E2** | 多主体归因精度与 ReadSet 探针 | `scripts/bench_attribution.py`<br>`scripts/bench_shadow_git_inotify.py`<br>`scripts/exp_pipe_twoproc.py` | 多智能体并发读写与 `A → B → A` 改回原值场景下，`Actor / Session / Tool` 归因与过期检测是否零漏检、零误报？相对异步 `inotify` 方案消除了多少竞态盲区？ |
| **E3** | 微观/宏观 I/O 与版本原语性能 | `scripts/bench_perf_storage.py` | 相比原生 `ext4` 与纯 FUSE `Passthrough`，受控拦截在大文件流、高频小文件、目录遍历、Git/编译工作流及 `checkpoint/diff/restore/fork` 上的真实开销是多少？ |
| **E4** | 存储去重、写合并倍率与 GC 回收 | `scripts/bench_perf_storage.py` | BLAKE3 内容寻址去重、200 ms 写合并窗口与延迟 CAS 固化节省了多少磁盘字节、系统调用与物理写放大？GC 能否精确安全回收历史对象？ |
| **E5** | 并发冲突矩阵与崩溃恢复持久性 | `scripts/e1_e5_runner.py`<br>`scripts/fault_injection.sh` | 多视图并发冲突裁决是否满足线性化契约？遭遇关键路径故障注入（`FI-1..5`）与 `SIGKILL` 强杀后，已 `fsync` 数据是否满足 `RPO = 0`？ |
| **E6** | 文件数 / 视图数 / 历史深度扩展性 | `scripts/bench_scaling.py` | 当工作区扩至 `20,000` 文件、`8` 个并发视图、`10,000` 条历史事件与 `200` 个检查点时，挂载启动、吞吐、锁等待占比、内存峰值与增量 `fsck` 如何扩展？ |

---

### 1.2 标准对照基线定义

为准确剥离**底层磁盘上限**、**Linux FUSE 内核-用户态协议开销**与**EpochFS 版本化引擎开销**，评测采用分层对照组设计：

| 配置标识 (`config`) | 挂载形态与关键参数 | 基准角色与物理解读 |
| :--- | :--- | :--- |
| **`Baseline-0`** | 直接在底层原生 `ext4` 目录执行负载（不经过 FUSE） | **物理硬件与内核 VFS 理论上限**。用于计算 FUSE 文件系统的绝对相对开销比。 |
| **`Control-Passthrough`** | `epochfs mount --passthrough`（零 WAL / CAS / SQLite / 归因状态） | **纯 FUSE 协议栈上限**。`Control-Passthrough` 与 `Baseline-0` 的差距为 Linux FUSE 传输固有成本；`EpochFS` 与 `Control-Passthrough` 的差距才是版本化与归因引擎的真实净开销。 |
| **`EpochFS-Default`** | 受控挂载默认参数（`--coalesce-ms 200`，启用 `.epochfsignore` 构建旁路） | **标准受控基线**。衡量默认合并窗口与构建旁路下的端到端表现。 |
| **`EpochFS-NoBypass`** | `epochfs mount --no-bypass`（关闭 `.epochfsignore` 构建/缓存旁路规则） | **旁路机制消融组**。在 `MA-2`（编译测试）与 `E4` 中量化构建产物旁路带来的吞吐提升与存储减负。 |
| **TTL 策略消融组** | ① `TTL0`：`--attr-ttl-ms 0 --ttl-policy fixed`<br>② `TTL1000`：`--attr-ttl-ms 1000 --ttl-policy fixed`<br>③ `Adaptive`：`--ttl-policy adaptive` | **元数据缓存策略消融组**。`TTL0` 检验纯用户态引擎极限；`TTL1000` 检验固定缓存+跨视图主动失效收益；`Adaptive`（生产推荐）检验路径分级缓存（易变锁 `0 ms` / 常规 `1 s` / 稳定对象与旁路 `3 s`）与争用退避的综合平衡。 |
| **分发线程消融组（可选）** | 环境变量 `EPOCHFS_FUSE_WORKERS=1`（默认） vs `4` / `8` | **单视图 `/dev/fuse` 请求并发分发消融组**。评估单线程内联 `session.run()` 与有界多线程工作池在顺序冷读 vs 混合并发下的权衡。 |

> **跨版本 / 外部系统横向对比规范**：当进行迭代版本对比（如 `Pre` 优化前基线 vs `Opt` 优化后版本）或与第三方智能体文件系统对比时，**所有被测配置必须在同一机器、同一连续静机时间窗内，按轮次循环移位（Rotated Round-Robin）交错执行**，并共享完全相同的随机种子与字节级一致的初始种子目录。

---

### 1.3 科学公平性与可复现性契约

1. **原生 `ext4` 存储边界**：代码仓、状态目录与临时评测工作区（默认 `$HOME/.cache/epochfs-eval/<run_id>`）必须位于 Linux 原生 `ext4` 分区。严禁在 WSL2 `/mnt/<drive>`（`9p`/`drvfs`）或内存文件系统 `tmpfs` 上运行性能基准（`scripts/eval_lib.py` 在启动时通过 `stat -f` 强制校验文件系统类型）。
2. **全确定性负载生成**：所有脚本固定伪随机数种子（工作负载默认 `--seed 20261128`，连续保存与元数据种子仓库默认 `20261226`）及固定 Git 提交时间戳，确保不同版本面对的目录结构、文件内容与操作序列逐字节一致。
3. **非特权页缓存对称处理**：评测全程以普通非 `root` 用户运行，不调用 `drop_caches`（如实披露于 `env_manifest.json`）。每个数据点采用独立的挂载实例与独立子目录，并通过**预热轮剔除**与**跨配置轮转交错**消除冷热缓存不对称偏差。
4. **二进制单源强一致（`E11` 规范）**：多阶段流水线通过 `--bin <path>` 或 `EPOCHFS_BIN` 统一解析被测二进制，并在 `env_manifest.json` 的 `stage_snapshots` 中分阶段记录实际二进制绝对路径、SHA256 摘要、`git_commit` 与 `git_dirty` 状态；若跨阶段检测到二进制漂移，`provenance_consistent` 置为 `false` 并判定该轮评测无效。

---

### 1.4 开跑前静机与磁盘 I/O 稳定性门禁

正式采集性能数据前，宿主环境必须同时满足以下 4 项准入条件：

1. **零残留状态**：系统中无任何残留的 `epochfs` / 第三方 FUSE 挂载点（检查 `/proc/mounts`），无残留挂载守护进程或后台压测子进程。
2. **代码树洁净**：除当前输出目录 `eval/raw_results/<run_id>/` 外，Git 跟踪树无未提交的源码改动（`git_dirty == false`），确保测试结果可精确追溯至唯一 Git 提交。
3. **CPU 静机阈值**：开跑前系统 1 分钟平均负载 `loadavg_1m < 0.80`（推荐 `< 0.50`），无后台编译、索引或容器任务争抢 CPU。
4. **底层磁盘 `fsync` 延迟健康探针**（尤其针对 WSL2 虚拟磁盘 `ext4.vhdx` 或云盘环境）：
   - 在 `$HOME/.cache/epochfs-eval` 执行 100 次单文件 `4 KiB write + fsync` 基准探测（剔除首次预热）；
   - **正常快盘准入线**：`p50 < 2.0 ms` 且 `p95 < 3.5 ms`；
   - 若测得 `p50 >= 3.5 ms` 或轮次间基线耗时突增 `> 2×`，说明宿主机存在后台磁盘抖动，**必须立即中止压测**，待宿主机 I/O 恢复后再重新完整采集，严禁将快盘轮与慢盘轮混拼进同一组统计样本。

---

## 2. 标准负载规模参数总表（正式规模 Full vs 冒烟 `--quick`）

所有评测脚本均支持默认**正式规模（Full，用于出正式报告与版本验收）**与 **`--quick`（用于 CI / 开发期数分钟内全链路冒烟验证）**两种档位：

| 实验 / 负载 | 关键规模参数 | 正式规模（Full 默认值） | 快速冒烟（`--quick`） |
| :--- | :--- | :--- | :--- |
| **`E2` 多主体归因** | 重复轮数 × 每轮三视图并发操作数 | `3 轮 × 300 ops = 900` 隔离操作 | `2 轮 × 30 ops = 60` 隔离操作 |
| **`E2` 边界与探针** | 共享挂载点操作数 / ReadSet 探针数 | `3 × 50 = 150` 共享 / `3 × 10 = 30` 探针 | `2 × 10 = 20` 共享 / `2 × 4 = 8` 探针 |
| **`MB-1` 顺序大文件** | 单文件总大小 / 单次读写块大小 / 轮次 | `128 MiB` / `1 MiB` 块 / 预热 `1` + 正式 `5` 轮 | `8 MiB` / `1 MiB` 块 / 预热 `1` + `2` 轮 |
| **`MB-2` 批量小文件** | 文件数 × 文件大小 × (创建+3改+删) | `1,000` 文件 × `4 KiB` × `5 ops` = `5,000 ops/轮`（`N=5`） | `80` 文件 × `4 KiB` × `5 ops`（`N=2`） |
| **`MB-3` 目录树扫描** | 10 子目录总文件数 / 单文件大小 / 读取前缀 | `2,000` 文件 / `4 KiB` / 读前 `512 B` + `stat`（`N=5`） | `150` 文件 / `4 KiB` / `512 B`（`N=2`） |
| **`MA-1` Git 工作流** | 种子仓库文件数 / 每轮修改提交文件数 | `2,000` 文件 / 修改 `20` 文件并 `status+diff+commit`（`N=5`） | `150` 文件 / 修改 `5` 文件（`N=2`） |
| **`MA-2` 编译与测试** | Rust + Python 混合夹具构建与单测 | `cargo test` 冷构建 + 增量构建 + `pytest`（`N=5`） | 同夹具（`N=2`） |
| **`MA-3` 高频智能体编辑** | 文件数（`16 KiB`）× 轮数 × (每轮改/读数) | `20` 文件 × `300` 轮 × (`4` 改 + `5` 读)（`N=5`） | `8` 文件 × `100` 轮 × (`4` 改 + `5` 读)（`N=2`） |
| **`OP-1` 版本控制原语** | 种子文件数 / 测试历史深度档位 `[d1, d2]` | `50` 文件 / 历史深度 **`500`、`2,000`**（`N=5`） | `20` 文件 / 历史深度 **`50`、`150`**（`N=2`） |
| **`SAVE-100` 连续保存** | 同一文件连续覆盖次数 / 块大小 / 间隔 | `100` 次 × `4 KiB` / 间隔 `20 ms` / 对比合并窗口 `0 vs 200 ms`（`N=5`） | 同参数，`N=2` |
| **`E4` 存储与 GC** | 覆盖负载 / GC 保留策略 | `MA-3` + `MA-2 (Default vs NoBypass)` + `fork-3way` / `keep_events=1`（`N=5`） | 缩小规模，`N=2` |
| **`Metadata Cache`** | Git 仓库文件数 / 对比配置 | `2,000` 文件 / `ext4`, `Passthrough`, `TTL0`, `TTL1000`（`N=5`） | `200` 文件（`N=2`） |
| **`Shadow-Git + inotify`** | 仓库文件数 / 连续保存数 / 读写竞态交替轮数 | `2,000` 文件 / `100` 次保存 / `50` 轮交替竞态（`N=5`） | `100` 文件 / `10` 次保存 / `10` 轮竞态（`N=2`） |
| **`E6 files` 文件数扩展** | 文件规模阶梯（预埋历史深度 `100`） | **`1,000` / `5,000` / `20,000`** 文件（每档 `N=3`） | `50` / `150` 文件（`N=2`） |
| **`E6 views` 多视图扩展** | 并发活跃挂载视图数 × 每视图操作数 | **`1` / `2` / `4` / `8`** 视图 × `200 ops/视图`（`2,000` 文件，`N=3`） | `1` / `2` / `4` 视图 × `20 ops/视图`（`N=2`） |
| **`E6 history` 历史扩展** | `(历史事件数, 检查点数)` 阶梯 | **`(100, 10)` / `(1000, 50)` / `(10000, 200)`**（`2,000` 文件，`N=3`） | `(20, 4)` / `(50, 10)`（`N=2`） |

---

## 3. 全套指标字典、计算公式与工程解读

### 3.1 `E2` 多主体归因、ReadSet 探针与异步基线对照指标

数据产出于 `attribution_gt.jsonl`、`attribution_pred.jsonl`、`readset_probes.jsonl` 及 `shadow_git/`，由 `scripts/calc_stats.py` 统一对齐评估。

#### （1）归因对齐与三级准确率公式
设 Ground Truth 真实操作数为 $M_{\text{gt}}$，系统记录并成功匹配到真实操作的条目数为 $\text{Matched}$（漏记数为 $\text{FN} = M_{\text{gt}} - \text{Matched}$），合并窗口未折叠或异常多记的伪分裂条目数为 $\text{FP}_{\text{spurious}} = K_{\text{pred}} - \text{Matched}$。在 `actor`、`session`、`tool` 任一归因层级上，设归因身份完全正确的匹配条目数为 $\text{TP}$：

$$\text{Coverage} = \frac{\text{Matched}}{M_{\text{gt}}}, \qquad \text{Accuracy} = \frac{\text{TP}}{M_{\text{gt}} + \text{FP}_{\text{spurious}}}, \qquad \text{CondAcc} = \frac{\text{TP}}{\text{Matched}}$$

- **指标解读要点**：
  - **`Accuracy`（严格全样本准确率，核心门禁指标）**：同时惩罚**漏记（`FN`）**、**归因张冠李戴（`FP_misattr`）**与**单次操作的伪分裂（`FP_spurious`）**。例如新建文件 `open(O_CREAT) → write → close` 若被错误拆成 `Create(0B)` + `Write(payload)` 两条事件，即使身份标签正确，$\text{FP}_{\text{spurious}} > 0$ 也会直接拉低 `Accuracy`。**在 `isolated_views`（三独立 L3 视图并发）下，`actor`、`session`、`tool` 三级 `Accuracy`（含 `reads_only` 子集）均应达到 `100.00%`。**
  - **`shared_mount_boundary`（共享挂载边界）**：多个未隔离会话直连同一主挂载点时，FUSE 请求携带真实进程 `pid/uid`，因此 **`actor` 与 `tool` 级归因仍应保持高准确率（目标 `100%`）**，同时用于验证系统对 `L1/L2` 共享挂载与 `L3` 隔离视图可信度边界的诚实区分。

#### （2）ReadSet 新鲜度与过期探针指标（`readset_probes`）
- **`initial_fresh_rate`**：读取文件并建立 ReadSet / Claim 后、未发生外部改动前的初始 `Fresh` 判定率（标准值：`1.0` / `100%`）。
- **`experiment.stale_detection_recall`（过期检测召回率）**：被其他主体修改（含 `A → B` 及 `A → B → A` 改回原值场景）的实验组样本中，被准确识别为 `Stale` 的比例（**硬门禁：`1.0` / `100%`**；小于 `1.0` 即存在过期结论放行风险 `false_fresh > 0`）。
- **`control.false_stale_rate`（误报过期率）**：仅无关文件发生写入、本文件从未被触碰的对照组样本中，被误判为 `Stale` 的比例（**硬门禁：`0.0` / `0%`**）。

#### （3）`Shadow-Git + inotify` 异步监听对照指标
- **`save_ms` / `save_drain_ms`**：用户写入完成耗时 vs 后台 `inotify` 队列排空并写入影子 Git 对象库的追赶延迟。
- **`missing_claims` / `late_reads` / `false_fresh`**：在 `0.5–2 ms` 高频读写交替下，异步 `inotify` 尚未消费完上一笔修改事件时，读端已读到新字节或旧快照，导致**漏捕中间版本（`missing_claims`）**或**将已过期版本误判为 `Fresh`（`false_fresh`）**。该实验定量证明了非特权 FUSE **同步路径拦截**相比旁路异步监听在并发因果一致性上的不可替代性。

---

### 3.2 `E3` I/O 吞吐、真实工作流与版本控制原语指标（`perf_raw.csv`）

| 负载 | 字段名 (`metric`) | 单位 | 方向 | 工程物理含义与瓶颈诊断指南 |
| :--- | :--- | :---: | :---: | :--- |
| **`MB-1`** | `write_throughput`<br>`write_latency_ms` | `MB/s`<br>`ms` | 越高越好<br>越低越好 | **大文件顺序写 + `fsync` 带宽**。反映 `StagedFile` 流式写入、增量 BLAKE3 计算、`copy_file_range` 零拷贝提升及 `cas/` 落盘效率。若远低于 `Control-Passthrough`，优先检查是否发生了整文件二次重读算哈希或用户态双缓冲拷贝。 |
| **`MB-1`** | `read_throughput`<br>`read_latency_ms` | `MB/s`<br>`ms` | 越高越好<br>越低越好 | **大文件单遍顺序冷读带宽**。注意区分两类内核路径：中小文件（`<= 64 MiB`）走 `FOPEN_KEEP_CACHE` 可吃满内核热页缓存（二次读取逼近原生内存带宽）；超大流式文件（`> 64 MiB`）单遍冷读走 `FOPEN_DIRECT_IO`（1 MiB `FUSE_MAX_PAGES` 请求 + 零分配缓冲/双缓冲顺序预读），可避开 Linux FUSE 默认 `128 KiB` 冷页缓存双拷贝退化，吞吐甚至可超越默认 `Control-Passthrough`。 |
| **`MB-2`** | `ops_per_sec`<br>`p50_ms` / `p95_ms`<br>`total_ms` | `ops/s`<br>`ms`<br>`ms` | 越高越好<br>越低越好<br>越低越好 | **高频小文件创建-多次覆写-删除吞吐与尾延迟**（每文件计 5 ops）。最核心的元数据与写事务压力指标，直接检验：① 短命文件合并窗口内未固化 `.pending` 快照自动丢弃；② 单真值 WAL + `SQLite synchronous=NORMAL` 消除双重 `fsync`；③ Leader-Follower 组提交与 CAS 分片目录批量 `fsync_dir`。若 `p95_ms` 偏高，检查是否在持有 `Journal` 锁期间执行了磁盘读或哈希计算。 |
| **`MB-3`** | `total_ms` | `ms` | 越低越好 | **2,000 文件目录树枚举与抽样小读总耗时**。直接反映 `FUSE_DO_READDIRPLUS`（消除 `readdir` 后逐项 `lookup` 往返）、内核 dcache TTL 命中率以及 `TrackedReadOnly` `open` 阶段的轻量状态捕获开销。 |
| **`MA-1`** | `git_status_ms`<br>`git_diff_ms`<br>`git_commit_ms`<br>`total_ms` | `ms` | 越低越好 | **2,000 文件仓库 Git 日常三连耗时**。`git status` 对全树 `lstat` 与 `.git` 目录路径解析极度敏感：对比 `TTL0`、`Adaptive` 与 `TTL1000` 可检验 `Adaptive` 对 `.git` 目录骨架（缓存）与 `.git/HEAD`、`.git/index`、`*.lock`（`0 ms` 实时透传）的分层是否精准。 |
| **`MA-2`** | `cargo_cold_s`<br>`cargo_incremental_s`<br>`pytest_s` / `total_s` | `s` | 越低越好 | **真实编译器与测试框架端到端耗时**。编译器在 `target/` 下产生海量临时 `.o`/`.d`/`.rmeta` 随机写与重命名；`EpochFS-Default` 应贴近 `Control-Passthrough`（通常仅差数个百分点），而对比 `EpochFS-NoBypass` 可直观展示 `.epochfsignore` 构建旁路消除无意义编译产物入库的关键作用。 |
| **`MA-3`** | `total_s`<br>`rounds_per_s`<br>`events_per_s` | `s`<br>`rounds/s`<br>`events/s` | 越低越好<br>越高越好<br>适中稳定 | **智能体多轮持续读写迭代速率**。`rounds_per_s` 衡量业务层迭代速度；对比实际写入次数与 `events_per_s` 可同步验证 200 ms 合并窗口在连续编辑下的日志降噪效果。 |
| **`OP-1`** | `checkpoint_d{D}_ms`<br>`history_d{D}_ms`<br>`diff_d{D}_ms`<br>`restore_d{D}_ms`<br>`fork_d{D}_ms` | `ms` | 越低越好 | **不同历史深度 $D \in \{500, 2000\}$（冒烟 $\{50, 150\}$）下的版本控制原语延迟**。健康系统的 `checkpoint`、`history --limit`、`diff`、`restore` 与硬链接 CoW `fork` 耗时应主要取决于**工作树当前活跃文件数或变更集大小 $\Delta$**，而非历史总深度 $D$（即 $D=2000$ 相对 $D=500$ 不应出现线性劣化）。 |

---

### 3.3 元数据缓存专项指标（`metadata_cache.json`）

由 `scripts/bench_metadata_cache.py` 采集，固定在 `2,000` 文件仓库热缓存状态下对比 `Baseline-0`、`Control-Passthrough`、`EpochFS-TTL0` 与 `EpochFS-TTL1000`（可扩展 `Adaptive`）：

- **`stat_ms`**：在单次挂载内完成预热后，连续对 2,000 个受控文件执行 `os.stat()` 的总耗时（毫秒）。`TTL0` 下每次 `stat` 均穿越 `/dev/fuse` 往返用户态（约数百毫秒）；开启 `TTL1000` / `Adaptive` 后命中内核 inode 属性缓存，**`stat_ms` 应骤降两个数量级并逼近原生 `ext4`（`< 5 ms`）**。
- **`git_ms`**：热缓存下执行 `git status --porcelain` 的总耗时（毫秒）。反映 `readdirplus` + dcache 正向缓存 + `.git` 索引检查的综合元数据效率。
- **`planned_rounds` / `completed_rounds` / `paired_rounds`**：计划轮数、各配置实际完成轮数与跨配置可配对共同轮数（详见第 4.1 节配对完整性规范）。

---

### 3.4 `E4` 存储开销、去重率、写合并倍率与写放大指标（`storage_metrics.csv`）

#### （1）基础字节计数定义
- **`seed_logical_bytes` ($S$)**：`epochfs init` 时初始受控工作树全部普通文件与符号链接的逻辑总字节数。
- **`cas_after_init_bytes` ($C_0$)**：初始化基线入库后 `<state_dir>/cas/` 对象仓的初始内容总字节数（已含初始树内部重复文件去重）。
- **`v_naive_bytes` / `write_naive_bytes` ($W$)**：运行期所有分支已记录版本事件（`Create`、`Write`、`Truncate`、`Symlink`）写后文件逻辑大小（`after_state.size`）的累加和——代表“每次事件均不做去重全量拷贝备份”的朴素版本库增量体积。
- **`v_cas_apparent_bytes` ($C$)**：工作负载结束时 `<state_dir>/cas/` 内所有唯一 BLAKE3 对象的逻辑字节总和。
- **`v_cas_disk_bytes`**：`<state_dir>/cas/` 实际占用的文件系统块字节数（`st_blocks * 512`，反映 `4 KiB` 块对齐开销）。
- **`v_wal_sqlite_bytes`**：`<state_dir>/wal/wal.log` 与 `meta.db`（含 `-wal`/`-shm`）的元数据总字节数。
- **`v_head_bytes`**：当前活跃工作区 `lower_dir` 受控文件的最新逻辑总字节数。
- **`raw_write_syscalls` vs `recorded_version_events`**：应用层针对**受控路径**发起的原始写操作次数（自动剔除 `.epochfsignore` 旁路写 `bypass_raw_ops`） vs 经 200 ms 窗口合并后实际写入 WAL/SQLite 的版本事件条数。

#### （2）四大核心存储效率派生公式

1. **全生命周期内容去重节省率**：
   $$R_{\text{life}} = 100 \times \left(1 - \frac{C}{S + W}\right)\%$$
2. **增量写入内容去重节省率**（衡量运行期重复内容/跨分支共享块消减能力）：
   $$R_{\text{inc}} = 100 \times \left(1 - \frac{\max(C - C_0,\, 0)}{W}\right)\%$$
3. **受控写事件合并压缩比（Coalescing Ratio）**：
   $$\text{CoalescingRatio} = \frac{\text{raw\_write\_syscalls}}{\text{recorded\_version\_events}}$$
   - *解读*：`CoalescingRatio >> 1`（例如高频流式小块写或连续保存下达数十至上百倍）表明 `WriteCoalescer` 有效将突发碎片写折叠为语义完整的版本事件，同时避免了中间过渡态写入 CAS。
4. **GC 历史回收率**：
   $$R_{\text{gc}} = 100 \times \left(1 - \frac{\text{cas\_after\_gc\_bytes}}{\text{cas\_before\_gc\_bytes}}\right)\%$$
   - *解读*：执行 `epochfs gc --keep-events 1 --grace-secs 0` 后，验证不再被任何分支活跃树、检查点及保留窗口引用的历史 CAS 对象被物理清理，且 GC 后 `epochfs fsck --check-only --verify-content` 必须 `dangling_refs == 0`。

#### （3）`SAVE-100`、`SQLITE-4K` 与守护进程物理写放大
- **`SAVE-100`（`save_100.jsonl`）**：同一 `4 KiB` 文件以 `20 ms` 间隔连续覆写保存 `100` 次（仅第 100 次 `fsync`）。
  - 在 `coalesce_ms = 0` 下产生 `100` 个独立 CAS 对象；
  - 在默认 `coalesce_ms = 200`（最大窗口上限 `5 × 200 ms = 1,000 ms`）下，`2,000 ms` 内的 100 次保存被折叠且未固化的 `.pending` 临时快照在内存中直接更替淘汰，**`cas_objects_delta` 必须 `<= 3`**（节省 `97%+` 对象落盘），且独立工作区第 50 次检查点恢复逐字节校验必须 `100%` 一致。
- **`SQLITE-4K`（`sqlite_4k.jsonl`）**：离线测量纯 SQLite 单库存储文件块时的 WAL 页级写放大（$\frac{\text{wal\_frames} \times 4096}{\text{logical\_bytes}}$），作为解释“为何 EpochFS 采用 CAS 文件对象 + 轻量元数据 WAL 分离架构而非将文件块塞进 SQLite B-Tree”的定量机制对照。
- **守护进程物理写放大（Write Amplification）**：通过采样挂载守护进程 `/proc/<pid>/io` 的 `write_bytes` 增量除以负载逻辑写入字节数 $\frac{\Delta \text{daemon\_write\_bytes}}{\text{logical\_bytes}}$，直接监控 `staging → lower_dir + cas/ + wal.log + meta.db` 全链路是否存在冗余磁盘写。

---

### 3.5 `E5` 并发冲突矩阵与崩溃持久性指标

1. **`E5.1` 五场景并发矩阵（`CONC-1..CONC-5`，每场景连续 3 轮）**：
   - `CONC-1`：跨会话同文件并发写冲突（验证 `Sidecar` 双版本无损保留与 `Reject` `EAGAIN` 拦截，零静默覆盖）；
   - `CONC-2`：单写者 + 多并发读者（验证读者只见写前旧版或封存后完整新版，绝不读到半写脏页）；
   - `CONC-3`：打开句柄写入期间遭遇跨视图 `unlink` / `rename`（验证 `OrphanedWriteAfterUnlink` / `InodeMovedTo` 归档与句柄语义不崩溃）；
   - `CONC-4`：活跃写句柄打开期间并发触发控制面 `checkpoint` 与 `restore`（验证非强制恢复安全拒绝、`--force` 恢复原子分离旧句柄并使其后续读写/刷盘确定性返回 `ESTALE`）；
   - `CONC-5`：多视图跨目录并发 `rename` 与 `RENAME_EXCHANGE`（验证全局字典序多路径/Inode 锁无死锁、目录树映射零环路零丢项）。
2. **`E5.2` 五点故障注入（`FI-1..FI-5` × 3 轮）与 `DUR-1` 强杀保留率**：
   - 覆盖 `cas_tmp_partial`（`FI-1`）、`before_wal_commit`（`FI-2`）、`checkpoint_mid_write`（`FI-3`）、`restore_mid_apply`（`FI-4`）及合并窗口内异步 **`SIGKILL`**（`FI-5`）；每次故障后重开/执行 `fsck` 必须 `100%` 收敛至一致状态，残余暂存文件被自动清理或隔离，零悬空 CAS 引用。
   - **`DUR-1`（`RPO = 0` 硬门禁）**：连续 20 次“写入文件 → `fsync(fd)` → 立即 `SIGKILL` 挂载守护进程 → 重新挂载校验”，**已完成 `fsync` 的文件字节保留率必须严格等于 `100.0%`（`20/20`）**，且此前所有轮次已落盘文件零损坏。

---

### 3.6 `E6` 三维规模扩展性指标（`scaling_metrics.csv`）

#### （1）`files` 维度（`1,000` → `5,000` → `20,000` 文件）
- **`mount_startup_ms`**：从拉起 `epochfs mount` 子进程到 `ready_file` 就绪的端到端启动延迟。
  - *解读*：依靠干净卸载水位线封印（校验 `wal_len / max_seq / tree_root`），**干净态挂载应为 $O(1)$ 常数级（`20,000` 文件下通常 `< 60 ms`）**；若随文件数呈线性增长（如达数百毫秒），说明错误触发了全量 `lower_dir` 磁盘遍历扫描。
- **`checkpoint_ms` / `fork_ms` / `git_status_ms`**：大规模目录树下的打点、硬链接 CoW 分支派生与全树 Git 状态扫描耗时。
- **`daemon_vm_hwm_mb`（峰值常驻内存 `VmHWM`）**：监控守护进程内存随文件规模的增长斜率（`SharedInodeTable` 与缓存结构应保持轻量线性、无内存泄漏）。

#### （2）`views` 维度（`1` → `2` → `4` → `8` 并发活跃视图）
- **`agg_throughput_ops_s`（多视图聚合总吞吐）** 与 **`op_p95_ms`（单操作 p95 延迟）**：衡量多智能体并行作业时的横向扩展比（$\frac{\text{Throughput}_{8\text{v}}}{\text{Throughput}_{1\text{v}}}$）。
- **`attribution_accuracy`**：高压并发下各视图操作的 L3 归因准确率（**硬门禁：全档位保持 `1.0` / `100%`**）。
- **锁争用剖析四联指标（内置白盒诊断器）**：
  - `lock_wait_share`：所有视图总锁等待时间占压测墙钟时间的比例；
  - `lock_wait_avg_us` / `lock_wait_max_us`：单次获取引擎/日志锁的平均与最坏等待微秒数；
  - `lock_contended_count`：发生实际阻塞争用的锁获取次数。
  - *解读*：当 4→8 视图吞吐进入平台期时，直接查看 `lock_wait_share` 与 `lock_wait_max_us` 即可判定瓶颈是在用户态引擎/日志锁争用，还是在内核 VFS / 底层磁盘 `fsync` 带宽饱和。

#### （3）`history` 维度（`(100, 10)` → `(1000, 50)` → `(10000, 200)` 事件与检查点）
- **`history_limit20_ms` / `diff_nearest_ms`**：最近 20 条历史分页查询与相邻检查点差异计算耗时（依赖 SQLite 复合索引，应保持毫秒级 $O(1)$，不随总历史增长而退化）。
- **`restore_ms`**：深历史跨度恢复耗时。
- **`fsck_ms` vs `fsck_incremental_ms`**：全量离线一致性校验 vs `--incremental` 增量水位线校验耗时。`10,000` 事件深度下 **`fsck_incremental_ms` 应稳定在 `<= 15 ms`**，满足高频挂载前/日常快速巡检需求。
- **`state_dir_bytes` / `state_dir_apparent_bytes`**：长期演进下的状态目录磁盘占用增长曲线。

---

## 4. 统计计算规范与显著性判定准则

所有正式性能报告与版本对比必须由 `scripts/calc_stats.py`（或同等同口径统计引擎）按以下严格数理规范计算：

### 4.1 预热剔除与配对轮次完整性门禁（`E12` 规范）
1. **预热剔除**：所有包含 `warmup == 1`（第 `0` 轮）的记录严格排除在任何统计量之外，正式结论仅基于 `N >= 5`（`E6` 大规模维度 `N >= 3`）的正式测量轮次。
2. **配对完整性检查**：对比两组配置 $A$ 与 $B$ 时，必须核对计划轮数 `planned_rounds`、各自完成轮数 `completed_rounds` 与共同完成的配对轮数 `paired_rounds`：
   - **正式报告硬性要求 `completed_rounds == planned_rounds` 且 `paired_rounds == planned_rounds`**；
   - 若因中途中断导致样本缺轮（`paired_rounds < planned_rounds`），汇总输出必须显式标记 `INCOMPLETE`，**严禁在不同轮次子集的未配对均值上直接相除计算总加速比**（防止因某轮背景抖动造成“把加速算成减速”的辛普森/缺轮悖论）。

### 4.2 描述统计量与小样本 95% 置信区间
对每组配置的 $N$ 个正式观测值 $x_1, \dots, x_N$：
- **中位数（Median）**：作为主汇总表首选代表值，具备对偶发操作系统调度脉冲的抗噪鲁棒性；
- **样本均值与无偏标准差**：
  $$\bar{x} = \frac{1}{N}\sum_{i=1}^{N} x_i, \qquad s = \sqrt{\frac{1}{N-1}\sum_{i=1}^{N}(x_i - \bar{x})^2}$$
- **95% 置信区间（Student-$t$ 分布）**：因 $N=5$（或 $N=3$）属小样本，**严禁使用正态近似 $1.96$**，必须采用自由度 $df = N - 1$ 的双侧 Student-$t$ 临界值 $t_{0.975,\,N-1}$（当 $N=5$ 时 $t_{0.975, 4} = 2.7764$；当 $N=3$ 时 $t_{0.975, 2} = 4.3027$）：
  $$\text{CI}_{95\%} = \left[\bar{x} - t_{0.975,\,N-1}\frac{s}{\sqrt{N}},\; \bar{x} + t_{0.975,\,N-1}\frac{s}{\sqrt{N}}\right]$$

### 4.3 跨版本显著性检验双重硬判据（Welch $t$-test + CI 不重叠）
比较优化后版本（组 1：$\bar{x}_1, s_1, N_1$）与基线版本（组 2：$\bar{x}_2, s_2, N_2$）时，采用不假定等方差的**双侧 Welch $t$ 检验**：

$$t = \frac{\bar{x}_1 - \bar{x}_2}{\sqrt{\frac{s_1^2}{N_1} + \frac{s_2^2}{N_2}}}, \qquad \nu = \frac{\left(\frac{s_1^2}{N_1} + \frac{s_2^2}{N_2}\right)^2}{\frac{(s_1^2 / N_1)^2}{N_1 - 1} + \frac{(s_2^2 / N_2)^2}{N_2 - 1}}$$

报告结论必须严格遵守以下三档分类标准，严禁夸大统计噪声：
1. **统计显著提升（Statistically Significant Improvement）**：指标变化方向为优，且**同时满足双侧 Welch $p < 0.05$ 与两组 $\text{CI}_{95\%}$ 区间不重叠**；
2. **统计显著退化（Statistically Significant Regression）**：指标变化方向为劣，且双侧 Welch $p < 0.05$（无论 CI 是否微弱接触，均须触发回归根因排查）；
3. **同量级 / 统计不显著（No Statistically Significant Difference）**：$p \ge 0.05$ 或两组 $\text{CI}_{95\%}$ 存在重叠——即使中位数有小幅改善，也必须在报告中如实定性为“保持同量级 / 差异不显著”。

---

## 5. 标准执行工作流与一键命令参考

以下命令均在**仓库根目录**下以普通用户执行。

### 5.1 阶段一：构建预检与全量正确性/并发/故障注入门禁（压测前置必跑）

```bash
# 1. 环境依赖校验 + Release 构建（产出 target/release/epochfs、epochfs-mcp 与 target/bin/static_patcher）
bash scripts/build.sh --release

# 2. 代码格式、零警告 Clippy 与全量单元/集成/并发/故障注入回归（3 轮完整矩阵）
cargo fmt --all -- --check
RUSTFLAGS="-D warnings" cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
bash scripts/test_all.sh --full
bash scripts/test_spaced_zh_path.sh
python3 scripts/exp_pipe_twoproc.py --all --bin "$PWD/target/release/epochfs" --attr-ttl-ms 1000
python3 scripts/exp_pipe_twoproc.py --all --bin "$PWD/target/release/epochfs" --attr-ttl-ms 0
```

### 5.2 阶段二：开跑前静机与磁盘 `fsync` 延迟健康检查

```bash
python3 - <<'PY'
import os, pathlib, shutil, subprocess, tempfile, time

mounts = [l for l in open("/proc/mounts") if " fuse" in l and "epochfs" in l]
assert not mounts, f"存在残留 FUSE 挂载，请先卸载:\n{''.join(mounts)}"

root = pathlib.Path.home() / ".cache/epochfs-eval"
root.mkdir(parents=True, exist_ok=True)
d = pathlib.Path(tempfile.mkdtemp(prefix="fsync_check_", dir=root))
buf, lat = os.urandom(4096), []
fd = os.open(d / "probe.bin", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
try:
    os.write(fd, buf); os.fsync(fd)
    for _ in range(100):
        t0 = time.perf_counter_ns()
        os.write(fd, buf); os.fsync(fd)
        lat.append((time.perf_counter_ns() - t0) / 1e6)
finally:
    os.close(fd); shutil.rmtree(d, ignore_errors=True)

lat.sort()
load1 = float(open("/proc/loadavg").read().split()[0])
print(f"loadavg_1m={load1:.2f} | 4KiB fsync x100: p50={lat[50]:.2f}ms, p95={lat[95]:.2f}ms, max={lat[-1]:.2f}ms")
assert load1 < 0.80 and lat[50] < 2.0 and lat[95] < 3.5, "系统负载偏高或底层磁盘处于慢盘态，暂勿采集正式性能数据！"
print("OK: 静机与快盘状态符合正式压测准入标准。")
PY
```

### 5.3 阶段三：执行全量性能基准流水线

#### 方式 A：快速全链路冒烟验证（开发迭代期约 2–3 分钟）
```bash
bash scripts/eval_all.sh --quick --run-id "smoke_$(date -u +%Y%m%d_%H%M%S)"
```

#### 方式 B：正式全量标准评测流水线（产出完整原始数据与 `summary.{json,md}`）
```bash
export EPOCHFS_BIN="$PWD/target/release/epochfs"
RUN_ID="eval_$(date -u +%Y%m%d_%H%M%S)"
bash scripts/eval_all.sh --run-id "$RUN_ID"
```

#### 方式 C：按需单跑分项基准或指定 TTL 策略消融
```bash
export EPOCHFS_BIN="$PWD/target/release/epochfs"
RUN_ID="custom_$(date -u +%Y%m%d_%H%M%S)"

# 1. 仅测 E2 正式规模多主体归因（900 + 150 + 30）
EPOCHFS_EVAL_TTL_POLICY=adaptive \
  python3 scripts/bench_attribution.py --bin "$EPOCHFS_BIN" --run-id "$RUN_ID" --runs 3 --ops 300

# 2. 仅测指定 E3/E4 子负载（支持逗号分隔：MB-1,MB-2,MB-3,MA-1,MA-2,MA-3,OP-1,E4,SAVE-100,SQLITE-4K）
EPOCHFS_EVAL_TTL_POLICY=adaptive \
  python3 scripts/bench_perf_storage.py --bin "$EPOCHFS_BIN" --run-id "$RUN_ID" --runs 5 --include-passthrough --only MB-1,MB-2,SAVE-100

# 3. 仅测 E6 指定扩展维度（files / views / history）
EPOCHFS_EVAL_TTL_POLICY=adaptive \
  python3 scripts/bench_scaling.py --bin "$EPOCHFS_BIN" --run-id "$RUN_ID" --runs 3 --dimensions files views history

# 4. 元数据缓存专项与异步 Shadow-Git 竞态对照
python3 scripts/bench_metadata_cache.py --bin "$EPOCHFS_BIN" --files 2000 --runs 5 --out "eval/raw_results/${RUN_ID}/metadata_cache.json"
python3 scripts/bench_shadow_git_inotify.py --bin "$EPOCHFS_BIN" --runs 5 --out "eval/raw_results/${RUN_ID}/shadow_git"

# 5. 统一汇总生成统计报告（eval/reports/<RUN_ID>/summary.{json,md}）
python3 scripts/calc_stats.py --input "eval/raw_results/${RUN_ID}" --output "eval/reports/${RUN_ID}"
```

### 5.4 阶段四：产物结构校验与收尾清场检查

评测完成后，核对以下标准目录产物并确认测试环境归零：

```text
eval/
├── raw_results/<RUN_ID>/
│   ├── env_manifest.json          # 硬件/内核/Git提交/二进制SHA256/阶段一致性审计清单
│   ├── bench_params.json          # 本次运行生效的完整负载规模与种子参数
│   ├── attribution_gt.jsonl       # E2 真实操作 Ground Truth 序列
│   ├── attribution_pred.jsonl     # E2 系统历史+ReadSet 预测归因序列
│   ├── readset_probes.jsonl       # E2 ReadSet 新鲜度与过期探针记录
│   ├── perf_raw.csv               # E3 原始迭代样本（含 warmup=0/1 标记）
│   ├── storage_metrics.csv        # E4 去重/合并/GC 原始字节与系统调用计数
│   ├── save_100.jsonl             # SAVE-100 连续保存与第 50 次打点恢复核验
│   ├── sqlite_4k.jsonl            # SQLITE-4K 离线单库页写放大对照
│   ├── scaling_metrics.csv        # E6 三维扩展性与锁争用剖析指标
│   ├── metadata_cache.json        # 热缓存 stat / git status 对照结果
│   └── shadow_git/                # Shadow-Git + inotify 异步监听对照数据
└── reports/<RUN_ID>/
    ├── summary.json               # 机器可读全量统计（中位数/均值/SD/95% CI/t检验/归因矩阵）
    └── summary.md                 # 人类可读标准评测汇总报告
```

清场核验命令（所有输出均须确认 `0` 残留）：
```bash
awk '$3 ~ /^fuse/ && $1 != "fusectl" {print}' /proc/mounts
ps -ef | grep -E "[b]ench_attribution|[b]ench_perf_storage|[b]ench_scaling|/epochfs " || echo "Clean: 0 residual processes"
```

---

## 6. 后续版本迭代统一准入红线（Release / PR Gate Checklist）

后续任何性能优化或架构改动分支在合入主干前，必须逐条核验以下 **10 项统一准入标准**：

- [ ] **编译与格式零瑕疵**：`cargo fmt --all -- --check`、`RUSTFLAGS="-D warnings" cargo check --workspace --all-targets --locked`、`cargo clippy --workspace --all-targets --locked -- -D warnings` 全部 `0` 错误、`0` 警告。
- [ ] **单元与集成测试全绿**：`cargo test --workspace --locked` 与 `python3 -m unittest discover -s scripts/tests -v` 全部 `0 failed, 0 ignored`。
- [ ] **兼容性与并发矩阵全过**：`bash scripts/test_all.sh --full`（`E1.1` 6/6 + `E5.1` 15/15 + `E5.2` 15/15）、`bash scripts/test_spaced_zh_path.sh`、`exp_pipe_twoproc.py --all`（`TTL0` 与 `TTL1000`）100% 通过。
- [ ] **`RPO = 0` 崩溃安全零降级**：`FI-1..FI-5` 及 `DUR-1`（`fsync` 后立即 `SIGKILL` 强杀恢复）已提交数据保留率 **严格 `= 100.0%`**，`fsck --check-only --verify-content` 零悬空引用、零未预期路径漂移。
- [ ] **归因与 ReadSet 零退化**：正式规模 `E2`（`900 + 150 + 30`）在所测全部 TTL 策略（`TTL0` / `TTL1000` / `Adaptive`）下，隔离视图三级归因准确率（含 `Reads Only`）**`= 100.00%`**，过期召回率 **`= 100%`**，误报率 **`= 0%`**，保留只读句柄跨 `A → B → A` 线性化重绑定不退化。
- [ ] **`cas/` 不可变性守恒**：`cas/` 内部对象文件保持只读（`0400`），严禁与活跃可写 `lower_dir` 工作树文件直接共享硬链接。
- [ ] **溯源与轮次配对完整**：`env_manifest.json` 中 `provenance_consistent == true`、`git_dirty == false`，所有对比表满足 `completed_rounds == planned_rounds == paired_rounds`。
- [ ] **核心吞吐与延迟无显著退化**：相对上一稳定基线，任何核心指标不得出现双侧 Welch $p < 0.05$ 的非预期性能退化；宣称的优化项必须满足 **$p < 0.05$ 且 95% CI 不重叠**。
- [ ] **写合并与存储效率守恒**：`SAVE-100`（`coalesce_ms=200`）CAS 对象增量 **`<= 3`**，构建旁路开启时 `MA-2` 无异常存储膨胀。
- [ ] **环境清场归零**：评测结束后残留 FUSE 挂载 `= 0`、残留后台守护进程 `= 0`。
