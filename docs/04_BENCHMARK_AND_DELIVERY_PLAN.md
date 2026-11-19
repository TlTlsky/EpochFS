# 分册四：量化评测方案、实验方法论与 12·11 交付计划

> **阶段定位声明（纯文档设计阶段 `eng_doc`）**
> 本文档属于 **EpochFS（纪元工作区）** 在 **M0 阶段（2026-11-17 — 2026-11-18）** 产出的工程规划与详细设计分册，全面覆盖操作系统方向设计赛 **任务 8（量化评测）** 与 **2026-11-17 至 2026-12-11** 全周期研发交付执行规范。
> **本文档不包含任何系统原型代码或实测跑分结果**：文中列出的指标目标区间、开销预警线与校验判据均属待验证实验设计与验收门禁标准，真实实验数据须在后续 **M4 阶段（2026-12-05 — 2026-12-08）** 基于最终冻结代码实机运行产出，并随原始数据日志一并公开。

本文档严格遵循四级需求与设计分类准则：
- **`[R-赛题硬要求]`**：赛题任务 1~8 及必答特征规定的底线评测与交付要求；
- **`[C-已确认约束]`**：双人团队开发（2 名开发者协同）、总周期 `2026-11-17 ~ 2026-12-11`、Rust 实现、主验收平台锁定本机 WSL2 Ubuntu Kernel 6.18 (`x86_64`) 原生 `ext4` 分区、复用现有 `Antigravity (Gemini Ultra)` 与 `Codex CLI (ChatGPT Plus)` 订阅、无 macOS 与 `aarch64` 硬件；
- **`[D-候选设计]`**：具体实验隔离机制、Ground-Truth 对齐方式、故障注入钩子等子方案，均给出替代方案横向对比、成立前提与回退触发条件；
- **`[H-待验证假设]`**：依赖运行环境权限、智能体行为或原型实测确认的条目，严格关联全局台账 `[HV-01]`~`[HV-04]` 与 `[OQ-01]`。

---

## 1. 实验环境规范与评测方法论基线 `[R-赛题硬要求][C-已确认约束]`

### 1.1 软硬件实验环境与工具链固定清单

为保证团队研发产出在评测复现与答辩核验中的可追溯性，每次正式评测运行（Evaluation Run）启动前，自动化检查脚本必须采集并锁定下表中的全部软硬件元数据，写入本次评测元数据清单（`env_manifest.toml`）。

| 类别 | 字段标识 | 采集命令 / 来源 | 目标平台锁定值 / 预期约束 | 变更处理规则 |
| :--- | :--- | :--- | :--- | :--- |
| **宿主机硬件** | `host_cpu_model` | `lscpu \| grep "Model name"` | 本地 `x86_64` 物理核数与基频锁定 | 同批次对比实验不得切换宿主机或修改 WSL2 核数配额 |
| **内存配置** | `wsl_mem_limit_gb` | `free -b` 与 `.wslconfig` | 固定 WSL2 内存上限（如 `16 GiB` / `32 GiB`） | 评测期间关闭宿主高占内存非必要应用 |
| **底层磁盘** | `backing_nvme_dev` | `lsblk -o NAME,MODEL,ROTA` | 本地 NVMe SSD（`ROTA=0`） | 禁止使用机械盘或网络挂载卷 |
| **WSL2 内核** | `linux_kernel_release` | `uname -r` | `6.18.x-microsoft-standard-WSL2` (`x86_64`) | 确认内核支持 `/dev/fuse` 与 `cgroup v2` |
| **文件系统** | `backing_fs_type` | `findmnt -n -o FSTYPE,OPTIONS -T <dir>` | **原生 `ext4`**（挂载选项一并记录） | 若检测到 `9p`/`drvfs` 直接阻断退出 |
| **Rust 工具链** | `rustc_ver`, `cargo_ver` | `rustc --version` 与 `cargo --version` | Stable Rust（锁定具体版本号与 `Cargo.lock`） | 全评测周期保持同一工具链版本 |
| **FUSE 库与内建版本** | `libfuse3_ver`, `fuser_crate_ver` | `pkg-config --modversion fuse3` 与 `Cargo.lock` | `libfuse3`（Ubuntu 24.04/22.04 仓库包） | 需显式记录挂载参数（如 `auto_unmount`/`default_permissions`） |
| **SQLite 与 Git** | `sqlite_ver`, `git_ver` | `sqlite3 --version` 与 `git --version` | 系统原生 `git` 与内嵌/系统 `libsqlite3` | 确保支持 WAL 模式与 `git fsck --strict` |
| **Python 评测环境** | `python_ver`, `uv_ver`, `pytest_ver` | `python3 --version`、`uv --version`、`pytest --version` | 受控 `uv` 虚拟环境与固定 `pytest` 版本 | 锁定依赖包版本，避免解释器波动 |
| **被测智能体** | `antigravity_ver`, `codex_cli_ver` | 对应客户端版本命令与会话模式标记 | `Antigravity` 与 `Codex CLI`（`[HV-01]` 确认形态） | 如实记录工作于挂载点或降级受控 CLI 模式 |

### 1.2 WSL2 原生 `ext4` 强制约束与 `/mnt/c` 9P 阻断规范

在 WSL2 架构下，访问宿主机 Windows 盘符（`/mnt/c/...`）必须经过 **DrvFs / Plan 9 (9P) 协议桥接**，其目录遍历、`stat` 与小文件创建延迟相比原生 `ext4` 存在数量级劣化且文件锁、权限位及 `inotify` 语义不完整，若在此路径执行实验将彻底掩盖 `EpochFS` 自身 FUSE 链路与 CAS 存储的真实性能特征。

因此本方案确立**硬性环境隔离红线**：
1. **路径白名单与自动阻断**：裸机 `ext4` 基线目录、`EpochFS` 的 `backing_dir`（如 `~/.epochfs/workspaces/<ws_uuid>/backing/main/`）、旁路存储目录 `store_dir`（含 `cas/` 与 `meta.sqlite`）以及用户态 FUSE 挂载点 `<mnt_dir>`，**必须全部位于 WSL2 虚拟磁盘（VHDX）内部原生 `ext4` 分区（如 `/home/<user>/epochfs-eval/...`）**。
2. **启动前预检强制校验**：`scripts/check_env.sh` 与 `crates/epoch-cli` 测试驱动启动前执行四重检查，任一项失败立即以非零退出码终止评测：
   - 校验目标路径规范化（`realpath`）前缀**不得命中** `/mnt/[a-zA-Z]/`；
   - 调用 `stat -f -c %T <path>`（对应内核 `statfs.f_type`）确认全部关键路径文件系统类型均为 `ext2/ext3`（即 Linux 内核中 `ext4` 的标准魔数 `0xEF53`），严禁 `v9fs`（9P）或 `tmpfs` 冒充持久化磁盘；
   - 校验剩余可用磁盘空间 $\ge 20\text{ GiB}$（防止小容量残留触发非预期的提前 `ENOSPC`，而 `ENOSPC` 专项测试在独立配额环回镜像或 `ulimit`/受限分区上运行）；
   - 检测当前系统 1 分钟平均负载（`/proc/loadavg`）低于设定静默阈值，且无并行重型构建进程干扰。

### 1.3 缓存控制、预热策略与统计重复规范 `[D-候选设计]`

为消除 Linux 内核页缓存（Page Cache）与 FUSE 内核缓存（`attr_timeout` / `entry_timeout`）带来的首轮偶然抖动，实验严格区分**冷缓存测试（Cold-Cache）**与**稳态预热测试（Warm-Cache Steady-State）**两类执行协议：

| 候选缓存控制方案 `[D-候选设计]` | 实现机制与操作步骤 | 横向对比与选择依据 | 成立前提与适用场景 | 主要风险与回退触发条件 |
| :--- | :--- | :--- | :--- | :--- |
| **方案 A（优先选定）：无特权 `posix_fadvise` + 独立克隆工作树 + 对称预热轮次** | 1. 冷缓存用例（如冷 `git status`、冷 `stat` 遍历）：每轮创建全新子目录克隆体并对样本文件调用 `posix_fadvise(POSIX_FADV_DONTNEED)` 释放页缓存，不丢弃正式计时；<br>2. 稳态用例（如顺序/随机读写、增量 `cargo build`、`pytest`、存储微改）：正式计时前固定执行 **1 次预热轮次（`is_warmup = true`）**，其耗时记录入原始日志但不计入均值/中位数，随后连续执行 **$N \ge 3$（推荐 $N = 5$）次** 正式轮次。 | **选择依据**：不依赖 `root` 权限即可在普通用户态安全运行（与 `[HV-02]` 无特权验收边界一致），且预热与冷态在 `bare_ext4` 与 `EpochFS` 两组间保持严格对称。 | WSL2 普通用户权限可用；对于 FUSE 挂载点内驻留的内核属性缓存，冷缓存组需配合独立新路径或重启挂载实例清除。 | **风险**：`POSIX_FADV_DONTNEED` 无法清理挂载层内部 dentry/inode 缓存。<br>**回退触发**：若 `M4` 发现冷缓存组组内方差（CV）超过 `15%`，则对冷态组触发重启 `epoch mount` 实例 + 备选方案 B（在 `sudo` 允许时执行 `drop_caches`）。 |
| **方案 B（备选增强）：全局 `drop_caches` 清理** | 每轮冷测试前通过 `sync && echo 3 > /proc/sys/vm/drop_caches` 全局刷新内核页缓存、dentry 与 inode 缓存。 | 清理最彻底，但要求 `root`/`sudo` 权限，且会误清整个 WSL2 实例（包括宿主 IDE 与终端自身缓存），引入跨轮次系统抖动。 | 仅在评测脚本明确获取免密 `sudo` 且需比对极致冷启动下限时作为辅助对照项。 | 在无特权受限沙盒中不可用，因此不作为默认主方案。 |

**随机种子与统计计算规范**：
- 所有含随机分布、并发交错或随机偏移的工作负载均由固定环境变量 `EPOCH_EVAL_SEED`（默认 `20261117`）驱动，多轮次间采用确定性派生种子 `seed_i = EPOCH_EVAL_SEED + i`，确保两套系统（`bare_ext4` 与 `EpochFS`）承受完全一致的输入序列。
- 每组实验至少重复 **$N \ge 3$ 次（正式交付推荐 $N = 5$ 次）**，每条正式轮次落盘一条原始 JSONL 记录，汇总报告必须同时给出：**算术均值（Mean）、中位数（Median）、样本标准差（StdDev）、最小值/最大值极差（Min–Max Range）及四分位距（IQR）**；禁止仅报告单次最好值。

### 1.4 统一范围边界、敏感文件保护与过滤规则强制披露规范 `[R-赛题硬要求]`

严格依据全局需求边界声明，评测期间遵循以下**四项强制规则**：

1. **强制过滤规则披露规范**：每次评测实验的原始记录（`trials_raw.jsonl`）与最终汇总表（`summary_metrics.csv`）必须显式携带 `--filter-profile` 字段（`full` 表示全量工作树归档，包括 `target/` 与 `__pycache__/`；`build-bypass` 表示启用 P1 规则跳过受控构建派生目录逐次内容归档）以及 `sensitive_rules_version`。**维度三（性能）与维度四（存储）的 `cargo` / `pytest` 宏基准必须优先报告 `full` 模式数据；若启用 `build-bypass` 优化组，必须并列披露两组数据与过滤规则详情，严禁仅展示过滤后性能充当全量开销。**
2. **敏感凭据文件全链路安全边界（对应 `01_SPEC.md` 1.3 节）**：对于匹配敏感规则（`.env`、`.env.*`、`*.pem`、`*.key`、`id_rsa*`、`id_ed25519*`）的文件，系统行为及评测验证必须完整覆盖以下四条规定：
   - **仅记录元数据审计**：在 `AttributionEvent` 与审计流中保留主体、操作、路径、时间与敏感标签，满足事后安全审计；
   - **明文不入库 CAS**：默认**绝不**将明文内容写入 `cas/blobs/` 持久对象库（或按策略执行只读拦截）；
   - **`epoch restore` 本地保留**：执行工作区回滚恢复时，默认**保留当前本地已存在的敏感文件不被删除、不被清空、不被历史版本覆盖**，并在 CLI 终端输出明确提示；
   - **`epoch fork` 非复制隔离**：派生独立分支工作区时，默认**不自动复制明文凭据文件**至目标派生工作区，并输出明确告警提示。
3. **构建派生目录恢复一致性（仅 P1 `build-bypass` 启用时）**：恢复历史源码版本后，被跳过归档的派生目录须标记为失效/待重建状态（或按配置清理非受管缓存），绝不混用旧二进制产物冒充一致状态。
4. **挂载点外路径与旁路直写边界**：`/tmp`、`~/.cargo` 等挂载点外路径明确列为 `DeclaredOutOfScope`（不采集、不归档）；在线运行期间绕过挂载点直接读写 `backing_dir` 属 `Unsupported Usage`，仅验证离线一致性诊断能否被动检出哈希漂移。

```mermaid
flowchart TD
    START["启动评测总控脚本 run_benchmarks.sh"] --> PRE["环境预检 check_env.sh (锁定 ext4 与禁用 /mnt/c 9P)"]
    PRE -->|"预检失败"| ABORT["非零退出码阻断运行"]
    PRE -->|"预检通过"| CONF["锁定随机种子与 --filter-profile (full 或 build-bypass)"]

    subgraph SG_EXEC["双路径对称评测执行 (1 次预热丢弃 + N >= 3 正式轮次)"]
        CONF --> BASE["对照组: bare_ext4 无本系统裸机基线"]
        CONF --> SYS["实验组: EpochFS FUSE 挂载运行态"]
        CONF --> GT["受控交叉读写与故障注入组"]
    end

    BASE --> RAW["汇总原始 JSONL (trials_raw.jsonl)"]
    SYS --> RAW
    GT --> MATRIX["生成归因混淆矩阵与故障校验日志"]

    RAW --> STAT["统计汇总 summary_metrics.csv (Mean / Median / StdDev / Min-Max)"]
    MATRIX --> STAT
    STAT --> PLOT["图表汇总 plot_benchmarks.py 生成评测图表"]
```

---

## 2. 六维量化评测体系：指标定义、数学公式与原始数据格式 `[R-赛题硬要求]`

**分维度基准方法声明**：为确保评测方法论科学客观，本体系严格区分各维度的对照基准，避免错误类比：
- **维度一（兼容性与敏感安全边界）**：以标准 POSIX 语义用例、`git fsck --full --strict`、`cargo`/`pytest`、敏感文件四项不变量及真实智能体端到端任务通过率为判定基准；
- **维度二（多主体与工具链归因）**：以内置高精度时间戳与确定性事件标识的**受控交叉读写 Ground-Truth 生成器**为判定基准（严禁以无本系统的裸 `ext4` 作为归因基准，亦严禁剔除 `UNKNOWN_SESSION` 事件）；
- **维度三（I/O 与开发工具链性能）**：以**同机器、同分区、同工具链版本、无 `EpochFS` 的原生裸 `ext4` 目录（`bare_ext4`）**为唯一科学性能基线，至少重复 3 次（推荐 5 次）；
- **维度四（存储放大与去重比）**：以累计原始逻辑写入字节 $W_{\text{raw\_bytes}}$、工作树净大小 $S_{\text{worktree}}$ 与历史归档逻辑总量 $L_{\text{archived}}$ 为基准测量绝对占用与放大系数；
- **维度五（故障注入与崩溃恢复）**：以确定性及随机注入点下的 `RPO = 0`、零悬空对象、`cas/staging/` 清理率、用户临时文件零误删与敏感文件存活为硬性不变量基准；
- **维度六（规模与并发扩展性）**：以跨规模梯度的分位数延迟（P50/P95/P99）斜率为性能退化判定基准。

---

### 2.1 维度一：真实工作区语义、Git 共存与敏感文件边界评测 `[R-赛题硬要求]`

#### 2.1.1 用例矩阵设计

| 用例组 ID | 评测子项 | 具体操作序列与验证内容 | 判定标准（Pass Condition） | 边界归类 |
| :--- | :--- | :--- | :--- | :--- |
| **`CMP-POSIX-BASIC`** | 基础文件与目录语义 | 创建/打开（`O_CREAT`/`O_TRUNC`/`O_APPEND`）、随机偏移 `pwrite`/`pread`、`truncate`、跨目录 `rename`（含覆盖已有目标）、`unlink`、`symlink`、`chmod`（执行位变更） | 全部系统调用返回码与文件内容/元数据同裸 `ext4` 一致；已知受限项（如硬链接跨挂载点或 `O_DIRECT` 若不支持）明确报错而非静默损坏 | 核心受管工作树 |
| **`CMP-GIT-WORKFLOW`** | Git 完整生命周期与变基 | 在 `EpochFS` 挂载工作区执行 `git init`、多轮 `git add/commit`、分支创建与 `git switch`、修改后 `git reset --hard`、冲突解决与 `git rebase -i`（自动化序列），以及操作前后穿插 `epoch restore`（默认工作树模式与 `--include-git` 模式） | 全部 Git 命令退出码为 `0`；每步操作后执行 `git fsck --full --strict` 无任何损坏、悬空或错误对象；默认 `epoch restore` 保持 `HEAD` 与索引自洽，`--include-git` 完整还原 `.git/` 状态 | 工作树 + `.git/` 协同 |
| **`CMP-TOOLCHAIN-BUILD`** | Rust 与 Python 工具链 | 在挂载区内运行 `cargo test`（含多 crate 编译、增量修改与并发链接）以及 `uv run pytest`（含字节码缓存生成与多文件夹具） | 构建产物可正常编译执行，测试全部通过且进程正常退出，无因文件句柄状态或锁语义导致的卡死/编译失败 | 全量 vs P1 过滤对照 |
| **`CMP-AGENT-REAL`** | 真实智能体闭环任务 | 在挂载点内分别驱动 `Antigravity`（主被测智能体）与 `Codex CLI`（或按 `[HV-01]` 降级验证路径启动的独立智能体会话）完成实际代码修复、测试运行与多轮对话改写 | 智能体完整读懂代码、完成修改并触发测试验证，全过程无路径解析失败、锁超时或文件丢失 | 受 `[HV-01]` 首周门禁确认 |
| **`CMP-SEC-SENSITIVE-CAS`** | 敏感文件明文零入库验证 | 在工作区创建 `.env`、`certs/tls.pem`、`keys/id_rsa_test`，写入高辨识度特征金丝雀串（如 `EPOCH_SECRET_CANARY_TOKEN_V1`），连续执行多次编辑、读取与 `epoch checkpoint create S_SEC` | 1. `epoch audit` 中包含对敏感文件的操作审计记录与敏感标签；<br>2. 递归扫描旁路目录 `cas/blobs/` 下所有解压/原始对象字节，**`EPOCH_SECRET_CANARY_TOKEN_V1` 匹配次数严格为 `0`** | 敏感文件策略核心项 |
| **`CMP-SEC-RESTORE-PRESERVE`** | `restore` 敏感文件保留验证 | 修改本地 `.env` 写入新令牌 `EPOCH_SECRET_LOCAL_KEEP_V2` 与新增 `local.key`，随后执行 `epoch restore ckpt/S_SEC`（含默认与 `--include-git` 模式） | 1. 普通源码文件精确回退至 `ckpt/S_SEC` 状态；<br>2. **本地 `.env` 与 `local.key` 内容保持 100% 完好**（未被删除、未被清空、未被覆盖），且 `restore` 标准输出包含明确敏感文件保留提示 | 敏感文件安全恢复项 |
| **`CMP-SEC-FORK-NONCOPY`** | `fork` 敏感文件不复制告警 | 从 `ckpt/S_SEC` 执行 `epoch fork ckpt/S_SEC --mountpoint <fork_mnt> --branch sec-test` | 1. 派生工作区 `<fork_mnt>` 包含完整非敏感源码树；<br>2. **派生工作区内不存在 `.env`、`tls.pem`、`id_rsa_test` 明文凭据**，且 `fork` CLI 输出明确的敏感文件跳过告警 | 敏感文件派生隔离项 |
| **`CMP-OOS-BOUNDARY`** | 挂载点外访问边界验证 | 任务进程读写 `/tmp/epoch_oos_probe.txt` 与 `~/.cargo/registry` 占位文件 | 系统正确将其归类为 `DeclaredOutOfScope`，旁路 `meta.sqlite` 与 `cas/blobs/` 不生成任何外部路径审计记录，不影响工作区核心判定 | 明确不覆盖边界（`DeclaredOutOfScope`） |

#### 2.1.2 维度一指标计算公式

为防止通过隐藏未覆盖项虚高通过率，统计汇总时必须将 `DeclaredOutOfScope` 用例数量 $N_{\text{out\_of\_scope}}$ 与正式受管通过率并列披露：
$$\text{CompatPassRate} = \frac{N_{\text{pass}}}{N_{\text{total}} - N_{\text{out\_of\_scope}}} \times 100\%$$
$$\text{SensitiveLeakCount} = \text{Count}_{\text{cas/blobs}}(\text{canary}) + \text{Count}_{\text{fork}}(\text{plaintext\_sensitive})$$
$$\text{SensitiveLocalPreservationRate} = \frac{N_{\text{preserved\_on\_restore}}}{N_{\text{total\_local\_sensitive\_files}}} \times 100\%$$

**验收判定目标（M4 实测门禁）**：核心兼容用例 $\text{CompatPassRate} = 100\%$，$N_{\text{out\_of\_scope}}$ 如实单列；$\text{SensitiveLeakCount} = 0$；$\text{SensitiveLocalPreservationRate} = 100\%$。

---

### 2.2 维度二：多主体与工具链操作归因评测（交叉读写 Ground Truth） `[R-赛题硬要求][D-候选设计][H-待验证假设]`

#### 2.2.1 受控交叉读写生成器与操作对齐策略 `[D-候选设计]`

为精准测定并发、短命子进程与多智能体场景下的归因质量，本评测设计专用的**多主体交叉读写基准生成器（Cross-Principal Ground-Truth Harness）**。

- **参与者与受控负载拓扑**：
  1. **`User` 主体**：覆盖两条路径——（a）通过 `epoch run --principal user:dev:s0 --role user -- ...` 显式启动的开发者终端，以及（b）未经过 `epoch run` 包装直接在交互 Shell 中执行指令以检验 UID/Session Leader 回退识别机制（识别为 `user:<name_or_uid>:<session>` 或边界未识别时的 `UNKNOWN_SESSION`）。执行编辑配置文件、运行 `git status` / `git commit`、以及短命 Shell 管道（`cp`、`mv`、`rm`）。
  2. **`Agent-A` 主体**：通过 `epoch run --principal agent:antigravity:ag01 --role agent`（或 `Antigravity` 受控 CLI 会话）启动，执行源码改写与 `pytest` 子进程（包含多级子进程嵌套：`sh -c "python -m pytest ..."`）。
  3. **`Agent-B` 主体**：通过 `epoch run --principal agent:codex:cx01 --role agent`（独立第二智能体会话）启动，并发读取 `Agent-A` 修改区附近的头文件/源码，改写重叠或相邻模块并拉起 `cargo check`（衍生短命 `rustc` 进程，存在毫秒级快速退出窗口）。
- **并发交错策略**：在固定时间槽（如 60 秒窗口）内按固定随机种子交错下发 `create`、`write`、`read`、`rename`、`unlink` 操作，刻意制造同一文件在相邻 50~200 ms 内由不同主体先读后写、或跨工具子进程连续变更的场景，形成真实并发竞争。

针对不同文件操作类型如何精确回溯至 Ground-Truth 记录的问题，评估以下两种对齐策略：

| 候选对齐策略 `[D-候选设计]` | 对齐机制实现 | 横向对比与选择依据 | 成立前提与适用边界 | 风险与回退触发条件 |
| :--- | :--- | :--- | :--- | :--- |
| **策略 A（优先选定）：混合确定性对齐键（Write 载荷令牌 + 非 Write 多维指纹匹配）** | 1. **`write` / `create_write`**：写入载荷末尾附带唯一不可重复注释令牌 `# gt_op_id=<uuid>`（或二进制尾标），通过 Ground Truth 预计算其 `post_state.blob_hash` 并与 `AttributionEvent` 精确匹配；<br>2. **`read`**：为每个读步骤分配具备唯一预置 `pre_state.blob_hash` 的目标文件版本，或在受控并发窗口内结合 `(rel_path, pre_state.blob_hash, pid_or_principal_slot, tool_exec, mono_ts_ns ∈ [t_start - δ, t_end + δ])` 唯一匹配；<br>3. **`rename`**：匹配 `(src_rel_path -> dst_rel_path, pre_state.blob_hash == post_state.blob_hash, op_kind="RENAME", mono_ts_ns 窗)`；<br>4. **`unlink`**：匹配 `(rel_path, pre_state.blob_hash, post_state=NULL, op_kind="UNLINK", mono_ts_ns 窗)`。 | **选择依据**：不修改待测 `EpochFS` 自身内核/FUSE 逻辑，避免测量探针污染；同时解决了 `read`/`rename`/`unlink` 无法携带内容载荷令牌的问题，实现全操作集无歧义 1-to-1 对齐。 | 要求生成器严格记录单调时钟调用前后边界 `[t_start, t_end]` 与预置文件哈希映射，且同步读并发冲突槽避免同一毫秒内同主体对同一相同哈希文件发起冗余重复读导致不可区分。 | **风险**：同一毫秒内不同进程对同一不变文件连续发起两次相同 `read` 时，若开启了 FUSE 内核页缓存读透传导致第二次读未进入用户态 FUSE，可能引发多对一计数歧义。<br>**回退触发**：交叉读用例强制采用 `O_DIRECT` 或按步轮换文件内容哈希/关闭页缓存复用选项（并单独标注为读归因受控前提）。 |
| **策略 B（备选）：纯时间戳 + PID 启发式对齐** | 仅依靠操作系统时间戳与进程树关系事后匹配事件。 | 当时钟抖动或短命 `rustc` PID 在毫秒内被内核复用了，事后匹配易产生误连，难以充当黄金判据。 | 仅适用于无法改造调用方的真实黑盒录制回放，不用于精确 FNR/FPR 定量标定。 | 放弃作为主方案，仅在黑盒演示抽检中使用。 |

#### 2.2.2 混淆矩阵定义与 `UNKNOWN_SESSION` 强制入账规则

设 Ground-Truth 真实操作事件全集为 $G$（$|G| = N_{\text{gt}}$），每个事件 $g \in G$ 拥有真实主体类别 $y(g) \in C$（例如 $C = \{\texttt{user:dev}, \texttt{agent:antigravity}, \texttt{agent:codex}\}$），同时拥有真实工具名 $u(g)$。系统采集并输出的受管工作区审计事件全集为 $O$。经双端对齐匹配后，产生如下互斥集合：

- **精确真阳性（True Positive, $TP_c$）**：对任意已知类别 $c \in C$，$TP_c = |\{g \in G : y(g) = c \land \hat{y}(g) = c\}|$；全局 $TP = \sum_{c \in C} TP_c$。
- **三类互斥假阴性（False Negative, $FN$）**：对未命中真实类别的事件 $g \in G$（$\hat{y}(g) \neq y(g)$），按错漏成因严格拆分为三桶，$FN = FN_{\text{missing}} + FN_{\text{unknown}} + FN_{\text{misattributed}}$（同时对类别 $c$ 计 $FN_c = |\{g \in G : y(g) = c \land \hat{y}(g) \neq c\}|$，恒有 $TP_c + FN_c = |\{g \in G : y(g) = c\}|$）：
  1. $FN_{\text{missing}}$：系统完全漏采（未记录该操作事件）；
  2. **$FN_{\text{unknown}}$**：系统虽捕获了事件与进程证据，但将主体标记为 **`UNKNOWN_SESSION`**（**硬性强制规定：所有 `UNKNOWN_SESSION` 事件必须全额计入 $FN$ 与 $\text{UnknownRate}$，严禁以“未知即豁免”或将其从分母剔除来美化准确率或漏报率**）；
  3. $FN_{\text{misattributed}}$：系统捕获事件但错误归因给了另一已知主体 $c' \in C \setminus \{y(g)\}$。
- **幽灵/冗余假阳性事件（Spurious False Positive, $S_{\text{spurious}}$）**：观察流 $O$ 中无法对齐到任何 Ground Truth 操作 $g \in G$ 的幻影事件或重复拆分的伪造主体事件。
- **类级别假阳性（$FP_c$）与类级别真阴性（$TN_c$）**：采用标准 **One-vs-Rest（一对多）** 划分对每个目标主体类 $c \in C$ 独立构造二分类混淆矩阵：
  - $FP_c = |\{g \in G : y(g) \neq c \land \hat{y}(g) = c\}| + |\{s \in S_{\text{spurious}} : \hat{y}(s) = c\}|$（他类错归为 $c$，外加幽灵事件错归为 $c$）；
  - $TN_c = |\{g \in G : y(g) \neq c \land \hat{y}(g) \neq c\}| + |\{s \in S_{\text{spurious}} : \hat{y}(s) \neq c\}|$（所有非 $c$ 事件且未被错标为 $c$ 的事件，包含正确归因给其他主体类、标为 `UNKNOWN_SESSION` 或 `MISSING` 的非 $c$ 事件）。

#### 2.2.3 归因评测核心数学公式

1. **主体归因整体准确率（Global Accuracy）与召回率（Global Recall）**：
   $$\text{Accuracy}_{\text{global}} = \frac{TP}{|G| + |S_{\text{spurious}}|}, \qquad \text{Recall}_{\text{global}} = \frac{TP}{TP + FN} = \frac{TP}{|G|}$$
2. **漏报率（False Negative Rate, FNR）与未知归属率（Unknown Rate）**：
   $$\text{FNR} = \frac{FN}{TP + FN} = \frac{FN_{\text{missing}} + FN_{\text{unknown}} + FN_{\text{misattributed}}}{|G|}$$
   $$\text{UnknownRate} = \frac{FN_{\text{unknown}}}{|G|}$$
3. **假阳性率（False Positive Rate, FPR — 采用标准 One-vs-Rest 定义，严禁将 $TP$ 放入分母）**：
   - 单类假阳性率（判定某具体智能体或用户被误嫁祸的概率）：
     $$\text{FPR}_c = \frac{FP_c}{FP_c + TN_c}$$
   - **宏平均假阳性率（Primary `FPR_macro`）**与**微平均假阳性率（`FPR_micro`）**：
     $$\text{FPR}_{\text{macro}} = \frac{1}{|C|} \sum_{c \in C} \frac{FP_c}{FP_c + TN_c}, \qquad \text{FPR}_{\text{micro}} = \frac{\sum_{c \in C} FP_c}{\sum_{c \in C} (FP_c + TN_c)}$$
4. **命名精准度、错误发现率（FDR）与幽灵事件率**：
   $$\text{Precision}_{\text{named}} = \frac{\sum_{c \in C} TP_c}{\sum_{c \in C} (TP_c + FP_c)}, \qquad \text{FDR}_{\text{named}} = 1 - \text{Precision}_{\text{named}}, \qquad \text{SpuriousRate} = \frac{|S_{\text{spurious}}|}{|G|}$$
5. **工具链路与六要素完整性检验**：
   - **联合归因准确率（Principal + Tool Match）**：$\text{JointAccuracy} = \frac{|\{g \in G : \hat{y}(g) = y(g) \land \hat{u}(g) = u(g)\}|}{|G| + |S_{\text{spurious}}|}$；
   - **六要素字段合规率（Schema Completeness）**：逐条验证 `AttributionEvent` 必须具备 **主体（`principal_id` + `tool_exec`）、操作（`op_kind`）、对象（`rel_path` + `inode_gen`）、前后状态（`pre_state` / `post_state` 含 `blob_hash`, `size`, `mode`）、顺序（`lamport_seq` 严格递增）、时间（`mono_ts_ns` 与 `wall_ts_ns` 非零）** 六项非缺失且自洽。

#### 2.2.4 双权限运行模式对照验证（关联 `[HV-02]` 首周门禁）

为防止仅在特权环境中“虚假过关”，维度二强制拆分为两组独立实验：
1. **标准增强模式（Privileged / `cgroup v2` + 可选 `aya` eBPF）**：运行于具备用户态 `cgroup v2` 委派或受控 `CAP_BPF` 的环境，测试对短命 `rustc` / `sh` 毫秒级子进程的追踪覆盖度；
2. **无特权降级模式（Unprivileged Fallback：会话环境变量/FD 信标 + 同步 `/proc/<pid>` 父子链回溯）**：显式禁用 `CAP_BPF` 与 `cgroup` 写入权限，在普通用户 WSL2 Shell 下完整重跑“用户 + `Agent-A` + `Agent-B` + `git`/`cargo`/`pytest`”受控并发交叉实验。
   - **目标待验证阈值（M4 确认）**：正常模式主体精确匹配率 $\ge 98\%$、$\text{FNR} \le 2\%$、$\text{FPR}_{\text{macro}} \le 1\%$；无特权降级模式在任务 2 受控场景下主体与工具联合识别准确率仍须达到可接受工程门槛（目标 $\ge 95\%$），且所有因进程提前退出导致的丢失均如实归入 `UNKNOWN_SESSION` 计入 $\text{UnknownRate}$ 与 $\text{FNR}$。

---

### 2.3 维度三：I/O 与开发工具链性能评测（对比裸 `ext4` 基线） `[R-赛题硬要求][H-待验证假设]`

维度三所有子项均设置**同环境无 `EpochFS` 的原生裸 `ext4` 对照基线（`bare_ext4`）**，按照 1.3 节规范执行 **1 次丢弃预热（稳态组）** 与 **$N = 5$（最低 $N \ge 3$）次正式测量**。

#### 2.3.1 性能负载测试矩阵

| 基准类别 | 测试 ID | 负载描述与具体参数 | 预热与缓存模式 | 主要观测指标 |
| :--- | :--- | :--- | :--- | :--- |
| **微基准：顺序流** | `MB-SEQ-IO` | 单文件 `128 MiB` 顺序写（`1 MiB` 块大小，末尾 `fsync`）与顺序读 | 1 次预热 + 5 次正式 | 吞吐量 (`MiB/s`)、总耗时 (`ms`) |
| **微基准：随机 I/O** | `MB-RAND-4K` | `32 MiB` 文件内执行 `4,000` 次随机 `4 KiB` 读与混合读写（70% 读 / 30% 写） | 1 次预热 + 5 次正式 | 吞吐量 (`IOPS`)、P95/P99 单次系统调用延迟 (`us`) |
| **微基准：元数据爆发** | `MB-META-SMALL` | 批量创建 `1,000` 个 `4 KiB` 小文件并随后重命名及删除（`create -> write -> close -> rename -> unlink`） | 每次新建独立目录，5 次正式 | 文件操作吞吐 (`ops/s`)、总耗时 (`ms`) |
| **微基准：冷/暖 Stat** | `MB-STAT-MIX` | 对 `5,000` 个文件树执行全树 `find . -printf` / `stat`（分冷缓存无预热组与热缓存 1 轮预热组） | 5 次冷态 + 5 次热态 | 目录扫描总耗时 (`ms`)、单次 `lstat` 平均延迟 |
| **宏基准：Git 工作流** | `MB-MACRO-GIT` | 在包含 `2,000` 文件与 `500` 提交的模拟中型仓库执行 `git status`（冷/热）与 10 提交历史 `git rebase` | 1 次预热（热态）+ 5 次正式 | 端到端命令行墙钟耗时 (`ms`) |
| **宏基准：Rust 构建** | `MB-MACRO-CARGO` | 针对中型 Rust Workspace（如 EpochFS 自身或等规模多 crate 项目）执行 `cargo check` 与单文件改动后增量 `cargo build` | 分别测量 `--filter-profile full` 与 `build-bypass` 两组（各 1 预热 + 5 正式） | 构建总耗时 (`ms`) 与触发的 CAS 持久化字节数 |
| **宏基准：Python 测试** | `MB-MACRO-PYTEST` | 运行包含 `200` 个测试用例的 `uv run pytest` 套件（含生成 `__pycache__` 字节码与临时夹具目录） | `--filter-profile full` 与 `build-bypass` 双组（各 1 预热 + 5 正式） | 测试执行总耗时 (`ms`) |

#### 2.3.2 相对性能开销计算公式（关联 `[HV-03]`）

对任一测试项 $k$，基于均值 $\bar{T}$ 与中位数 $\tilde{T}$ 同步计算相对于无本系统裸 `ext4` 基线的开销百分比：
$$\text{Overhead}_{\text{mean}}(\%) = \frac{\bar{T}_{\text{EpochFS}} - \bar{T}_{\text{ext4}}}{\bar{T}_{\text{ext4}}} \times 100\%, \qquad \text{Overhead}_{\text{median}}(\%) = \frac{\tilde{T}_{\text{EpochFS}} - \tilde{T}_{\text{ext4}}}{\tilde{T}_{\text{ext4}}} \times 100\%$$
对于吞吐量型指标（`MB-SEQ-IO` / `MB-RAND-4K` IOPS），同步报告吞吐下降比例：
$$\text{ThroughputDrop}(\%) = \frac{\text{Throughput}_{\text{ext4}} - \text{Throughput}_{\text{EpochFS}}}{\text{Throughput}_{\text{ext4}}} \times 100\%$$
- **待验证假设 `[HV-03]` 目标区间说明**：在 WSL2 `ext4` 上，受 FUSE 用户态往返与全量整文件 BLAKE3 计算影响，纯微基准随机小写入与大吞吐读写可能出现较显著折损，而实际开发宏基准（`git status` / 增量 `cargo build` / `pytest`，受限于编译器和解释器自身 CPU 占比）预期相对开销处于工程可接受区间（以 M4 实测数值如实披露为准，绝不预设硬性夸大承诺）。

---

### 2.4 维度四：存储空间开销、写放大与去重比评测 `[R-赛题硬要求][D-候选设计]`

#### 2.4.1 核心存储测度量与计算公式

在每个存储评测轮次结束并完成 `sync` 落盘后，自动化采集器精确测算以下五个基础物理量（单位均为 `Bytes`）：
1. **$W_{\text{raw\_bytes}}$（原始写入累计字节数）**：本次负载运行期间，通过 VFS 拦截层进入受管工作树的全部 `write` / `pwrite` 及 `truncate`（扩展部分）操作的**逻辑载荷写入字节累计总和**（由统计计数器精确累计）；
2. **$S_{\text{worktree}}$（工作树净大小）**：负载结束时刻挂载点内可见受管工作树文件逻辑字节之和（含普通源码及若测试集含 `.git/` 时的工作树净尺寸，不含 `~/.epochfs` 旁路内部文件）；
3. **$S_{\text{cas}}$（CAS 对象库物理占用）**：旁路目录 `cas/blobs/` 在 `ext4` 上占用的真实磁盘块空间（按 `stat.st_blocks * 512` 汇总，反映实际物理区块开销）；
4. **$S_{\text{meta}}$（事务元数据物理占用）**：`meta.sqlite`、`meta.sqlite-wal`、`meta.sqlite-shm` 三者物理磁盘字节占用之和；
5. **$L_{\text{archived}}$（历史归档版本逻辑字节累计）**：SQLite `file_versions` / `epoch_entries` 表中记录的所有非敏感历史快照文件版本的逻辑文件大小之和（$\sum_{i} \text{ArchivedBlobLogicalBytes}_i$）。

基于上述五项基础测度量，严格定义四项空间效率公式：
- **静态工作树存储放大系数（Worktree Storage Amplification Factor）**：
  $$\text{SAF}_{\text{worktree}} = \frac{S_{\text{cas}} + S_{\text{meta}}}{S_{\text{worktree}}}, \qquad \text{SAF}_{\text{total}} = \frac{S_{\text{backing}} + S_{\text{cas}} + S_{\text{meta}}}{S_{\text{worktree}}}$$
  *（注：`SAF_worktree` 反映版本历史与索引的纯增量负担；`SAF_total` 反映包含 Loopback 底层活动工作副本 `backing/` 在内的系统总物理占地比例。）*
- **写放大系数（Write Amplification Factor, WAF）**：
  $$\text{WAF} = \frac{S_{\text{cas}} + S_{\text{meta}}}{W_{\text{raw\_bytes}}}$$
  *（专门刻画“应用每逻辑写入 1 字节，EpochFS 整文件 CAS 与 SQLite 元数据相应增加多少存储字节”，同时辅以 `/proc/<fuse_pid>/io` 中的 `write_bytes` 观测底层块设备物理写比值 $\text{WAF}_{\text{blkio}}$。）*
- **内容去重比（CAS Deduplication Ratio）**：
  $$\text{DedupRatio} = \frac{L_{\text{archived}}}{S_{\text{cas}}}$$

#### 2.4.2 区分“写放大边界”与“内容去重”的存储实验矩阵

为避免混淆“高频小改触发整文件拷贝写放大”与“内容复用触发去重收益”，设计以下四组独立负载：

| 负载 ID | 负载构成与操作序列 | 核心考察物理量与预期机理 | 关联 `[D]` 候选评估点 |
| :--- | :--- | :--- | :--- |
| **`ST-MICRO-EDIT`** | 预置 `20` 个 `1 MiB` 源码/数据文件；执行 `50` 轮循环，每轮对每个文件头部覆盖写入 **`128 B` 互异更新内容**（每轮间隔超过写突发合并窗口或显式 `close`，共 `1,000` 次独立提交版本；$W_{\text{raw\_bytes}} = 128,000\text{ B} \approx 125\text{ KiB}$） | **专门测量整文件 BLAKE3 CAS 的写放大上限**：因每次修改产生 `1,000` 个互异 BLAKE3 哈希，预期 $L_{\text{archived}} \approx 1,000\text{ MiB}$ 且 **$\text{DedupRatio} \approx 1.0\times$**，此时 $\text{WAF}$ 显著放大，客观揭示整文件 CAS 相比 `FastCDC` 块级存储的边界；同时对比开启写突发合并（Burst Coalescing）窗口时把高频连续保存折叠后的 $\text{WAF}$ 降幅 | 验证整文件 CAS + 写合并的真实代价边界 |
| **`ST-DEDUP-REVERT`** | 对 `20` 个 `1 MiB` 文件在 `5` 组固定历史内容快照间交替覆盖改写、回退还原 `50` 轮，并包含 `100` 份相同模板配置文件副本 | **专门测量内容寻址去重比**：大量相同版本命中已有 `BlobHash`，预期 $L_{\text{archived}} \gg S_{\text{cas}}$，实测验证 **$\text{DedupRatio} \gg 1.0\times$**（理论逼近状态基数压缩比）与零重复落盘 | 验证 BLAKE3 内容去重真实收益 |
| **`ST-DEDUP-FORK`** | 基于 `50 MiB` 基准代码库创建 `5` 个独立 `epoch fork` 分支工作区，各分支仅改写 `5%` 文件并各自演化 `20` 个 Epoch | 测量多分支共享只读 `cas/blobs/` 情况下的 `SAF_worktree` 与 `DedupRatio`，对比物理复制工作区（$5\times$ 全拷贝）的节省幅度 | 验证分支派生存储收敛性 |
| **`ST-CARGO-PROFILE`** | 在同一 Rust 项目上连续执行 `10` 次增量编译与 `cargo test` | 对比 `--filter-profile full`（全量归档 `target/` 增量产物）与 `--filter-profile build-bypass`（P1 规则过滤构建中间目录）下的 $S_{\text{cas}}$、$S_{\text{meta}}$ 与 $\text{WAF}$ 差异，并同步双组披露 | 验证 P1 `build-bypass` 减负效果与强制披露机制 |

---

### 2.5 维度五：故障注入、活动检查点与崩溃恢复完整性评测 `[R-赛题硬要求][D-候选设计][H-待验证假设]`

#### 2.5.1 故障注入方法 `[D-候选设计]`

| 候选注入模式 `[D-候选设计]` | 机制说明 | 横向对比与选择依据 | 前提与回退触发条件 |
| :--- | :--- | :--- | :--- |
| **混合注入策略（确定性阶段注入点 + 随机异步 `SIGKILL`）** | 1. 在专门测试特性标志（仅评测/测试构建启用 `EPOCH_FAULT_POINT` 环境变量）下，在 CAS `staging -> blobs` 重命名前、SQLite WAL 提交前、`restore` 阶段写盘中途设定确定性中断触发 `std::process::abort()` / `SIGKILL` 模拟；<br>2. 辅以独立外部守护监控线程，在未插入任何调试钩子的标准 Release 编译二进制运行重载期间按均匀随机延迟发送真实 `SIGKILL`。 | **选择依据**：纯随机 `kill -9` 难以稳定命中微秒级 `rename` 与两阶段恢复窗口；混合模式既能 100% 复现极端边界窗口（如 `FI-03`/`FI-05`），又通过无钩子 Release 二进制验证真实并发异步崩溃场景。 | 严禁在正式发布路径默认启用调试钩子；确定性注入钩子必须严格隔离在 Cargo `feature = "fault-injection"` 下。若受限构建禁用该特性，则增大随机 `SIGKILL` 样本数至每场景 30 次以保证统计命中。 |

#### 2.5.2 故障注入矩阵与不变量验证断言

| 注入编号 | 故障点与注入方式 | 恢复后验证步骤与强制不变量（Invariants） |
| :--- | :--- | :--- |
| **`FI-01`** | **客户端进程 `SIGKILL`**：智能体或 `cargo` 进程正在向工作区写入新文件尚未 `close`/`fsync`，且工作区同时存在编辑器的 `.file.swp` 及编译器临时文件 `rustc_tmp_99.o`，对其子进程树发送 `SIGKILL` | 1. 重启后工作区内由客户端创建的已写入部分及 `rustc_tmp_99.o`、`.file.swp` 按挂载点持久化契约**100% 保留（`UserTempFileSurvivalRate = 100%`）**；<br>2. `meta.sqlite` 无损坏锁死，后续写入正常 |
| **`FI-02`** | **CAS 暂存区落盘中途 `SIGKILL`**：`EpochFS` FUSE 守护进程已向 `cas/staging/<uuid>.part` 写入半截字节但尚未完成 `fsync` 与 `rename` 至 `cas/blobs/` 时遭遇 `SIGKILL` | 1. 重启挂载执行崩溃恢复清扫；<br>2. 仅限 `cas/staging/` 内未关联任何已提交 `EpochID` 的孤立 `.part` 文件被清扫（`StagingCleanupRate = 100%` 且 `N_remaining_cas_staging = 0`）；<br>3. **`DanglingRefCount = 0`**，工作区原有文件及用户临时文件不受任何影响 |
| **`FI-03`** | **SQLite WAL 事务提交边缘 `SIGKILL`**：新对象已入库 `cas/blobs/`，但在 `meta.sqlite` 事务 `COMMIT` 完成前夕向守护进程注入 `SIGKILL` | 1. SQLite WAL 自动回滚未提交事务，已提交历史 `EpochID` 状态完好无损（**`RPO = 0`**）；<br>2. 无悬空版本记录指向不存在的 `BlobHash`；此前写入工作树的内容在重启自检中被一致纳入或可回溯 |
| **`FI-04`** | **活动进程期间 `checkpoint` 截点与恢复并发（关联 `[HV-04]`）**：后台进程持打开写句柄持续 `write` 而不 `close`，期间触发 `epoch checkpoint create C_ACT`；紧接着再触发 `epoch restore C_ACT` 测试句柄排空/代际隔离 | 1. 截点 $T_{\text{cut}}$ 前已成功返回的 `close`/`fsync` 与目录变更 100% 收录于 `C_ACT`，树结构与 CAS 哈希自洽；<br>2. 原活动写句柄在 `restore` 后无法将过期脏页静默写回覆盖新恢复状态（返回预期错误码如 `ESTALE`/`EIO` 或按代际隔离）；<br>3. 测量并记录排空等待时延（`[HV-04]` 实测数据） |
| **`FI-05`** | **`epoch restore` 物化写入中途 `SIGKILL`**：预检通过且已生成 `locks/restore_intent.json` 与 `PreRestoreAutoBackup`，在批量回写工作树覆盖至第 50% 文件时注入 `SIGKILL` | 1. 重启重挂载后，系统明确检测到 `locks/restore_intent.json` 未完成标记，**严禁静默装作正常挂载**；<br>2. 测试路径 A 执行 `epoch restore --abort-unfinished` 后，工作区精确回退至恢复前状态；<br>3. 测试路径 B 执行 `epoch restore --resume-unfinished` 后，工作区幂等完成至目标参考版本，且本地敏感文件（如 `.env`）始终完好 |
| **`FI-06`** | **磁盘空间耗尽（`ENOSPC`）与预检拒绝**：在受限容量 loop `ext4`（或模拟剩余空间不足）上尝试执行大文件写入及 `epoch restore` | 1. `epoch restore` 预检失败时工作区**保持恢复前原状（Zero-Mutation）**并返回明确错误码；<br>2. 写入 `ENOSPC` 后不破坏既有 `meta.sqlite` 与历史检查点，清理空间后可正常继续操作 |
| **`FI-07`** | **活跃 `.git/*.lock` 并发恢复拒止**：模拟 `git commit`/`git rebase` 持有 `.git/index.lock` 期间调用 `epoch restore` | 1. 系统精准检测到 `.git/*.lock` 或活跃 Git 写进程，立即拒绝恢复并返回非零退出码及 `E_GIT_LOCK_ACTIVE`；<br>2. 仓库 `.git/` 结构全程通过 `git fsck --full --strict` |

#### 2.5.3 恢复定量指标与不变量公式

- **恢复时间目标（RTO）**：从守护进程重启或执行恢复命令开始，至工作区重新变为可读写一致态并完成自检的墙钟耗时（`rto_ms`）。
- **已承诺恢复点目标（RPO）**：$\text{RPO}_{\text{committed}} = N_{\text{lost\_committed\_epochs}}$（必须严格为 `0`）。
- **CAS 悬空引用数（Dangling Reference Count）**：遍历 `meta.sqlite` 中全部 `EpochID` 与 `file_versions` 引用 `BlobHash`，检查对应 `cas/blobs/<2>/<2>/<hash>` 是否存在且重算 `BLAKE3` 摘要一致，失败总数记为 `DanglingRefCount`（**必须严格为 `0`**）。
- **内部暂存区清扫率（Staging Cleanup Rate）**（完整处理无注入场景的边界除法）：
  - 当实验主动注入或触发残留内部暂存对象数 $N_{\text{injected\_orphan\_staging}} > 0$ 时（如 `FI-02`）：
    $$\text{StagingCleanupRate} = \frac{N_{\text{cleaned\_orphan\_staging}}}{N_{\text{injected\_orphan\_staging}}} \times 100\% \quad (\text{目标} = 100\%)$$
  - 当故障点未产生/未注入内部暂存碎片 $N_{\text{injected\_orphan\_staging}} = 0$ 时（如 `FI-01`、`FI-06`），强制校验不变量：
    $$N_{\text{remaining\_cas\_staging}} = 0$$
- **用户工作区临时文件零误删率（User Temp File Survival Rate）**：
  $$\text{UserTempFileSurvivalRate} = \frac{N_{\text{user\_tmp\_survived}}}{N_{\text{user\_tmp\_present}}} \times 100\% \quad (\text{目标必须严格为 } 100\%)$$

```mermaid
flowchart TD
    INJ["注入故障: SIGKILL 或 ENOSPC 或 .git/*.lock"] --> RESTART["重启守护进程并挂载"]
    RESTART --> CHECK_INTENT{"存在 locks/restore_intent.json ?"}
    CHECK_INTENT -->|"是"| FORCE_REC["阻断常规写并强制选择 --abort-unfinished 或 --resume-unfinished"]
    CHECK_INTENT -->|"否"| CLEAN_STG["扫描 cas/staging/ 并仅清理内部未提交 .part"]

    FORCE_REC --> CLEAN_STG
    CLEAN_STG --> WAL_REC["SQLite WAL 自动重放并校验最新 Epoch"]
    WAL_REC --> VERIFY_DB["全局一致性审计校验"]

    subgraph SG_INV["维度五必检五大不变量"]
        VERIFY_DB --> INV1["RPO = 0: 已提交检查点零丢失"]
        VERIFY_DB --> INV2["DanglingRefCount = 0: 全部 BLAKE3 引用完整"]
        VERIFY_DB --> INV3["N_remaining_cas_staging = 0: 内部暂存彻底清扫"]
        VERIFY_DB --> INV4["UserTempFileSurvivalRate = 100%: 工作区用户临时文件零误删"]
        VERIFY_DB --> INV5["SensitiveFileSurvivalRate = 100%: 本地敏感凭据不被清空"]
    end
```

---

### 2.6 维度六：文件规模、并发会话与历史深度扩展性评测 `[R-赛题硬要求][D-候选设计]`

通过三组控制变量梯度实验绘制系统扩展斜率曲线（重点考察索引结构 `[D-候选设计]` 随规模扩大的延迟退化情况）：

| 扩展梯度维度 | 控制变量阶梯 | 其余固定基线 | 重点测量指标（P50 / P95 / P99） | `[D]` 候选索引对比与退化触发阈值 |
| :--- | :--- | :--- | :--- | :--- |
| **工作树文件规模梯度** | `1,000` -> `10,000` -> `50,000` 个文件（混合目录深度 3~6 层） | 2 会话、100 Epoch | `epoch mount` 启动时间、`epoch checkpoint create`、冷/暖目录全树 `stat` 耗时、`epoch fork` 挂载启动延迟 | **候选设计对比**：`Loopback` 按需懒索引 + `epoch fork` 硬链/FUSE 视图代理 vs 启动期全树扫描哈希。若 `50k` 文件下 `fork` 或 `checkpoint` 超过开发者交互体验可接受上限（待实测标定），即验证按脏路径追踪列表（Dirty-Set）增量构建快照，避免全树重扫描。 |
| **并发主体数梯度** | `1` -> `2` -> `4` 并发独立会话同时读写交错目录树 | `10,000` 文件、持续 120s 并发 | 系统整体 IOPS 聚合吞吐、锁竞争等待耗时（SQLite WAL 写锁队列深度）、归因准确率与 `UNKNOWN_SESSION` 率 | **候选设计对比**：异步批处理写事务 + 读路径无锁只读快照池 vs 每次 VFS 写同步阻塞持有全局排他锁。并发升级若触发 `SQLITE_BUSY` 重试飙升，启用写合并缓冲池缩短 WAL 持锁时间。 |
| **历史纪元深度梯度** | `100` -> `1,000` -> `10,000` 个历史 Epoch（累计百万级审计事件条） | `5,000` 文件、2 会话 | `epoch history --limit 50`、`epoch diff E#100 E#9999`、`epoch restore E#500`、`epoch knowledge query`、文件体积 `meta.sqlite` 增长率 | **候选设计对比**：SQLite 复合覆盖索引 `(path, lamport_seq DESC)` + 检查点区间树物化索引 vs 线性回放所有历史记录。若 `10,000` Epoch 下 `history`/`diff` P95 出现明显超线性退化，触发周期性物化基线快照索引优化。 |

---

### 2.7 统一原始数据落盘规范与 Schema 定义 `[R-赛题硬要求]`

全部实验的原始数据统一落盘于实验产出根目录 `artifacts/eval/<eval_run_id>/`（**绝不混入代码仓库 `docs/` 目录**），目录结构如下：
- `artifacts/eval/<eval_run_id>/env_manifest.toml`（第 1.1 节软硬件锁定位与版本清单）
- `artifacts/eval/<eval_run_id>/trials_raw.jsonl`（每轮次一条 `EvalTrialRecord` 记录，含预热轮次 `is_warmup=true` 与 `bare_ext4` / `epochfs` 对照记录）
- `artifacts/eval/<eval_run_id>/attribution_matrix.json`（维度二混淆矩阵原始计数与类级/全局统计记录 `AttributionMatrixRecord`）
- `artifacts/eval/<eval_run_id>/fault_injection.jsonl`（维度五每次故障注入详细结果 `FaultInjectionRecord`）
- `artifacts/eval/<eval_run_id>/summary_metrics.csv`（由原始 JSONL 聚合生成的均值、中位数、标准差、极差与开销比汇总表）
- `artifacts/eval/<eval_run_id>/figures/`（由 `scripts/plot_benchmarks.py` 自动绘制的输出图表）

**核心数据结构契约（Rust 序列化定义）**：

```rust
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TrialOutcome {
    Pass,
    Fail,
    DeclaredOutOfScope,
    BlockedByEnv,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalTrialRecord {
    pub eval_run_id: String,
    pub dimension: String,                // "D1_COMPAT" | "D3_PERF" | "D4_STORAGE" | "D6_SCALE"
    pub benchmark_id: String,             // e.g. "MB-MACRO-CARGO", "ST-MICRO-EDIT", "CMP-SEC-RESTORE-PRESERVE"
    pub system_mode: String,              // "bare_ext4" | "epochfs_full" | "epochfs_build_bypass"
    pub filter_profile: String,           // "none" (bare_ext4) | "full" | "build-bypass"
    pub sensitive_rules_version: String,  // e.g. "v1.0"
    pub trial_index: u32,                 // 0 表示预热轮次，1..=N 表示正式轮次
    pub is_warmup: bool,                  // true 时聚合统计必须剔除，仅用于审计透明性
    pub cache_mode: String,               // "cold_fadvise" | "warm_steady" | "cold_drop_caches"
    pub random_seed: u64,
    pub wall_time_ms: f64,
    pub latency_p50_us: Option<f64>,
    pub latency_p95_us: Option<f64>,
    pub latency_p99_us: Option<f64>,
    pub throughput_ops_or_mibs: Option<f64>,
    // 维度四与空间/写放大计算必需原始字节字段（bare_ext4 组记录 worktree 与 raw_written_bytes，CAS/Meta 为 None）
    pub raw_written_bytes: Option<u64>,       // W_raw_bytes: 原始写入累计字节数
    pub archived_logical_bytes: Option<u64>,  // L_archived: 归档版本逻辑字节累计
    pub worktree_net_bytes: Option<u64>,      // S_worktree: 工作树净大小
    pub cas_bytes: Option<u64>,               // S_cas: cas/blobs 物理占用
    pub meta_sqlite_bytes: Option<u64>,       // S_meta: meta.sqlite* 物理占用
    pub backing_bytes: Option<u64>,           // S_backing: backing/ 底层目录占用
    pub outcome: TrialOutcome,
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClassMetrics {
    pub tp: u64,
    pub fn_count: u64,
    pub fp: u64,
    pub tn: u64,
    pub fpr_c: f64, // fp / (fp + tn), strictly without TP in denominator
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttributionMatrixRecord {
    pub eval_run_id: String,
    pub privilege_mode: String,           // "normal_ebpf_cgroup" | "unprivileged_fallback"
    pub gt_total_events: u64,             // |G|
    pub tp_total: u64,
    pub fn_missing: u64,
    pub fn_unknown_session: u64,          // 严禁剔除，全额计入 fn_total 与 fnr
    pub fn_misattributed: u64,
    pub fn_total: u64,                    // fn_missing + fn_unknown_session + fn_misattributed
    pub spurious_total: u64,              // |S_spurious|
    pub per_class: BTreeMap<String, ClassMetrics>,
    pub accuracy_global: f64,
    pub recall_global: f64,
    pub fnr_global: f64,                  // fn_total / (tp_total + fn_total)
    pub unknown_rate: f64,                // fn_unknown_session / gt_total
    pub fpr_macro: f64,                   // (1/|C|) * sum(fpr_c)
    pub fpr_micro: f64,                   // sum(fp_c) / sum(fp_c + tn_c)
    pub precision_named: f64,
    pub fdr_named: f64,                   // 1.0 - precision_named
    pub spurious_rate: f64,               // spurious_total / gt_total
    pub joint_principal_tool_accuracy: f64,
    pub six_element_schema_valid_rate: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultInjectionRecord {
    pub eval_run_id: String,
    pub fault_id: String,                 // "FI-01" .. "FI-07"
    pub injection_mode: String,           // "deterministic_hook" | "random_sigkill_release"
    pub repeat_idx: u32,
    pub rto_ms: f64,
    pub lost_committed_epochs: u64,       // 必须为 0 (RPO = 0)
    pub dangling_ref_count: u64,          // 必须为 0
    pub injected_orphan_staging: u64,
    pub cleaned_orphan_staging: u64,
    pub remaining_cas_staging: u64,       // 当 injected == 0 时断言本项 == 0
    pub user_temp_files_present: u64,
    pub user_temp_files_survived: u64,    // 必须等于 user_temp_files_present
    pub sensitive_files_preserved: bool,  // 本地敏感凭据完好无损
    pub restore_intent_handled: bool,     // locks/restore_intent.json 恢复协议是否生效
    pub outcome: TrialOutcome,
}
```

**`trials_raw.jsonl` 与 `summary_metrics.csv` 合规样例（示例数据结构，字段取值以 M4 实测输出填充）**：
```json
{"eval_run_id":"eval-20261206-r1","dimension":"D4_STORAGE","benchmark_id":"ST-MICRO-EDIT","system_mode":"epochfs_full","filter_profile":"full","sensitive_rules_version":"v1.0","trial_index":1,"is_warmup":false,"cache_mode":"warm_steady","random_seed":20261118,"wall_time_ms":0.0,"latency_p50_us":null,"latency_p95_us":null,"latency_p99_us":null,"throughput_ops_or_mibs":null,"raw_written_bytes":128000,"archived_logical_bytes":1048576000,"worktree_net_bytes":20971520,"cas_bytes":0,"meta_sqlite_bytes":0,"backing_bytes":20971520,"outcome":"pass","notes":"示例格式占位记录，实际数值于 M4 实测回填"}
```
*（注：上述样例中的 `0.0` / `0` 仅展示类型与序列化格式，非真实评测结论。）*

---

## 3. 自动化构建、测试、评测与端到端演示脚本规划 `[R-赛题硬要求]`

### 3.1 Cargo Workspace 构建与自动化测试矩阵

依据全局模块规划，`EpochFS` 代码库采用四模块 Cargo Workspace 布局，所有构建与测试目标对应关系如下：

| Planned Crate | 优先级 | 职责范围 | 自动化测试覆盖重点 |
| :--- | :--- | :--- | :--- |
| **`crates/epoch-core`** | `[P0]` | CAS 对象库（`cas/blobs/`、`cas/staging/`）、SQLite WAL 状态机、并发策略引擎、`ReadSet` 与知识失效、敏感文件过滤规则与恢复清扫器 | 全部状态机单测、事务原子性与崩溃清扫模拟单测、BLAKE3 与索引查询边界单测、敏感文件匹配单测（不依赖 `/dev/fuse` 即可运行） |
| **`crates/epoch-fuse`** | `[P0]` | 基于 `fuser` 的 Linux Loopback-Backed FUSE 拦截层、活动句柄代际管理与 `checkpoint` 截点栅栏 | 挂载/卸载生命周期测试、POSIX 子集集成测试、同文件并发写/重命名冲突状态机测试、活动写入期间截点测试 |
| **`crates/epoch-ebpf`** | `[P0-可选增强]` | 基于 `aya` CO-RE 的内核进程谱系追踪与降级适配检测 | 特性开关 `--features ebpf-aya` 独立编译验证；无 `CAP_BPF` 环境下的平滑降级不崩溃测试 |
| **`crates/epoch-cli`** | `[P0]` | CLI 子命令入口（`mount`, `run`, `history`, `diff`, `checkpoint`, `restore`, `fork`, `knowledge`, `audit` 以及 `[P1]` `gc`）与 JSON/表格输出 | CLI 参数解析、退出码契约（如 `E_GIT_LOCK_ACTIVE`）、`restore_intent.json` 交互恢复与端到端集成测试 |

*（注：P2 架构预留模块 `crates/epoch-winfsp`、`crates/epoch-etw` 仅保留在设计文档接口抽象层面，不纳入 `2026-12-11` 前的 Workspace 编译与评测范围。）*

### 3.2 标准化自动化交付脚本清单

在最终提交仓库中，规划建立以下 7 个标准化入口脚本，保证评审专家在干净 WSL2 Ubuntu 环境下可一键构建、验证、压测与绘图复现：

| 脚本路径 | 角色定位 | 输入参数与关键行为 | 预期产物与退出码契约 |
| :--- | :--- | :--- | :--- |
| **`scripts/check_env.sh`** | 运行环境与 `ext4` 合法性预检 | 传入目标工作目录与旁路存储路径；检查 `ext4` 文件系统魔数（硬拒 `/mnt/c` 9P）、`/dev/fuse` 可用性、Rust/Git/Python/SQLite/pytest 工具链及权限特征（`cgroup v2` 与 `CAP_BPF` 探针） | 通过返回 `0` 并生成 `env_manifest.toml`；任何路径命中 9P/DrvFs 或缺失依赖返回非零退出码并给出修复提示 |
| **`scripts/build.sh`** | **一键构建脚本** | 接受 `--release`（默认）或 `--debug` 与 `--with-ebpf`（可选）；先调用 `check_env.sh` 探测 `libfuse3-dev` 与内核头文件，再编译 `crates/epoch-core`、`crates/epoch-fuse`、`crates/epoch-cli`；若启用 `--with-ebpf` 则探测 `aya`/`bpf-linker`，不可用时自动降级跳过并告警但不阻断 P0 主体构建 | 产物输出至 `target/release/epoch`；全部 P0 二进制就绪返回 `0` |
| **`scripts/test_all.sh`** | 全量单元与集成回归测试脚本 | 依次执行 `cargo test --workspace`、维度一兼容性测试（含 Git `commit/switch/reset/rebase` + `git fsck`）、敏感文件四项边界测试（`CMP-SEC-*`）及无特权降级归因测试 | 输出 JUnit/JSON 测试报告；任意断言失败立即返回非零退出码 |
| **`scripts/fault_inject.sh`** | 故障注入自动化验收脚本 | 编制测试二进制（含 `fault-injection` 确定性钩子）及标准 Release 二进制，自动运行 `FI-01 ~ FI-07` 全矩阵，检验 `RPO=0`、零悬空对象、`cas/staging/` 清扫、`UserTempFileSurvivalRate=100%` 与 `restore_intent.json` 两阶段续/撤恢复 | 输出 `fault_injection.jsonl`；任一不变量违背即失败退出 |
| **`scripts/run_benchmarks.sh`** | **六维量化基准执行与聚合脚本** | 参数 `--repeats 5`（默认 5，$\ge 3$）、`--profile full\|build-bypass`（默认同时调度并列对比）；严格按 1 预热 + $N$ 正式轮次调度 `bare_ext4` 与 `EpochFS` 六维负载，汇总计算均值/中位数/标准差/极差与 `FPR_macro`/`FNR`/`WAF`/`SAF` | 生成 `trials_raw.jsonl`、`attribution_matrix.json` 与 `summary_metrics.csv`，随后自动调用 `plot_benchmarks.py` |
| **`scripts/plot_benchmarks.py`** | **实验图表自动汇总脚本** | 读取指定 `artifacts/eval/<eval_run_id>/` 下的 `summary_metrics.csv`、`trials_raw.jsonl` 与 `attribution_matrix.json`，使用 Matplotlib 生成可嵌入技术报告的高清矢量/位图：1）微/宏基准与裸 `ext4` 对比误差棒图；2）多主体归因混淆矩阵热力图与 `UNKNOWN_SESSION` 占比柱图；3）存储 `WAF`/`SAF`/`DedupRatio` 分层柱图；4）1k~50k 与 10k Epoch 扩展性分位数延迟折线图 | 输出 PNG/SVG 图表至 `artifacts/eval/<eval_run_id>/figures/`，校验图表数据列完整性后返回 `0` |
| **`scripts/demo_e2e.sh`** | 端到端场景 `S1 ~ S4` 一键可复现演示脚本 | 创建临时 `ext4` 隔离目录、初始化仓库、挂起 `EpochFS` 守护进程，按步骤编排执行场景 `S1 ~ S4` 全部动作并打印关键命令与结构化审计输出 | 完整展示 8 项核心任务闭环动作并自动清理临时挂载点，返回 `0` |

### 3.3 端到端场景 `S1 ~ S4` 自动化演示编排 (`scripts/demo_e2e.sh`)

为支持答辩现场或评审容器内的无人值守一键验证，`scripts/demo_e2e.sh` 严格围绕需求规格书定义的 4 个核心端到端场景编排演示流程：

1. **演示段 `S1`：开发者与双智能体并发修改及工具链归因**
   - 脚本初始化受控仓库（含 `.env` 敏感占位文件、Rust 与 Python 混合工程）并挂载 `EpochFS`；
   - 分别通过 `epoch run --principal user:dev:s0 --role user`、`epoch run --principal agent:antigravity:ag01 --role agent`、`epoch run --principal agent:codex:cx01 --role agent` 并发执行配置编辑 + `git status`、源码修改 + `pytest`、读取校验 + `cargo check`；同时混入一个无会话信标的旁路探测进程验证 `UNKNOWN_SESSION` 如实记录；
   - 运行 `epoch audit --json` 展示六要素完整记录及至少 3 种以上子进程工具（`git`、`pytest`、`cargo`/`rustc`）的准确分离。
2. **演示段 `S2`：同文件并发写冲突、可解释处理与检查点恢复（含敏感文件保护）**
   - 在基线版本 `V1` 上模拟 `Agent-A` 写入 `V2` 与 `Agent-B` 基于过期 `V1` 基线并发修改同一文件；展示按策略（如 `shadow-diverge` 或 `strict-cas`）的可解释处理结果与冲突审计条目；
   - 运行 `epoch diff` 对比变更，修改本地 `.env` 后执行 `epoch restore` 回退至 `V1`；验证源码回退成功、**本地 `.env` 保留不被覆盖且终端显示明确提示**、且历史 `V2` 与冲突记录在 `epoch history` 中仍可追溯。
3. **演示段 `S3`：活动进程期间检查点、故障注入崩溃恢复与独立工作区派生**
   - 启动持续改写及周期输出日志的后台子进程；运行期间创建检查点 `epoch checkpoint create C1`；
   - 随后向 `EpochFS` 守护进程注入 `SIGKILL`（同时确认用户工作区存在工具临时文件 `work_tmp.part` 与内部 `cas/staging/` 残余碎片）；
   - 重新挂载触发崩溃恢复：展示仅清扫内部 `cas/staging/` 碎片而保留 `work_tmp.part`，执行 `epoch fork ckpt/C1 --mountpoint <ws_branch>` 验证跳过明文 `.env` 复制并输出告警，最后在 `<ws_branch>` 中运行 `cargo test` 验证隔离工作区可正常构建完成。
4. **演示段 `S4`：读取依赖绑定知识过期失效与 Git 变基共存**
   - 模拟 `Agent-A` 读取 `{f1@h1, f2@h2}` 后调用 `epoch knowledge record` 绑定测试结论；
   - 执行 `git commit` 与 `git rebase` 使 `f2` 变为 `h2'`；
   - 调用 `epoch knowledge query` 验证系统自动将该结论标记为 `STALE` 并指向变更版本差异；同时执行 `git fsck --full --strict` 验证 `.git/` 全程完整无损。

---

## 4. `2026-11-17` 至 `2026-12-11` 全周期执行作战表、风险台账与止损裁剪线 `[C-已确认约束][H-待验证假设]`

### 4.1 `M0 ~ M5` 统一排期、双人 `65:35` 职责分工与阶段门禁表

全周期时间预算统一锁定为 **2026-11-17 至 2026-12-11（含首尾共 25 个自然日）**，其中自本轮双人协同重规划起算的研发与交付窗口为 **2026-11-19 至 2026-12-11（含首尾共 23 个自然日）**，将本阶段文档工作与后续编码、可行性门禁、测试评测及封板交付纳入同一时间轴，绝不重复计算工期。双人可投入有效工时比例按 **`65%（成员 A `@TlTlsky`） : 35%（成员 B `@partner-b`，`M1` 开机前替换为真实写权限账号）`** 作为排期基准假设 `[H]`，各阶段预计人时、独立交付物与门禁如下（详尽文件归区与交接契约 `H-01 ~ H-04` 见 `docs/05_TEAM_AND_GITHUB_WORKFLOW.md`）：

| 阶段编号 | 日期区间（天数）与预计工时 `[H]` | 核心任务与双人独立交付物（A ~65% / B ~35%） | 对应赛题任务 / 场景 | 阶段退出门禁（Exit Gate） |
| :--- | :--- | :--- | :--- | :--- |
| **`M0`** | `2026-11-17` — `2026-11-18`（2 天）<br>规划冻结基线 | **需求确认与总体详细设计冻结**：完成 `README.md`、`docs/00` ~ `docs/05`、`AGENTS.md` 与 `.github/` 治理底座定稿及跨分册口径对齐 | 全局规划（纯 `eng_doc` 交付） | **`G0`**：通过 L1/L2 文档静态、Mermaid 与三态门禁沙箱审查，设计口径锁定 |
| **`M1`** | `2026-11-19` — `2026-11-22`（4 天）<br>A: `24~30 h` / B: `13~16 h` | **首周早期可行性门禁、脚手架与 GitHub 协同验收**：<br>• **成员 A**：搭建 Cargo Workspace 契约骨架与 `crates/epoch-fuse` 最小 Loopback 挂载；**主牵头 `[HV-01]`**；完成 A 独占区直推与契约 PR 互审<br>• **成员 B**：不等待 FUSE 完工，**独立牵头 `[HV-02]`**（构建 `epoch run` 会话信标、普通用户 `/proc/<pid>` 与 `cgroup v2` 委派探测及降级归因原型），并率先搭建无系统依赖的**裸 `ext4` 基线框架与交叉读写 Ground-Truth 发生器**；完成真实写权限账号替换及真实 GitHub 直推/契约 PR 互审演练验收 | 前置可行性基座与基线框架（决定技术路线） | **`G1`**：`Antigravity`/受控智能体与 `git`/`cargo`/`pytest` 在挂载点跑通；`[HV-02]` 双权限实测与降级归因达标；留存真实 GitHub `push -> PR -> main` 绿灯验收记录 |
| **`M2`** | `2026-11-23` — `2026-12-01`（9 天）<br>A: `54~66 h` / B: `29~36 h` | **P0 核心功能闭环研发与跨模块联调**：<br>• **成员 A**：`crates/epoch-core` 存储/WAL/并发/恢复主干（含 `H-02` `COMMIT` 前同步知识失效、`cas/staging/` 清扫、`restore_intent.json`）与 `crates/epoch-fuse`（写突发合并、排空栅栏、`mount_gen`、`.git/*.lock`、`H-01` 实读定版）及写路径 CLI；**随存储恢复功能同步交付 `EPOCH_FAULT_POINT` 确定性故障注入钩子与恢复断言日志**<br>• **成员 B**：`crates/epoch-core` 中 **`ReadSet` 去噪记录器、`KnowledgeArtifact` 反向依赖失效引擎与敏感文件分类器**；查询/启动 CLI 与可选 `epoch-ebpf`；接入 `EPOCH_FAULT_POINT` 与六维评测复核脚本；**并与 A 基于共享标准夹具完成真实 FUSE 挂载联调**（贯通 `H-01 ~ H-04` 与反例 N1/N2） | 任务 1~7 全部 P0 核心能力 | **`G2`**：`cargo test --workspace` 全部通过；共享夹具在真实 FUSE 挂载上贯通 `ReadSet -> 变更 -> 失效` 与故障恢复不变量验证 |
| **`M3`** | `2026-12-02` — `2026-12-04`（3 天）<br>A: `18~22 h` / B: `10~12 h` | **端到端联调与 `12-04` 核心/CLI 功能冻结**：<br>• **成员 A**：主导 `S2`/`S3` 联调与 `[P1]` `build-bypass` / `epoch gc` 择优评估及修复<br>• **成员 B**：主导 `S1`/`S4` 联调、`scripts/demo_e2e.sh` 与六维脚本全流程试跑；**`12-04 24:00` 严格冻结 `crates/*` 核心与 CLI 接口签名**，评审 `viewer/`（`[P1-Stretch]`）启动条件 | 场景 `S1 ~ S4` 与核心/CLI 冻结 | **`G3`**：`S1 ~ S4` 自动化脚本连续通过；**`2026-12-04 24:00` 冻结 `crates/*` 核心实现与全部 CLI 接口签名** |
| **`M4`** | `2026-12-05` — `2026-12-08`（4 天）<br>A: `24~28 h` / B: `13~16 h` | **六维量化评测、复现演练与受控显示层例外窗**：<br>• **成员 B**：运行 `scripts/run_benchmarks.sh`（裸 `ext4` $\ge 3$ 次推荐 5 次重复）、交叉读写 Ground Truth、`FI-01~07` 注入与梯度实验（关闭 `[HV-03]`/`[HV-04]`）并生成 `figures/`；仅当 `G3` 全通过、脚本已完整试跑且 B 有富余独立工时，于 **`12-05 ~ 12-07`** 启动 **`[P1-Stretch]` `viewer/`**（仅消费 `epoch history --json`、`epoch knowledge list` 与 `epoch audit --export` 导出文件，不读内部 SQLite 表，不含 `epoch diff`）<br>• **成员 A**：修复 `M4` 暴露的稳定性 Bug（禁加核心新功能） | 任务 8 全面实机定量评测与可选 `[P1-Stretch]` 视图 | **`G4`**：产出完整 `trials_raw.jsonl`、`attribution_matrix.json`、`fault_injection.jsonl`、`summary_metrics.csv` 及可视化图表，纯净环境复现脚本跑通 |
| **`M5`** | `2026-12-09` — `2026-12-11`（3 天）<br>A: `16~20 h` / B: `9~11 h` | **交付整理与正式提交**：A 与 B 协同按 `[OQ-01]` 最终核对打包清单，编写实测评测数据报告章节、录制高清演示录屏并验证一键脚本复现包，于 **2026-12-11** 截止前正式提交（`viewer/` 裁剪与否均不挤占本阶段） | 竞赛最终交付封板 | **`G5`**：源码仓库 + 一键脚本 + 技术报告 + 演示录屏四件套检验无误提交 |

```mermaid
flowchart LR
    M0["M0: 设计冻结 (11-17 ~ 11-18)"] --> M1["M1: 脚手架与 HV-01/HV-02/GitHub验收 (11-19 ~ 11-22)"]
    M1 --> G1{"G1 门禁是否通过?"}
    G1 -->|"通过"| M2["M2: 65:35 并行研发与 FUSE 联调 (11-23 ~ 12-01)"]
    G1 -->|"权限或宿主代理受阻"| CUT1["触发一级止损: 切换受控 CLI 主路径或保底归因"]
    CUT1 --> M2
    M2 --> M3["M3: S1~S4 联调与 12-04 核心CLI冻结 (12-02 ~ 12-04)"]
    M3 --> G3{"12-04 进度与门禁评估"}
    G3 -->|"核心全通且试跑就绪"| P1_IN["核心CLI冻结; B按需启 P1-Stretch viewer (12-05~12-07)"]
    G3 -->|"存在延期或试跑未毕"| CUT2["触发二级止损: 砍掉 P1 优化与 P1-Stretch viewer"]
    P1_IN --> M4["M4: 六维评测与 HV-03/04 实测 (12-05 ~ 12-08)"]
    CUT2 --> M4
    M4 --> M5["M5: 报告整合与 12-11 封板提交 (12-09 ~ 12-11)"]
```

### 4.2 早期可行性门禁与不确定性追踪闭环（`[HV-01]` ~ `[HV-04]`、`[OQ-01]`）

以下高风险不确定性条目全部明确假设边界、实操验证节点与可退回安全垫，严禁以口头乐观估计替代验证：

| 台账编号 | 待验证假设与默认前提 | 验证时间节点 | 具体实操验证动作 | 失败判据与降级切换对策 |
| :--- | :--- | :--- | :--- | :--- |
| **`[HV-01]`** | **首周第 1 门禁**：`Antigravity` 在目标 WSL2 Ubuntu 挂载工作区内的实际运行进程形态、子进程调用链能否完整落入 FUSE 挂载点归因链，以及挂载后能否稳定完成 Git 与 `cargo`/`pytest` 基础工作流 | **`M1`（11月19日 — 11月20日）** | 在最小 Loopback FUSE 挂载目录内直接启动 `Antigravity` 与 `Codex CLI` 执行一次文件创建、代码改写与 `git status` / `cargo check` / `pytest`，打印进入 FUSE 层的请求 `pid`/`ppid` 与环境变量继承状态 | **降级对策**：若观测到 IDE 远端后端守护进程（如共享复用 daemon）导致同一会话进程跨越不同终端或剥离环境变量信标，立即以 **`epoch run` 显式包裹启动 CLI 智能体会话作为受控主验收路径** 推进 P0 开发，并在最终评测报告如实披露远程 IDE 代理进程的归因覆盖边界。 |
| **`[HV-02]`** | **首周第 2 门禁**：在目标验收权限（普通用户无 `root` / 无 `CAP_BPF`）下，启动器会话信标、`/proc/<pid>` 读取及 `cgroup v2` 用户态委派可写性的真实可用性与子进程继承稳定性 | **`M1`（11月21日 — 11月22日）** | 在非特权普通用户下分别测试 `cgroup.procs` 子树创建权限、`/proc/<pid>/stat` 与 `/proc/<pid>/environ` 可读性，及并发拉起短命 `sh -c "rustc ..."` 测试进程树回溯漏采率 | **降级对策与验收底线**：若目标沙盒禁止 `CAP_BPF` 与 `cgroup v2` 委派，平滑关闭 `crates/epoch-ebpf` 并退回至“环境变量/FD 会话信标 + 同步 FUSE 请求阻塞期 `/proc` 父子链回溯”保底模式；**降级模式仍须独立跑通“用户 + 2 智能体/会话 + >=2 工具”的受控归因基准**，所有漏采事件如实记入 `UNKNOWN_SESSION` 并计入 `FNR` 统计，严禁剔除数据。 |
| **`[HV-03]`** | **性能与存储区间验证**：选定 Loopback FUSE + 整文件 BLAKE3 CAS 在 WSL2 原生 `ext4` 上运行 `cargo` / `pytest` / `git rebase` 的真实耗时开销比与高频写入放大系数 | **`M4`（12月05日 — 12月06日）** | 执行维度三（对比裸 `ext4` 基线 $\ge 3$ 次重复）与维度四（`ST-MICRO-EDIT` 等负载）采集真实损耗 | 若 `cargo` 全量归档开销高于预期，验证写突发合并（Burst Coalescing）参数调优及对比披露 P1 `--filter-profile build-bypass` 收益（始终保持 `full` 与过滤组双数据公开）。 |
| **`[HV-04]`** | **活动进程截点与恢复排空验证**：在持续写入线程尚未 `close` 期间触发 `checkpoint` 与 `restore` 的栅栏排空等待时延及打开写句柄隔离可靠性 | **`M2` 末尾与 `M4`（11月30日、12月07日）** | 运行 `FI-04` 压测，观测代际递增与打开写句柄返回值表现及等待时延分布 | 若排空等待导致显式检查点长时间阻塞，采用异步超时栅栏截断或基于明确错误码返回安全拒绝，避免无界挂起主线程。 |
| **`[OQ-01]`** | **最终提交包细则**：默认按“源码仓库 + 一键构建评测演示脚本 + 技术设计/评测报告 + 演示录屏”四件套准备 | **`M0` 起持续关注，`M5`（12月09日）终核** | 核对官方赛题最新通知中的录屏时长上限、压缩包格式及命名规则 | 在 `M5` 封板打包前按官方最新规范脚本化重封装（不涉及核心代码逻辑改动）。 |

### 4.3 进度滞后分级止损裁剪线（Cut-Line Plan）

鉴于双人小队（`65% : 35%`）与 `25` 自然日全周期 / `23` 自然日剩余研发窗口的硬截止约束，确立三条**强制止损开关**，确保在任何单点受阻时保住赛题 8 项核心任务闭环与量化基线完整交付：

1. **止损线 Level-1（`11月22日 24:00` 触发）**：
   - **触发条件**：`M1` 结束时，发现无 `root` 环境完全不支持 `aya` eBPF 或 `Antigravity` IDE 宿主代理无法拆解单会话进程边界；
   - **执行动作**：立即停止在 `crates/epoch-ebpf` 或 IDE 宿主进程逆向适配上消耗工时，固定采用 `epoch run` 启动 CLI 形态智能体会话 + 环境变量/`/proc` 同步回溯完成任务 2 闭环，如实记录设计边界，把全部精力投入 `M2` 核心系统开发。
2. **止损线 Level-2（`12月01日 24:00` / `12月04日 24:00` 触发）**：
   - **触发条件**：`M2` 结束时核心 8 项任务仍有并发冲突策略细节或 `S1~S4` 联调未收口，或至 `12月04日 24:00`（`G3` 核心与 CLI 接口签名冻结时点）尚未达成“核心链路全通 + 六维评测与故障注入脚本已完整试跑 + 成员 B 有富余独立工时”；
   - **执行动作**：**直接砍掉全部 P1 优化项（`--filter-profile build-bypass` 与 `epoch gc`）、取消 `[P1-Stretch]` 显示层例外项 `viewer/` 的启动并严禁 P2 扩展代码**，确保并发策略仅保留经过充分单测验证的确定性主路径（如 `shadow-diverge` 与 `strict-cas`），全力保障 `12月04日` 按期冻结核心 `crates/*` 与 CLI 接口签名并走通 `S1~S4`。
3. **止损线 Level-3（`12月07日 24:00` 触发）**：
   - **触发条件**：`M4` 评测期间因大规模梯度（`50,000` 文件或 `10,000` Epoch）测试单次耗时过长导致全矩阵无法在 `12月08日` 前跑完 5 轮；或者已启动的 `[P1-Stretch]` `viewer/` 挤占成员 B 跑分精力或至 `12月07日 24:00` 仍未收口；
   - **执行动作**：**立即止损裁剪未收口的 `viewer/`**，并坚守**裸 `ext4` 对照不少于 3 次重复**与**核心维度（D1 全部用例与敏感边界、D2 正常/降级归因、D3 性能微/宏基准、D4 存储写放大/去重、D5 全部 `FI-01~07`）100% 全量实测**，仅缩减维度六中最高一档极大规模（`50k`）重复次数或降档至 `1k / 10k` 明确标注运行规模参数，以确保 **12 月 09 日** 按时转入 `M5` 报告整理与视频录制，**绝对不延误 `2026-12-11` 最终提交硬死线**。
