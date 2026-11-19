# EpochFS（纪元工作区）—— 面向编码智能体的版本化与可溯源工作区系统

> [!IMPORTANT]
> **当前阶段交付声明（`M0` 纯文档与协同治理底座交付 `eng_doc`）**
> 本仓库当前处于 **方案规划、详细设计与协同工程底座阶段（`M0`：2026-11-17 至 2026-11-18）**，**仅交付总体方案规划书、五册详细工程设计规格书、双端协同规范与 `.github/` 治理门禁套件，不包含业务系统原型源码或实测跑分结果**。
> 文档中出现的所有数据结构、SQLite DDL、CLI 命令签名、性能目标区间、存储放大判据及准确率门槛，均属指导后续双人团队研发与量化验证的工程规格与实验判定标准；真实原型代码与实测数据将在后续 `M1 ~ M5` 阶段（`2026-11-19` 至 `2026-12-11`，共 23 个自然日研发交付窗口）完成开发并经独立实验产出。

| 项目元属性 | 锁定规格与工程现实 |
| :--- | :--- |
| **项目代号** | **EpochFS（纪元工作区）** |
| **Run ID** | `run-20261119-004800` |
| **GitHub 远端主仓** | `https://github.com/TlTlsky/EpochFS.git`（受保护主干分支 `refs/heads/main`，仅接受快进单亲线性提交） |
| **参赛赛道** | 操作系统方向设计赛（面向智能体的版本化工作区） |
| **团队编制与工时假设** | 双人参赛（2 名开发者协同：**成员 A 队长 `@TlTlsky` 约 `65%` 可投入有效工时 : 成员 B 队友 `@partner-b` 占位符约 `35%` 可投入有效工时** `[H]`，`M1` 开机前替换为具备本仓库 Write 权限的真实 GitHub 账号）；复用现有 `Antigravity (Gemini Ultra)` 主力研发与主被测订阅 + `ChatGPT Plus (Codex CLI)` 辅助审查与第二被测订阅 |
| **全周期时间预算与交付窗口** | **全周期 `2026-11-17` 至 `2026-12-11`（含首尾共 25 个自然日）**（含 `M0` `2026-11-17 ~ 2026-11-18`）；自本轮协同重规划起算的研发与交付窗口为 **`2026-11-19` 至 `2026-12-11`（含首尾共 23 个自然日）**；`2026-12-04 24:00`（`G3`）冻结核心与 CLI 接口，独立 `viewer/` 为唯一显示层冻结例外窗口（`12-05 ~ 12-07`） |
| **技术路线与平台约束** | 开发语言 **Rust**；主验收平台锁定 **Linux `x86_64`（本机 WSL2 Ubuntu Kernel 6.18 原生 `ext4` 分区，严禁 `/mnt/c` 9P）**；总体方向为 **Linux FUSE + 进程级归因 + 内容寻址对象存储（CAS）与 SQLite WAL 事务元数据**；无 macOS 与 `aarch64` 设备 |

---

## 1. 项目定位、四级分类准则与范围裁剪总览

### 1.1 问题定位与四级分类准则

当开发者终端、主编码智能体（如 `Antigravity`）与辅助智能体（如 `Codex CLI`）在同一个工作区目录协同编写代码并拉起 `git`、`cargo`、`rustc`、`pytest` 等多层工具链子进程时，传统操作系统文件接口与常规版本控制（如 `git commit`）之间存在四重断层：细粒度中间读写状态丢失、操作主体与工具链上下文断裂、多主体并发覆写缺乏可解释审计、以及智能体历史认知结论在源码或 Git 变基变动后缺乏版本失效感知。

为在 **“双人团队（按 `65%` 成员 A : `35%` 成员 B 可投入有效工时假设协同） + 25 天全周期 / 23 天研发交付窗口”** 的现实约束下保持架构克制、优先评估成熟系统原语并确保基础闭环按期交付，全套文档严格遵循如下四级分类标签：

| 分类标签 | 工程语义 | 文档处理与交付要求 |
| :--- | :--- | :--- |
| **`[R-赛题硬要求]`** | 赛题任务 1~8 及必答底线特征明确要求的核心能力 | 必须完整响应，明确输入/输出/状态变化/失败行为/适用条件五要素、覆盖边界与可执行验证方案 |
| **`[C-已确认约束]`** | 团队已锁定的双人人力、周期、硬件平台、语言及架构大方向 | 作为固定设计输入；用于解释子方案取舍依据与适用边界 |
| **`[D-候选设计]`** | 在已确认大方向下优先评估的具体实现子方案 | **严禁未评先判或将组件组合直接等同于正确性证明**；须结合兼容性、覆盖率与双人团队工期成本开展横向对比，注明成立前提与回退触发条件 |
| **`[H-待验证假设]`** | 依赖目标环境权限、外部智能体进程形态或后续原型实测确认的事项 | 必须写入统一台账（`[HV-01]`~`[HV-04]`），标明验证时间节点、降级对策与影响范围；高风险项前移至编码首周验证 |

### 1.2 本阶段交付物与目标系统能力分层（`P0` / `P1` / `P1-Stretch` / `P2`）

| 能力层级 | 定位与交付承诺边界 | 涵盖核心内容与规划模块 |
| :--- | :--- | :--- |
| **本阶段 `M0` 交付** | **2026-11-18 冻结的纯文档与治理底座交付（`eng_doc`）** | 仓库根导航 `README.md`、总体方案规划书 `docs/00_PROPOSAL_MASTER.md`、分册一至分册五（`docs/01`~`docs/05`）、双端 AI 协同宪章 `AGENTS.md` 及 `.github/` 确定性门禁与 CI 治理套件 |
| **`[P0]` 必交基础闭环** | **`2026-12-04 24:00`（`G3`）冻结核心与 CLI 接口；`2026-12-11` 截止前全力保通并完成完整量化评测的核心编码范围** | 单主平台 Linux `x86_64`（WSL2 原生 `ext4`）完整实现赛题任务 1~8；包含 `crates/epoch-core`、`crates/epoch-fuse`、`crates/epoch-ebpf`（可选增强，无 `CAP_BPF` 自动降级）、`crates/epoch-cli` 四模块及 9 个 P0 核心子命令，走通端到端场景 `S1 ~ S4` |
| **`[P1]` 高性价比优化** | **仅在 P0 核心闭环验证稳定后切入；若 `M3` 进度滞后则触发止损线裁撤以保 P0** | 高频构建派生目录过滤规则（`epoch mount --filter-profile build-bypass`，覆盖 `target/`、`__pycache__/` 等，**评测报告强制并列披露规则**）、写突发合并参数调优与冷历史回收命令 **`epoch gc`** |
| **`[P1-Stretch]` 显示层冻结例外项** | **受 `12-04` 核心/CLI 冻结门禁管控的独立展示层；仅在 `12-04` 门禁全绿、六维评测与故障脚本已完整试跑且成员 B 有余力时于 `12-05 ~ 12-07`（`12-07 24:00` 强制封口）实施；若 `M4` 评测需要工时或未收口则立即整目录裁剪，绝不挤占 `M5` 封板** | 独立目录 `viewer/`，**仅消费已承诺结构化输出的 CLI JSON/JSONL 导出**：`epoch history --json`、`epoch knowledge list` 结构化输出与 `epoch audit --export <jsonl_path>`（**不含未承诺 `--json` 的 `epoch diff`，严禁直连 `meta.sqlite` 内部表**） |
| **`[P2]` 纯架构扩展预留** | **仅在本阶段文档与 `crates/epoch-core` Trait 边界中完成接口预留，明确不纳入 2026-12-11 前编码承诺** | Windows 宿主机扩展设计（`crates/epoch-winfsp` + `crates/epoch-etw` + `Job Object`）、结构化三路合并辅助、`TaskHandoffBundle` 多智能体交接包、MCP 工具封装及守护进程 Unix Domain Socket DTO 查询服务 API 契约 |

### 1.3 规划 Cargo Workspace 与旁路存储目录布局

目标代码库采用精简四模块 Cargo Workspace 规划（不引入独立数据库服务进程）：

- `crates/epoch-core` `[P0]`：平台无关核心引擎（整文件 BLAKE3 CAS、SQLite WAL 状态机与 DDL、纪元/分支模型、并发冲突策略、`ReadSet` 与反向依赖失效引擎、敏感文件保护、两阶段恢复清扫器，以及 `WorkspaceVfsBackend` / `LineageCollector` 跨平台 Trait 抽象）。
- `crates/epoch-fuse` `[P0]`：Linux 用户态 VFS 拦截适配层（基于 `fuser` crate 的 Loopback-Backed FUSE、`InodeTable` / `OpenHandleTable`、非破坏性检查点栅栏与 `mount_gen` 恢复代际隔离、`.git/*.lock` 感知）。
- `crates/epoch-ebpf` `[P0-可选增强]`：基于 `aya` CO-RE 的 Linux `sched_process_fork/exec/exit` 进程谱系采集增强模块，无 `CAP_BPF` 或无 BTF 时平滑降级。
- `crates/epoch-cli` `[P0]`：统一命令行入口 `epoch`、会话启动包装器 `epoch run` 及 JSON/表格审计输出。
- `crates/epoch-winfsp`、`crates/epoch-etw` `[P2-纯架构预留]`：面向未来 Windows 宿主机的 Trait 实现预留模块（12·11 前不实施编码构建）。

工作区挂载点 `<mnt_dir>` 内部保持干净（仅呈现用户工作树与 `.git/`）；EpochFS 全部状态统一存放于旁路存储目录 `~/.epochfs/workspaces/<ws_uuid>/`（或 `--store <dir>` 指定路径）：
- `meta.sqlite`（及 `meta.sqlite-wal`、`meta.sqlite-shm`）：SQLite WAL（`PRAGMA synchronous = FULL`）事务元数据。
- `cas/blobs/<2char>/<2char>/<blake3_64hex>`：刷盘校验后经原子重命名发布的只读内容对象（权限 `0400`）。
- `cas/staging/<tmp_uuid>.part`：**EpochFS 自建内部未提交暂存区（崩溃恢复唯一允许自动清扫的临时目录，严禁触碰工作区内的用户或工具临时文件）**。
- `backing/main/` 与 `backing/branches/<branch_id>/`：Loopback-Backed FUSE 的底层受管工作树存储目录（绕过挂载点直接读写属 `Unsupported Usage`）。
- `locks/restore_intent.json`：`epoch restore` 两阶段恢复预写意图锁与中断状态标记文件。
- `run/control.sock`：会话启动包装器向守护进程注册根进程实例锚点的本地控制套接字。

### 1.4 文档体系与系统架构导航图

```mermaid
flowchart TD
    subgraph SG_DOCS["M0 设计文档与治理体系 (纯文档交付 eng_doc)"]
        R0["README.md: 总导航与追溯总台账"]
        AG["AGENTS.md: 双端AI协同与路径治理宪章"]
        D0["docs/00_PROPOSAL_MASTER.md: 总体方案规划书"]
        D1["docs/01_VFS_AND_ATTRIBUTION.md: 分册一 拦截归因与Git共存"]
        D2["docs/02_STORAGE_VERSIONING_CONCURRENCY.md: 分册二 存储并发与恢复"]
        D3["docs/03_READSET_KNOWLEDGE_SECURITY.md: 分册三 读依赖安全与扩展"]
        D4["docs/04_BENCHMARK_AND_DELIVERY_PLAN.md: 分册四 量化评测与交付"]
        D5["docs/05_TEAM_AND_GITHUB_WORKFLOW.md: 分册五 65-35协同与GitHub治理"]
        R0 --> D0
        R0 --> AG
        D0 --> D1
        D0 --> D2
        D0 --> D3
        D0 --> D4
        D0 --> D5
    end

    subgraph SG_ARCH["EpochFS 目标四模块架构规划 (crates/...)"]
        CLI["crates/epoch-cli: epoch 命令入口与启动器 (P0)"]
        FUSE["crates/epoch-fuse: Loopback FUSE 拦截层 (Linux P0)"]
        EBPF["crates/epoch-ebpf: aya eBPF 可选谱系增强 (P0-可选)"]
        CORE["crates/epoch-core: CAS WAL 并发状态机与 ReadSet (P0)"]
        P2["crates/epoch-winfsp 与 epoch-etw: 跨平台抽象预留 (P2)"]

        CLI --> FUSE
        CLI --> CORE
        FUSE --> CORE
        EBPF -.->|"无CAP_BPF时降级至 procfs 与信标"| FUSE
        CORE -.->|"WorkspaceVfsBackend 与 LineageCollector Trait"| P2
    end

    D1 --> FUSE
    D1 --> EBPF
    D2 --> CORE
    D3 --> CORE
    D4 --> CLI
```

---

## 2. 文档集阅读导航与分册职责表

| 文档路径 | 分册标题与定位 | 覆盖赛题任务与场景 | 核心技术机制与决策点 | 适用评审视角 |
| :--- | :--- | :--- | :--- | :--- |
| [README.md](./README.md) | **项目总导航、双向追溯矩阵与不确定性总台账** | 全局概览（任务 1~8、特征 1~7） | 阶段交付声明、P0/P1/P2 分级、CLI 与边界速查、`M0~M5` 排期、`[OQ]`/`[HV]` 总台账 | 评审专家快速入口、一致性核验与进度审计 |
| [docs/00_PROPOSAL_MASTER.md](./docs/00_PROPOSAL_MASTER.md) | **《EpochFS —— 参赛项目总体方案规划书》** | 问题建模、场景 `S1 ~ S4`、创新点与总体排期 | Git/AgentFS/OverlayFS/Wayback/PASS 横向对比、本队工程增量、总体架构、统一边界及裁减止损线 | 架构评审、技术选型论证与创新性评估 |
| [docs/01_VFS_AND_ATTRIBUTION.md](./docs/01_VFS_AND_ATTRIBUTION.md) | **《分册一：工作区文件拦截、多主体操作归因与 Git 共存详细设计》** | 任务 1（拦截）、任务 2（归因）、任务 7（Git 共存）、场景 `S1`/`S4` | Loopback-Backed FUSE 对比与 `InodeTable`/`OpenHandleTable` 双栅栏、POSIX 边界、三级降级归因（免疫 `yama.ptrace_scope=1`）与 `UNKNOWN_SESSION`、六要素 Schema、`.git/*.lock` 与 `--include-git`、`Antigravity`/`Codex CLI` 首周门禁、`[P2]` Trait 预留 | VFS 系统调用拦截、OS 进程归因、Git 事务协同审阅 |
| [docs/02_STORAGE_VERSIONING_CONCURRENCY.md](./docs/02_STORAGE_VERSIONING_CONCURRENCY.md) | **《分册二：自动版本存储、并发一致性协议与异常恢复详细设计》** | 任务 3（自动版本与时间旅行）、任务 4（并发控制）、任务 5（崩溃恢复）、场景 `S2`/`S3`、`[P1]` 优化 | 整文件 BLAKE3 CAS vs `FastCDC`、SQLite WAL (`synchronous=FULL`) DDL、两阶段写入与 `W1~W5` 窗口、突发合并状态机、`[P1] build-bypass` 与 `epoch gc`、五阶段可中断 `restore` 与硬链 CoW、`C1~C5` 状态机与 `mount_gen` `-ESTALE` 隔离、四级持久化契约、仅清 `cas/staging/` 恢复与 `FI-01~05` | 存储持久化、并发状态机、时间旅行与崩溃一致性审阅 |
| [docs/03_READSET_KNOWLEDGE_SECURITY.md](./docs/03_READSET_KNOWLEDGE_SECURITY.md) | **《分册三：读取依赖追踪、派生知识失效与安全合规详细设计》** | 任务 6（读依赖与知识失效）、安全隐私/开源合规（特征 5/6/7）、场景 `S4`、`[P2]` 协作预留 | `open+read` 两阶段 `ReadSet` 去噪模型、`KnowledgeArtifact` 与 `knowledge_deps` 反向依赖传播、纯元数据免误报守卫、保守单向失效策略对比、敏感凭据防入库/保本地/不扩散、`0700/0600/0400` 权限、开源依赖与原创边界清单、`TaskHandoffBundle` 与 MCP/API 预留 | 知识溯源算法、安全合规边界与开源原创性审阅 |
| [docs/04_BENCHMARK_AND_DELIVERY_PLAN.md](./docs/04_BENCHMARK_AND_DELIVERY_PLAN.md) | **《分册四：量化评测方案、实验方法论与 12·11 交付计划》** | 任务 8（量化评测）、全周期交付执行与门禁 | WSL2 原生 `ext4` 强校验与 `/mnt/c` 9P 阻断、无特权缓存控制、六维评测体系（裸 `ext4` $\ge 3$ 次基线、交叉读写 Ground Truth 含 `UNKNOWN_SESSION` 强制入账、存储放大、故障注入 `FI-01~07`、扩展梯度）、原始落盘 Schema、7 个交付脚本规划与 `M0~M5` 止损线 | 实验方法论科学性、评测指标严谨性与工程交付可行性审阅 |
| [docs/05_TEAM_AND_GITHUB_WORKFLOW.md](./docs/05_TEAM_AND_GITHUB_WORKFLOW.md) | **《分册五：双人团队 `65:35` 职责分工、跨模块交接契约与 GitHub 协同工程指南》** | 双人 `65:35` 分工、`H-01 ~ H-04` 交接、GitHub 三态治理与 `M1~M5` 演练 | `65%` 成员 A : `35%` 成员 B 独立交付矩阵、`H-01` 实际返回字节定版本（`read_at_epoch` 可空、`hash_verified = false` 禁绑知识）、`H-02` 同事务 `COMMIT` 前失效、`H-03` 敏感策略、`H-04` 统一 `EPOCH_FAULT_POINT`、共享夹具 `fixtures/handover_trace_v1.jsonl`（含反例 `N1`/`N2`）、三态线性（`pre-push`/`pr`/`main-push`）门禁、$\le 10$ 分钟回退与 `12-04` 冻结 / `viewer/` 例外约束 | 双人研发协同、跨模块接口验收与 GitHub CI 治理审阅 |
| [AGENTS.md](./AGENTS.md) | **《双端 AI 协同与路径治理宪章（`AGENTS.md`）》** | 双端 AI 助手防踩脚边界与推送前本地自检 | `.github/zone_ownership.json` 四级路径优先级（`contract_zone`/`zone_a`/`zone_b`/`unclassified`）、AI 越界停机切分支铁律、`H-01 ~ H-04` 红线、纯线性历史（拦截 `--min-parents=2`）与 `pre-push` 本地自检清单 | 双端 AI 助手前置约束与日常开发快速查表 |

---

## 3. 赛题 8 项核心任务双向追溯矩阵（Tasks 1~8 Traceability Matrix）

### 3.1 核心任务 1 ~ 8 追溯总表

| 赛题核心任务 | 标签与优先级 | 主责设计文档与章节落点 | 核心设计机制与候选评估结论 | 已知覆盖边界与限制 | 对应验证实验方案索引（`docs/04`） |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **任务 1：工作区透明文件拦截** | `[R]` `[C]` `[D]`<br>`[P0]` | `docs/01_VFS_AND_ATTRIBUTION.md` §1、§2（2.1~2.3）；`docs/00_PROPOSAL_MASTER.md` | 评估并优先选定 **Loopback-Backed FUSE（`fuser`）**（对比纯内存 Inode FUSE、OverlayFS、`LD_PRELOAD`/`ptrace`）；维护 `InodeTable`、`OpenHandleTable` 与基于 per-`fh` 脏标记的幂等 `flush` 提交；解耦检查点栅栏与恢复代际栅栏 | 挂载点外路径（`/tmp`、`~/.cargo`）属 `Out-of-Scope`；旁路直改 `backing/` 属 `Unsupported Usage`；`MAP_SHARED` 异步页回写延迟至 `msync`/`flush`/`release` 捕获；拒绝设备节点创建（`-EPERM`） | `CMP-POSIX-BASIC`、`CMP-TOOLCHAIN-BUILD`、`CMP-AGENT-REAL`、`CMP-OOS-BOUNDARY`、`[HV-01]`、`[HV-03]` |
| **任务 2：多主体与工具链操作归因** | `[R]` `[D]` `[H]`<br>`[P0]` | `docs/01_VFS_AND_ATTRIBUTION.md` §3（3.1~3.5）、§4；`docs/00_PROPOSAL_MASTER.md` | 构建“主体 + 会话 + 工具调用链”三级模型；设计 `Mode-Full`（`aya` eBPF）/`Mode-CgroupProc`/`Mode-Minimal`（`ProcStatRootAnchor` 基于世界可读 `/proc/<p>/stat` 免疫 `yama.ptrace_scope=1`）三态降级；采用 `(pid, starttime_ticks)` 防 PID 回绕；输出六要素 `AttributionEvent` | 无特权时若遇二次 `fork` 孤儿进程脱离父链且 `environ` 返回 `EACCES`，如实标记 **`UNKNOWN_SESSION`** 并保留原始证据；跨会话复用常驻 IDE 守护进程列为 `[HV-01]` 重点核验与降级边界 | 维度二交叉读写 Ground-Truth 对照（双权限模式）、`UNKNOWN_SESSION` 强制入账 `FN` 混淆矩阵、场景 `S1`、`[HV-01]`、`[HV-02]` |
| **任务 3：自动版本化与时间旅行** | `[R]` `[D]`<br>`[P0]` / `[P1]` | `docs/02_STORAGE_VERSIONING_CONCURRENCY.md` §1（1.1~1.2）、§2（2.1~2.3）；`docs/00_PROPOSAL_MASTER.md` | 选定 **整文件 BLAKE3 CAS + 分级 `zstd` + SQLite WAL (`synchronous=FULL`)**（对比 `FastCDC` 与 Delta-Chain）；语义屏障 + 250ms 静默窗写突发合并；实现 `history`/`diff`/`checkpoint`/`restore`（五阶段可中断协议 `locks/restore_intent.json`）/`fork`（硬链接+写时复制断链）；`[P1]` 提供 `build-bypass` 与 `epoch gc` | 大文件 `> 64 MiB` 高频改写触发 `LARGE_FILE_LATEST_ONLY` 保护；默认 `restore` 仅恢复工作树，整仓恢复需显式 `--include-git`；敏感文件不入 CAS 且 `restore` 保留本地、`fork` 不复制明文 | `ST-MICRO-EDIT`、`ST-DEDUP-REVERT`、`ST-DEDUP-FORK`、`ST-CARGO-PROFILE`（双组披露）、`CMP-SEC-*`、场景 `S2`/`S3` |
| **任务 4：共享访问与并发一致性** | `[R]` `[D]` `[H]`<br>`[P0]` | `docs/02_STORAGE_VERSIONING_CONCURRENCY.md` §3（3.1~3.3）；`docs/01_VFS_AND_ATTRIBUTION.md` §2.2.1 | 对比共享实时视图 vs `fork` 分支隔离；提供 **`Shadow-Diverge`** / **`Strict-CAS`** / **`Audited-LWW`** 三种冲突策略；完整定义 `C1~C5` 五大并发协议：Per-Inode 读写快照防撕裂、拓扑定序防重命名死锁、`Cut-off Point` 检查点栅栏及 `mount_gen` 旧写句柄 `-ESTALE` 隔离 | 仅保证文件系统级时间点状态一致（树与 CAS 哈希自洽），不混淆保证编辑半途代码的业务可编译性；活动期超长阻塞写受 `DRAIN_TIMEOUT_MS` 上限约束 | `FI-04` 活动进程截点与代际隔离压测、维度一/维度六并发会话梯度（`1->2->4`）、场景 `S2`/`S3`、`[HV-04]` |
| **任务 5：崩溃恢复与数据完整性** | `[R]` `[D]`<br>`[P0]` | `docs/02_STORAGE_VERSIONING_CONCURRENCY.md` §1.3、§4（4.1~4.3）；`docs/00_PROPOSAL_MASTER.md` | 强制 **数据先于元数据（Data-Before-Metadata）** 两阶段协议与 `W1~W5` 中断窗口证明；定义 Tier 1~4 持久化契约；实施 `Step R1~R5` 重启恢复状态机，**严格限定仅自动清理旁路 `cas/staging/*.part`**，绝不误删工作区用户/工具临时文件；`locks/restore_intent.json` 阻断半恢复混合态 | 强不变量成立依赖 WSL2 `ext4` 开启写屏障与无硬件静默比特翻转；Tier 1 未满 250ms 突发窗整机掉电通过 `R4.5` `CRASH_RECONCILE` 对齐底层已落盘数据 | 维度五故障注入矩阵（`docs/02` §4.3 `FI-01~05` 与 `docs/04` §2.5.2 `FI-01~07`）：`RPO=0`、`DanglingRefCount=0`、`StagingCleanupRate=100%`、`UserTempFileSurvivalRate=100%` |
| **任务 6：读取依赖追踪与派生知识过期识别** | `[R]` `[D]`<br>`[P0]` | `docs/03_READSET_KNOWLEDGE_SECURITY.md` §1（1.1~1.5）、§2（2.1~2.5）；`docs/00_PROPOSAL_MASTER.md` | 选定 **`open` 建句柄意图 + `read` 实际返回字节定版本入账（`H-01`）** 两阶段 `ReadSet`（按 `(session_id, task_id, rel_path, blob_hash)` 去噪合并；未封存写突发窗口允许 `read_at_epoch` 为空，禁错挂旧纪元；`hash_verified = false` 禁绑知识；未封存读取绑定前须先触发同步封存核实）；`KnowledgeArtifact` 与 `knowledge_deps` 在产生内容变更的**同一 SQLite WAL 写事务 `COMMIT` 前同步完成失效更新（`H-02`）**（复杂度 $O(k(\log\lvert K_{\text{deps}}\rvert + d))$）；纯元数据操作免误报；选定 **策略 A（保守单向失效 + `can_fast_revalidate` 提示 + 显式 `revalidate`）** | 仅覆盖工作区受管文件哈希变更，无法自动感知外部网络 API 或未受管环境变量漂移（可通过 `invalidate` 人工标记）；默认过滤 `.git/` 内部对象与 `UNKNOWN_SESSION` 归入隔离 | 场景 `S4` 端到端回归、纯 `mtime`/`chmod` 修改不误失效单元测试、`epoch knowledge query` 阻断状态校验 |
| **任务 7：与现有 Git 开发流程正交共存** | `[R]` `[D]`<br>`[P0]` | `docs/01_VFS_AND_ATTRIBUTION.md` §5（5.1~5.4）；`docs/02_STORAGE_VERSIONING_CONCURRENCY.md` §2.3 | 构建“Git 语义锚点历史 + EpochFS 连续审计历史”双层正交模型；`GitLockMonitor` 监控 `.git/*.lock` 与多步状态，活跃锁期间拒绝并发 `restore` 返回 `E_GIT_LOCK_ACTIVE`；选定默认仅恢复工作树 + `--include-git` 显式整仓恢复语义 | `git rebase`/`reset` 多步期间不打断锁原子性；常规工作树 `restore` 默认拒绝在半途 `rebase-merge` 中盲目覆盖工作树 | `CMP-GIT-WORKFLOW`（`commit`/`switch`/`reset`/`rebase` + `git fsck --full --strict`）、`FI-07` 活跃锁拒止测试、`MB-MACRO-GIT`、场景 `S4` |
| **任务 8：量化评测、安全合规与可复现交付** | `[R]` `[C]` `[H]`<br>`[P0]` / `[P1]` | `docs/04_BENCHMARK_AND_DELIVERY_PLAN.md` §1~§4；`docs/03_READSET_KNOWLEDGE_SECURITY.md` §3 | 确立 WSL2 原生 `ext4` 与 `/mnt/c` 9P 阻断规范；建立六维评测体系（性能含同环境裸 `ext4` $\ge 3$ 次重复基线、归因含交叉读写 Ground Truth 与 `UNKNOWN_SESSION` 入账、强制披露过滤规则、统一故障注入环境变量 `EPOCH_FAULT_POINT` 对应 `H-04`）；敏感文件不入库/保本地/不复制明文、`0700/0600/0400` 权限、开源增量披露；规划 7 个自动化交付脚本 | 本 `M0` 阶段仅输出实验方案、指标公式与落盘 Schema，**不含真实跑分**；大规模梯度在触发 Level-3 止损线时降档为明确参数并如实标注 | `scripts/check_env.sh`、`scripts/build.sh`、`scripts/test_all.sh`、`scripts/fault_inject.sh`、`scripts/run_benchmarks.sh`、`scripts/plot_benchmarks.py`、`scripts/demo_e2e.sh` |

### 3.2 端到端核心场景（`S1 ~ S4`）双向闭环索引

| 场景编号 | 核心交互主线 | 覆盖任务 | 关键验证节点与主要文档出处 |
| :--- | :--- | :--- | :--- |
| **`S1`** | 开发者 `User` + `Agent-A (Antigravity)` + `Agent-B (Codex CLI)` 协同修改并各自拉起 `git`、`pytest`、`cargo` 子进程，核验六要素审计与 `UNKNOWN_SESSION` 如实标定 | 任务 1、2 | `docs/01` §4.3、`docs/04` §2.2 & §3.3 |
| **`S2`** | `Agent-A` 与 `Agent-B` 基于同一基线 `V1` 并发写同一文件产生冲突（`Shadow-Diverge` / `Strict-CAS` / `Audited-LWW`），`epoch diff` 比对后执行 `epoch restore` 回退 `V1`（含预检失败原状保持与中断态处理） | 任务 3、4 | `docs/02` §2.3 & §3.3（场景 C2）、`docs/04` §3.3 |
| **`S3`** | 活动子进程运行期间触发 `epoch checkpoint C1`（`Cut-off Point` 验证），随后对写入/持久化中途注入 `SIGKILL`（保护用户工作区临时文件、仅清扫内部 `cas/staging/`），重启后从 `C1` `epoch fork` 独立分支运行测试验证隔离 | 任务 3、4、5 | `docs/02` §3.3（场景 C4/C5）& §4.2~4.3、`docs/04` §2.5 & §3.3 |
| **`S4`** | `Agent-A` 实际返回读字节定版本记录 `{f1@h1, f2@h2}`（`H-01`）后保存绑定结论 -> `User` 执行 `git commit/switch/reset/rebase` 改动 `f2` -> `git fsck` 全程通过 -> **同一 WAL 写事务 `COMMIT` 前同步将结论置为 `STALE`（`H-02`）**并阻断 `Agent-B` 误信（对比策略 A 保守重验证与 `--include-git` 整仓恢复） | 任务 6、7 | `docs/01` §5.4、`docs/03` §1~§2、`docs/04` §3.3、`docs/05` §2 |

---

## 4. 赛题 7 项特征响应策略表（Characteristics 1~7 Response Matrix）

为防止将开放进阶特性误列为超出双人小队 25 天工期能力的无条件硬承诺，表 4-1 严格区分 **必答底线响应（`P0`）** 与 **高性价比/纯预留进阶项（`P1`/`P2`）**：

| 赛题特征维度 | 特征属性分类 | 本方案工程定位与取舍 | 核心实现设计落点 |
| :--- | :--- | :--- | :--- |
| **特征 1：工作区透明性与工具链无侵入** | **必答底线**（`[P0]`） | 不修改 `git`、`cargo`、`rustc`、`pytest` 或智能体源码，通过 Linux FUSE 挂载点提供标准 POSIX 兼容视图；如实界定 `mmap(MAP_SHARED)` 与挂载点外路径边界 | `docs/01` §2.1~2.3；`docs/04` §2.1（`CMP-POSIX-BASIC` / `CMP-AGENT-REAL`） |
| **特征 2：跨平台适配能力** | **底线单平台 + 开放跨平台**（`[P0]` 单平台 / `[P2]` 扩展预留） | 依据赛题“基础要求只需在任一主平台完整实现”规则，**`[P0]` 锁定 Linux `x86_64`（WSL2 Ubuntu 原生 `ext4`）完整闭环**；在 `crates/epoch-core` 提取 `WorkspaceVfsBackend` 与 `LineageCollector` Trait 隔离平台依赖，将 Windows（`WinFsp + ETW + Job Object`）划归 **`[P2]` 纯接口预留**，12·11 前不投入跨平台编码 | `docs/01` §6.1~6.3；`docs/00_PROPOSAL_MASTER.md` |
| **特征 3：并发协同与智能冲突处理** | **底线确定语义 + 开放高级合并**（`[P0]` 并发状态机 / `[P2]` 语义合并） | **`[P0]`** 提供共享视图 vs `fork` 分支隔离、三大并发策略（`Shadow-Diverge`/`Strict-CAS`/`Audited-LWW`）及 `C1~C5` 确定性状态机；**结构化语法树三路合并辅助划归 `[P2]` 纯设计预留** | `docs/02` §3.1~3.3；`docs/00_PROPOSAL_MASTER.md` |
| **特征 4：时间旅行、检查点与崩溃恢复** | **必答底线 + 冷历史回收**（`[P0]` 核心保障 / `[P1]` `epoch gc`） | **`[P0]`** 保证两阶段 CAS 落盘、`RPO=0`、活动进程截点 `Cut-off Point`、`locks/restore_intent.json` 可中断恢复、严格仅清扫 `cas/staging/` 保护用户文件；**`[P1]`** 扩展可达性 Pin Set 保护下的 `epoch gc` 冷历史清理 | `docs/02` §1.3、§2.2~2.3、§4.1~4.3 |
| **特征 5：低额外运行时与存储开销** | **必答对比评测 + 可选过滤优化**（`[P0]` 轻量化路径 / `[P1]` 派生目录过滤） | **`[P0]`** 通过惰性 `pre_state`、`ProcessCache`、`WriteBurst` 合并、分级 `zstd` 及硬链 `fork` 控制开销，并在 `M4` 相对于无本系统裸 `ext4` 执行 $\ge 3$ 次重复对比实测（`[HV-03]`）；**`[P1]`** 提供 `--filter-profile build-bypass` 并**强制在评测报告中并列披露过滤规则与双组数据** | `docs/02` §1.1、§2.1~2.2；`docs/03` §1.2；`docs/04` §1.4、§2.3~2.4 |
| **特征 6：增量演化与多智能体协同可观测性** | **增量核心 + 开放协同协议**（`[P0]` 增量索引 / `[P2]` 交接与面板） | **`[P0]`** 在数据库层实施 Keyframe + $O(\Delta)$ 增量 `tree_entries` 与 $O(k(\log\lvert K_{\text{deps}}\rvert + d))$ 反向依赖失效传播；将 `TaskHandoffBundle` 多智能体交接协议、MCP 工具封装与 Web/TUI 只读 API 划归 **`[P2]` 架构预留** | `docs/02` §1.2；`docs/03` §2.3、§4.1~4.2 |
| **特征 7：结果导向的安全隐私保护与开源合规披露** | **必答底线**（`[P0]`） | 强制实施敏感文件（`.env`/`*.pem`/私钥等）不写入 CAS 明文、`restore` 保留本地文件、`fork` 不复制凭据、旁路存储 `0700/0600/0400` 权限检查、脱敏导出、`UNKNOWN_SESSION` 如实入账、`Out-of-Scope` 声明，并完整披露依赖库版本/许可证与本队原创增量 | `docs/03` §3.1~3.4；`docs/04` §1.4、§2.1~2.2 |

---

## 5. CLI 命令优先级与采集/归档/恢复边界速查表

### 5.1 统一 CLI 命令签名与优先级速查（入口：`crates/epoch-cli` -> `epoch`）

| 优先级 | 命令与规范签名 | 核心职责与关键约束 | 主责说明分册 |
| :--- | :--- | :--- | :--- |
| **`[P0]`** | `epoch mount <backing_or_init_dir> --mountpoint <mnt_dir> [--store <store_dir>] [--conflict-policy shadow-diverge\|strict-cas\|audited-lww] [--filter-profile full\|build-bypass]` | 启动 Loopback-Backed FUSE 挂载并初始化崩溃恢复检查（`Step R1~R5`）；默认 `--filter-profile full`（`build-bypass` 为 `[P1]` 开关） | `docs/01` §2；`docs/02` §2.2 & §4.2 |
| **`[P0]`** | `epoch run --principal <principal_id> [--role user\|agent] -- <cmd> [args...]` | 会话启动包装器；建立根进程实例锚点 `(pid, starttime_ticks)`、按权限分配 `cgroup v2` 子树并注入环境变量信标 | `docs/01` §3.3 & §4.1 |
| **`[P0]`** | `epoch history [--limit <n>] [--principal <id>] [--path <rel_path>] [--json]` | 只读分页查询 `EpochID`（`E#<id>`）、触发类型、检查点标签及发起主体（支持离线查库） | `docs/02` §2.3 |
| **`[P0]`** | `epoch diff <from_ref> [<to_ref>] [--path <rel_path>] [--include-git] [--stat]` | 对比两个纪元或当前实时工作树差异；敏感文件脱敏仅显长度/状态摘要，默认过滤 `.git/` | `docs/02` §2.3 |
| **`[P0]`** | `epoch checkpoint create <name> [--message <msg>]` / `epoch checkpoint list` | 建立非破坏性 VFS 写栅栏至截点 $T_{cut}$ 并落盘 `is_keyframe = 1` 命名检查点 `ckpt/<name>`；不使现有活动写句柄失效 | `docs/02` §2.3 & §3.3 |
| **`[P0]`** | `epoch restore <target_ref> [--include-git] [--abort-unfinished \| --resume-unfinished]` | 五阶段可中断恢复；默认仅恢复工作树（`--include-git` 整仓恢复）；检测 `.git/*.lock` 拒锁、预检失败保原状、递增 `mount_gen`、保留本地敏感文件 | `docs/01` §5.3；`docs/02` §2.3 & §3.3 |
| **`[P0]`** | `epoch fork <source_ref> --mountpoint <new_mnt_dir> [--branch <branch_name>]` | $O(1)$ 元数据创建派生分支，底层采用硬链接+写时复制断链防串写并跳过敏感凭据明文复制 | `docs/02` §2.3 & §3.1；`docs/03` §3.2 |
| **`[P0]`** | `epoch knowledge record\|query\|list\|invalidate\|revalidate ...` | 捕获去噪 `ReadSet` 绑定结论，支持 `VALID`/`STALE`/`SUPERSEDED` 查询阻断（`trustworthy_for_current_head`）与保守重验证 | `docs/03` §2.5 |
| **`[P0]`** | `epoch audit [--from-seq <n>] [--principal <id>] [--tool <bin>] [--export <jsonl_path>]` | 查询或导出含六要素的归因事件流，保留 `UNKNOWN_SESSION` 原始证据，支持脱敏导出选项 | `docs/01` §3.4；`docs/03` §3.3 |
| **`[P1]`** | `epoch gc [--keep-days <days>] [--dry-run]` | 基于可达性 Pin Set（保护分支头、`ckpt/*`、`restore_intent` 及活跃知识依赖）安全清理冷自动历史与孤立 CAS 对象 | `docs/02` §2.2 |

### 5.2 采集、归档、恢复与外部边界统一速查表

| 对象类别 | 事件采集与归因范围 | 内容版本归档策略 | `restore` / `fork` 交互行为 | 越界或异常处置底线 |
| :--- | :--- | :--- | :--- | :--- |
| **普通工作树受管文件**（非 `.git/`、非敏感源码配置等） | 全量拦截并生成六要素 `AttributionEvent` | `flush`/突发窗口封存至 `cas/blobs/` 并记录前/后 `BlobHash` | `restore` 默认覆盖恢复；`fork` 完整派生（硬链+CoW 断链） | 预检失败保原状；物化中断记 `locks/restore_intent.json` 并要求续/撤恢复，不静默留半恢复态 |
| **Git 元数据目录（`.git/`）** | 采集引用/索引变更事件，实时感知 `.git/*.lock` 事务锁 | 归档完整对象与引用快照以备整仓灾备 | **`restore` 默认不修改 `.git/`**；显式加 `--include-git` 时整仓同步恢复 | 存在 `.git/*.lock` 或活跃 Git 写进程时**拒绝并发 `restore`**，返回 `E_GIT_LOCK_ACTIVE` |
| **敏感凭据文件**（`.env`、`*.pem`、私钥等；放行 `.env.example` 等模板） | 记录访问/修改审计事件与 `REDACTED_SENSITIVE:<keyed_digest>` | **默认绝不将明文内容写入持久 `cas/blobs/`** | `restore` **默认保留本地现存敏感文件不被覆盖清空**并输出提示；`fork` **默认不复制明文**并输出告警 | 严禁静默删除或清空用户现有本地密钥文件 |
| **高频构建派生目录**（`target/`、`__pycache__/` 等，仅 P1 `build-bypass` 启用） | 保留目录级与关键产物汇总审计事件 | 跳过中间字节流逐次入 CAS（`UNVERSIONED_DERIVED`） | `restore` 历史源码后清扫非受管派生缓存或写入待重建标记，绝不混用旧产物冒充一致状态 | **评测报告必须强制同步披露**启用 `full` 还是 `build-bypass` |
| **挂载点之外外部路径**（`/tmp`、`~/.cargo`、系统库等） | **不覆盖范围（`Out-of-Scope`）** | 不采集、不归档 | 不受 `restore` / `fork` 影响 | 如实声明系统采集边界，统计单列 `DeclaredOutOfScope` |
| **绕过挂载点直改 `backing_dir`** | **非支持用法（`Unsupported Usage`）** | 破坏在线视图与元数据一致性假设 | 在线运行期间要求所有主体经由 `<mnt_dir>` 访问 | 不承诺实时监控阻断；仅在离线/重启校验中通过哈希比对被动告警 |

---

## 6. 统一总排期里程碑（`M0 ~ M5`）与待确认/待验证总台账

### 6.1 `2026-11-17` 至 `2026-12-11` 全周期（25 自然日）与 `2026-11-19` 至 `2026-12-11` 研发窗口（23 自然日）双人 `65:35` 排期表

本排期将 `M0` 规划与治理底座阶段（`2026-11-17 ~ 2026-11-18`，2 天）与自本轮协同重规划起算的研发交付窗口（`2026-11-19 ~ 2026-12-11`，共 23 个自然日）统一纳入 **`2026-11-17` 至 `2026-12-11`（共 25 个自然日）** 总时间预算，按 **`65%（成员 A @TlTlsky） : 35%（成员 B @partner-b，M1 开机前替换真实账号）`** 有效工时假设 `[H]` 拆分双人独立交付物（详表见 [docs/05_TEAM_AND_GITHUB_WORKFLOW.md](./docs/05_TEAM_AND_GITHUB_WORKFLOW.md) §1）：

| 阶段（预计人时） | 日期区间（天数） | 双人分阶段独立交付物与协同工作任务 | 阶段门禁与止损裁剪线（Cut-Line） |
| :--- | :--- | :--- | :--- |
| **`M0`**<br>规划冻结基线 | `2026-11-17` — `2026-11-18`（2 天） | **方案规划、详细设计与协同底座冻结**：完成 `README.md`、`docs/00` ~ `docs/05`、`AGENTS.md` 与 `.github/` 治理门禁套件定稿与跨分册对齐 | **`G0`**：通过 L1/L2 静态排版、Mermaid 与三态门禁沙箱验证 |
| **`M1`**<br>A: `20~26 h`<br>B: `11~14 h` | `2026-11-19` — `2026-11-22`（4 天） | **首周早期可行性门禁、脚手架与 GitHub 协同演练**：<br>• **成员 A**：通过 `contract/*` PR 初始化四模块 Cargo Workspace 与公共契约（`traits.rs`/`types.rs`/`schema.sql`），搭建基础 `fuser` Loopback 挂载，**主牵头 `[HV-01]`**<br>• **成员 B**：**不等待 FUSE 完工，独立牵头 `[HV-02]`**（构建 `epoch run` 会话信标、普通用户 `/proc/<pid>/stat` 与 `cgroup v2` 探测及 `Mode-Minimal` 原型），率先搭建无本系统依赖的**裸 `ext4` 基线脚本与交叉读写 Ground-Truth 发生器** | **`G1`**：Git/`cargo`/`pytest` 与主被测智能体连通；`[HV-02]` 双权限降级实测达标；**GitHub `M1` 演练门禁**：完成 `@partner-b` 真实 Write 账号替换，双方从同一基线各自完成独占区线性直推与一次契约 PR 异人 Review Squash Merge，留存 `pull_request` 与 `main-push` 绿灯记录。<br>**止损线 Level-1（`11-22 24:00`）**：无 `CAP_BPF` 或遇 IDE 宿主盲区立即锁定 `epoch run` CLI + `Mode-Minimal` 推进 |
| **`M2`**<br>A: `42~56 h`<br>B: `23~30 h` | `2026-11-23` — `2026-12-01`（9 天） | **P0 核心闭环并行研发与跨模块联调**：<br>• **成员 A**：`crates/epoch-core` 存储/WAL/并发/恢复主干（`cas.rs`、`wal_store.rs` 含 **`H-02` `COMMIT` 前同步失效**、`C1~C5`、`recovery.rs` 仅清 `cas/staging/`、`restore_fork.rs`）、`crates/epoch-fuse`（**`H-01` 实读定版**、双栅栏、`.git/*.lock`）、写路径 CLI 及**同步交付 `EPOCH_FAULT_POINT`（`H-04`）**<br>• **成员 B**：`crates/epoch-core` 中 `readset.rs`（`H-01`）、`knowledge.rs`（`H-02`）、`security_filter.rs`（`H-03`），查询/启动 CLI 与可选 `epoch-ebpf`，接入 `EPOCH_FAULT_POINT` 与评测脚本；双方基于 `fixtures/handover_trace_v1.jsonl`（含反例 `N1`/`N2`）于 `M2` 末在真实挂载两步贯通 | **`G2`（`12-01`）**：`cargo test --workspace` 全绿；`FI-01~05` 与共享夹具模拟单测及真实 FUSE 挂载（`12-01` 前）全通；执行 `CL2` 预检 |
| **`M3`**<br>A: `14~19 h`<br>B: `8~11 h` | `2026-12-02` — `2026-12-04`（3 天） | **端到端联调与核心/CLI 功能冻结**：A 主导 `S2`/`S3` 联调与可选 `[P1]` 评估，B 主导 `S1`/`S4`、`scripts/demo_e2e.sh` 与六维/故障脚本完整试跑，固化 `epoch history --json`、`epoch knowledge list`、`epoch audit --export` 结构化输出 | **`G3`（`2026-12-04 24:00` 功能冻结）**：严格冻结全部 `crates/*` 核心实现与 CLI 接口签名，核验 `[P1-Stretch]` `viewer/` 三项启动前提。<br>**止损线 Level-2（`12-01`/`12-04 24:00`）**：若进度滞后立即砍掉全部 `[P1]`、`[P2]` 代码及 `viewer/` 申请资格，专注保 `P0` 稳定冻结 |
| **`M4`**<br>A: `18~24 h`<br>B: `10~14 h` | `2026-12-05` — `2026-12-08`（4 天） | **六维量化评测与受控显示层例外窗**：<br>• **成员 B**：主导运行 `scripts/run_benchmarks.sh`（裸 `ext4` $\ge 3$ 次推荐 5 次重复）、交叉读写 Ground Truth、`FI-01~07` 注入与梯度测试，关闭 `[HV-03]`/`[HV-04]` 并出图；仅当 `12-04` 门禁全绿、脚本已试跑且 B 有余力时于 **`12-05 ~ 12-07`** 实施 `[P1-Stretch]` `viewer/`（仅消费已承诺 CLI 导出，不含 `epoch diff`）<br>• **成员 A**：仅修复评测暴露的稳定性 Bug（禁加核心功能） | **`G4`（`12-08`）**：输出原始 `trials_raw.jsonl`、`attribution_matrix.json`、`fault_injection.jsonl`、`summary_metrics.csv` 与 `figures/`；纯净复现脚本跑通。<br>**止损线 Level-3（`12-07 24:00`）**：极大规模梯度超时则缩减最高档（`50k`）重复次数；`viewer/` 未收口或 `M4` 需支援时立即整目录裁剪 |
| **`M5`**<br>A: `12~16 h`<br>B: `6~9 h` | `2026-12-09` — `2026-12-11`（3 天） | **交付封板与提交**：双人协同核对 `[OQ-01]` 打包格式，完成实测报告章节、录制高清演示视频并校验四件套纯净环境一键复现（`viewer/` 绝不挤占本阶段） | **`G5`（`2026-12-11` 硬死线）**：正式提交完整参赛交付包 |

### 6.2 全局待确认事项与待验证假设总台账（`[OQ]` / `[HV]`）

| 台账编号 | 性质 | 当前默认假设与待决事项 | 影响范围 | 验证 / 解决时间节点与判定条件 | 不可用或超标时的降级对策 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`[OQ-01]`** | 待确认事项 | 竞赛 12 月 11 日最终提交包的具体打包规格、压缩命名与录屏时长上限（默认按“源码仓库 + 一键构建评测演示脚本 + 技术报告 + 演示录屏”四件套准备） | `M5` 交付封板打包与演示整理 | `M0` 起持续关注官方通知，**`M5`（`12-09`）终核** | 按官方最新格式要求通过脚本化流程重封装提交包，不触及核心代码逻辑 |
| **`[HV-01]`** | **首周第 1 门禁** | `Antigravity` 在 WSL2 挂载目录内的实际执行形态、子进程调用链能否完整落入 FUSE 归因链，以及挂载后 Git/`cargo`/`pytest` 能否正常跑通 | 场景 `S1` 主被测对象连通性与 P0 基础环境可行性 | **`M1` 首周首要门禁（`11-19` — `11-20`，最迟 `11-21` 收口）**：跑通 `git`/`cargo`/`pytest` 且 `epoch audit` 可分辨主/次智能体事件 | 若存在跨会话复用远程 IDE 守护进程盲区，**立即切换为 `epoch run` 显式启动 WSL2 内独立 CLI 智能体会话作为受控主验收路径**，并在报告如实披露代理进程边界 |
| **`[HV-02]`** | **首周第 2 门禁** | 普通用户无 `root`/无 `CAP_BPF` 权限下，启动器会话信标、`/proc/<pid>/stat` 读取及 `cgroup v2` 用户子树委派权限的可用性与继承稳定性 | 归因模式选择（`Mode-Full` / `CgroupProc` / `Minimal`）与任务 2 达标底线 | **`M1` 首周次要门禁（`11-19` — `11-22`，重点 `11-21` — `11-22`）**：探测 `ptrace_scope`、`hidepid`、`cgroup` 写权限，在无特权降级模式下独立跑通“用户 + 2 会话 + >=2 工具”受控实验 | 无 `CAP_BPF`/`cgroup` 委派时平滑退回 `Mode-Minimal`（`ProcStatRootAnchor`）；脱钩孤儿进程无法溯源时**如实标为 `UNKNOWN_SESSION` 并全额计入 `FN`/`UnknownRate` 分母，严禁剔除美化指标** |
| **`[HV-03]`** | 基准验证假设 | 选定 Loopback FUSE + 整文件 BLAKE3 CAS + SQLite WAL (`FULL`) 在 WSL2 原生 `ext4` 上运行 `cargo`/`pytest`/`git rebase` 的耗时开销比与存储放大系数处于可接受区间 | 任务 8 性能/存储评测、FUSE 缓存参数及 P1 启用决策 | **`M4`（`12-05` — `12-08`，`M2` 末预估）**：同环境无本系统裸 `ext4` 基线 $\ge 3$ 次重复对照实测 | 1）启用受控 `entry/attr_timeout` 配合变更主动失效或调优突发合并窗 `250ms -> 500ms`；2）触发 `> 64 MiB` 大文件 `LARGE_FILE_LATEST_ONLY` 保护；3）在并列披露双组数据前提下启用 `[P1] --filter-profile build-bypass` |
| **`[HV-04]`** | 并发稳定性假设 | 活动子进程运行期间触发 `epoch checkpoint` 的栅栏排空时延 $\Delta T_{drain}$，以及 `epoch restore` 递增 `mount_gen` 返回 `-ESTALE` 对各类工具链的实际交互表现 | 场景 `S2` 恢复保护、场景 `S3` 检查点句柄延续性 | **`M2` 末期（`11-30` — `12-01`）与 `M4`（`12-07`）**：执行 `FI-04` 压测，验证 `C1` 前后子进程正常退出及旧写句柄被拒 | 若长阻塞写导致排空逼近 `3000 ms` 上限，提前截取 $T_{fence\_start}$ 稳定快照或超时返回 `E_DRAIN_TIMEOUT`；若特定工具对 `-ESTALE` 出现重试死循环，评估按配置映射 `-EIO` 促其快速退出 |

### 6.3 自动化交付脚本规划清单（`M1 ~ M5` 阶段实施）

为支撑 `M4 ~ M5` 的纯净环境一键复现与答辩验收，`docs/04_BENCHMARK_AND_DELIVERY_PLAN.md` §3.2 规划了如下 7 个自动化脚本（**当前 `M0` 阶段仅完成脚本接口与验收标准设计，代码实体于后续开发阶段落盘**）：

- `scripts/check_env.sh`：WSL2 原生 `ext4` 魔数检查（硬阻断 `/mnt/c` 9P）、`/dev/fuse` 与权限探测，输出 `env_manifest.toml`。
- `scripts/build.sh`：一键编译 `crates/epoch-core`、`crates/epoch-fuse`、`crates/epoch-cli`（支持可选 `--with-ebpf`）。
- `scripts/test_all.sh`：执行 `cargo test --workspace`、维度一兼容性与 Git `fsck` 用例、敏感文件四项边界及无特权降级归因测试。
- `scripts/fault_inject.sh`：基于统一故障注入环境变量 **`EPOCH_FAULT_POINT`**（`H-04`）运行 `FI-01 ~ FI-07` 确定性与随机 `SIGKILL`/`ENOSPC`/`.git/*.lock` 故障注入验收。
- `scripts/run_benchmarks.sh`：调度 1 次预热 + $N \ge 3$（默认 5）次正式轮次对比 `bare_ext4` 与 `EpochFS` 六维数据，产出原始记录与汇总 CSV。
- `scripts/plot_benchmarks.py`：基于 `artifacts/eval/<eval_run_id>/` 数据生成性能误差棒图、归因混淆矩阵热力图、存储缩放柱图及扩展性延迟曲线。
- `scripts/demo_e2e.sh`：无人值守一键复现端到端核心场景 `S1 ~ S4` 并完成临时挂载清理。
