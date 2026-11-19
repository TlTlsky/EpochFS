# EpochFS 分册五：双人团队 `65:35` 职责分工、跨模块交接契约与 GitHub 协同工程指南

| 文档属性 | 规范取值 |
| :--- | :--- |
| **所属项目** | **EpochFS（纪元工作区）** —— 面向编码智能体的版本化与可溯源工作区系统 |
| **Run ID / 交付定位** | `run-20261119-004800` / 双人工程协同与 GitHub 治理实施总纲（**纯文档规范 `eng_doc`**，配套治理底座落位于 `.github/` 与根目录 `AGENTS.md`，本册不直接编写业务 Rust 源码） |
| **GitHub 远端主仓** | `https://github.com/TlTlsky/EpochFS.git`（唯一受保护主干分支 `refs/heads/main`） |
| **全周期时间预算** | **`2026-11-17` 至 `2026-12-11`（含首尾共 25 个自然日）**（其中 `M0` 为 `2026-11-17 ~ 2026-11-18`） |
| **本轮研发交付窗口** | **`2026-11-19` 至 `2026-12-11`（含首尾共 23 个自然日）**（覆盖 `M1 ~ M5`） |
| **团队编制与工时假设** | `[H]` 双人协作：**成员 A（队长 `@TlTlsky`）约 `65%` 有效工时 : 成员 B（队友 `@lmz-666-lmz`）约 `35%` 有效工时**（均具备本仓库 Write 权限） |
| **功能冻结与例外窗口** | **`2026-12-04 24:00`（`G3`）冻结全部 `crates/*` 核心实现与 CLI 接口**；`[P1-Stretch]` 独立目录 `viewer/` 为唯一显示层冻结例外项（开发窗口 `12-05 ~ 12-07`，`12-07 24:00` 强制封口） |
| **关联文件与分册** | [README.md](../README.md)、[总体方案规划书](./00_PROPOSAL_MASTER.md)、[分册一](./01_VFS_AND_ATTRIBUTION.md)、[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md)、[分册三](./03_READSET_KNOWLEDGE_SECURITY.md)、[分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md)、[AGENTS.md](../AGENTS.md) |

> **分类与真实性基准**：本文档沿用全套设计的四级标签约定——`[R-赛题硬要求]`、`[C-已确认约束]`、`[D-候选设计]` 与 `[H-待验证假设]`。文中严格区隔“本轮协同底座离线沙箱实测范围”与“未来 `M1 ~ M5` 真人 GitHub 协同及真实 FUSE 挂载验收条款”，不在当前阶段虚构任何尚未执行的系统跑分或远端实测记录。

---

## 1. 双人 `65:35` 编制假设与 `2026-11-19 ~ 2026-12-11`（23 自然日）分阶段独立交付矩阵

### 1.1 双时间窗口口径、工时配比假设 `[H]` 与长期职责切分 `[C]`

为消除重复计日歧义并让排期贴合双人真实投入强度，本规范锁定如下双口径时间账本与长期分工边界：

1. **统一时间预算双口径**：
   - **全周期预算**：**`2026-11-17` 至 `2026-12-11`（含首尾共 25 个自然日）**。其中 `M0`（`2026-11-17 ~ 2026-11-18`，2 天）用于需求拆解、架构冻结与本协同工程底座落地。
   - **本轮起算剩余研发与交付窗口**：**`2026-11-19` 至 `2026-12-11`（含首尾共 23 个自然日）**，完整覆盖 `M1`（4 天）、`M2`（9 天）、`M3`（3 天）、`M4`（4 天）、`M5`（3 天）。
2. **双人 `65:35` 工时假设 `[H]` 与成员定位**：
   - **成员 A（队长 `@TlTlsky`，预计投入总有效工时约 `65%`）**：主责高耦合系统底层与存储恢复主干，具体涵盖：
     - `crates/epoch-fuse`：基于 `fuser` 的 Loopback-Backed FUSE 文件拦截、`InodeTable` 与 `OpenHandleTable` 双栅栏、检查点 `vfs_op_gate` 排空栅栏、`mount_gen` 恢复代际隔离（`-ESTALE` 拦截旧句柄）、`GitLockMonitor`（`.git/*.lock` 事务锁保护）；
     - `crates/epoch-core` 存储、并发与恢复主干：整文件 `BLAKE3` CAS 两阶段写入与分级 `zstd`（`cas.rs`）、SQLite WAL `synchronous=FULL` 单协程事务协调（`wal_store.rs`）、纪元 DAG 与 Keyframe（`epoch_dag.rs`）、五大并发冲突场景 `C1~C5` 与三大策略（`concurrency.rs`）、仅清内部 `cas/staging/*.part` 崩溃恢复状态机（`recovery.rs`）、五阶段可中断 `restore` 与硬链 CoW `fork`（`restore_fork.rs`），**并随存储/恢复功能同步交付与分册四严格同名的确定性故障注入钩子 `EPOCH_FAULT_POINT` 与恢复断言日志（`fault_point.rs`）**；
     - `crates/epoch-cli` 写路径管理命令：`mount`、`checkpoint`、`restore`、`fork` 及 `[P1]` `gc`；
     - **`M1` 主牵头 `[HV-01]`**：验证 `Antigravity` 及 `git`/`cargo`/`pytest` 在最小 FUSE 挂载目录中的连通性。
   - **成员 B（队友 `@lmz-666-lmz`，预计投入总有效工时约 `35%`）**：主责相对独立的上层逻辑子模块、归因验证与定量评测基础设施，具体涵盖：
     - **`M1` 独立牵头 `[HV-02]` 与无系统依赖基线脚本**：**不等待成员 A 的 FUSE 挂载完工**，率先独立构建并实测 `epoch run` 会话信标、普通用户权限下 `/proc/<pid>/stat` 读取与 `cgroup v2` 委派探测及 `Mode-Minimal` 降级“用户 + 2 会话 + $\ge 2$ 工具”受控实验；同时完成无 EpochFS 依赖的 **裸 `ext4`（`bare_ext4`）基准测量脚本与交叉读写 Ground-Truth 发生器**；
     - **`M2` 逻辑子模块与渐进式评测接入**：主责 `crates/epoch-core` 中的 **`ReadSet` 去噪记录器（`readset.rs`）、`KnowledgeArtifact` 反向依赖失效引擎（`knowledge.rs`）与敏感文件分类器（`security_filter.rs`）**；主责 `crates/epoch-cli` 启动/只读查询子命令（`run`、`history`、`diff`、`audit`、`knowledge`）及可选增强 `crates/epoch-ebpf`；随成员 A 暴露 `EPOCH_FAULT_POINT` 同步接入 `scripts/fault_inject.sh`、`scripts/test_all.sh` 与六维基准复核脚本；
     - **受门禁管控的 `[P1-Stretch]` 显示层例外项 `viewer/`**：见 `1.3` 节三大准入前提与强制裁剪边界。
3. **权限与账号绑定说明**：队长 `@TlTlsky` 已在 GitHub 仓库为成员 B（`@lmz-666-lmz`）授予 `Write` 权限，全仓 `.github/CODEOWNERS`、`.github/zone_ownership.json`、`AGENTS.md` 及文档已统一绑定双方真实 GitHub 账号。

### 1.2 `M1 ~ M5` 分阶段独立交付矩阵与进度波动解耦预案

表 1-1 将剩余 23 个自然日拆解为五个可独立闭环、跨人阻塞最小化的交付阶段，明确各自预计人时区间（按约 65:35 比例分配弹性区间）、独立闭环交付物、前置依赖与滞后止损应对。

| 阶段与窗口（天数） | 成员 A（`65%`）预计人时 & 独立闭环交付物 | 成员 B（`35%`）预计人时 & 独立闭环交付物 | 跨人前置依赖与解耦方式 | 一方进度波动时的解耦处置预案 & 阶段退出门禁 |
| :--- | :--- | :--- | :--- | :--- |
| **`M1`**<br>`11-19 ~ 11-22`<br>（4 天） | **预计投入：`20 ~ 26 人时`**<br>1. 通过 `contract/*` PR 初始化四模块 Workspace 及公共 `types.rs`/`traits.rs`/`schema.sql`；<br>2. 搭建基础 `fuser` Loopback 挂载骨架；<br>3. **主牵头 `[HV-01]`**：在挂载点实测 `Antigravity` 与 `git`/`cargo`/`pytest` 调用链连通。 | **预计投入：`11 ~ 14 人时`**<br>1. **不等待 FUSE 完工，独立牵头 `[HV-02]`**：实测 `epoch run` 管道锚点、`/proc/<pid>/stat` 与 `cgroup v2` 权限并跑通 `Mode-Minimal` 受控原型；<br>2. 搭建无 EpochFS 依赖的 `scripts/check_env.sh`、**裸 `ext4` 基线脚本与交叉读写 Ground-Truth 生成器**；<br>3. 完成真人 GitHub（`@TlTlsky` 与 `@lmz-666-lmz`）三态直推与契约 PR 合入实测记录。 | B 的 `[HV-02]` 与裸 `ext4` 脚本**零阻塞依赖** A 的 FUSE 代码；双方仅在 `11-22` 前通过一次小型 PR 锁定 `traits.rs`/`schema.sql`。 | **若 A 的 `[HV-01]` 受 IDE 宿主代理阻断**：立即触发 **`CL1`（`11-22 24:00`）**，固定采用 `epoch run` 启动受控 CLI 智能体主路径推进。<br>**若 B 探测无 `CAP_BPF`/`cgroup` 委派**：立刻止损锁定 `Mode-Minimal`。<br>**门禁 `G1`**：双权限受控归因、挂载工具链连通及 GitHub 三态真实流水线均留证通过。 |
| **`M2`**<br>`11-23 ~ 12-01`<br>（9 天） | **预计投入：`42 ~ 56 人时`**<br>1. `11-23~25`：`cas.rs` 两阶段原子发布、`wal_store.rs` WAL (`FULL`)、突发合并状态机；<br>2. `11-26~28`：`restore_fork.rs` 五阶段可中断恢复与 CoW 断链、`.git/*.lock` 感知、`cmd_{mount,checkpoint,restore,fork}.rs`；<br>3. `11-29~12-01`：`C1~C5` 并发与双栅栏、`recovery.rs` 仅清 `cas/staging/`、**同步交付 `fault_point.rs`（`EPOCH_FAULT_POINT`）与恢复断言日志**。 | **预计投入：`23 ~ 30 人时`**<br>1. `11-23~26`：基于 SQLite 独立交付 `security_filter.rs`（`H-03`）、`readset.rs`（`H-01` 含可空 `read_at_epoch` 与 `hash_verified`）与 `knowledge.rs`（`H-02` 同事务传播）；<br>2. `11-27~29`：交付 `cmd_{run,history,diff,audit,knowledge}.rs` 与可选 `epoch-ebpf`，先用模拟事件单测跑通共享夹具；<br>3. `11-29~12-01`：随 A 暴露 `EPOCH_FAULT_POINT` 接入 `scripts/fault_inject.sh`（`FI-01~07`）与六维评测脚本核验。 | 双方基于 `M1` 冻结的 `H-01 ~ H-04` Trait 各自在 `zone_a`/`zone_b` 独立单测；B 于 `11-28` 起渐进接入 A 的 FUSE 读钩子与 `EPOCH_FAULT_POINT`。 | **若 A 的并发 `C1~C5` 调试超期**：优先保证 `Shadow-Diverge`/`Strict-CAS` 与 `H-01~H-04` 契约稳定，立即延后或裁撤 `[P1] gc`。<br>**若 B 的 `epoch-ebpf` 编译遇阻**：立即冻结降级至 `Mode-Minimal`，全力保障 `readset.rs`/`knowledge.rs` 与 `fault_inject.sh`。<br>**门禁 `G2`（`12-01`）**：`cargo test --workspace` 全绿，`FI-01~05` 与共享夹具单测全通，同步执行 **`CL2` 预检**。 |
| **`M3`**<br>`12-02 ~ 12-04`<br>（3 天） | **预计投入：`14 ~ 19 人时`**<br>1. 主导 `S2`/`S3` 端到端贯通与 `FI-04`/`[HV-04]` 实机排空压测；<br>2. 修复真实挂载下暴露的句柄/锁竞态；<br>3. 仅当 P0 已于 `12-02` 前稳妥收口时合入 `[P1]` `build-bypass` 与 `epoch gc`。 | **预计投入：`8 ~ 11 人时`**<br>1. 使用同一组 `fixtures/handover_trace_v1.jsonl` 在**真实 FUSE 挂载**上贯通 `S1`/`S4`（含反例 `N1`/`N2`）；<br>2. 跑通 `scripts/test_all.sh` 与 `scripts/demo_e2e.sh` 自动化全通演示；<br>3. 固化 `epoch history --json`、`epoch knowledge list`、`epoch audit --export` 导出格式。 | M3 为双人集中联调期，全部跨区接口微调均走快速异人 Review PR。 | **若 `12-03` 联调仍有 P0 Bug**：立即触发 **`CL2` 终断（`12-04 24:00`）**，砍掉全部 `[P1]`（`build-bypass`/`gc`）与 `[P2]` 扩展代码及 `viewer/` 申请资格，全员保 `P0` + `S1~S4`。<br>**门禁 `G3`（`12-04 24:00`）**：**冻结全部 `crates/*` 核心代码与 CLI 接口**。 |
| **`M4`**<br>`12-05 ~ 12-08`<br>（4 天） | **预计投入：`18 ~ 24 人时`**<br>1. 仅针对评测暴露的稳定性/崩溃 Bug 修复（严禁新增内核功能）；<br>2. 协同排查 `FI-01~07` 故障注入与梯度压测瓶颈，关闭 `[HV-03]`/`[HV-04]`；<br>3. 核验核心数据一致性（`RPO=0`、零悬空对象）。 | **预计投入：`10 ~ 14 人时`**<br>1. 主导运行 `scripts/run_benchmarks.sh`（裸 `ext4` $\ge 3$ 推荐 5 次重复）、交叉读写 Ground Truth 与 `plot_benchmarks.py` 出图；<br>2. 产出全部原始数据与图表至 `artifacts/eval/<eval_run_id>/`；<br>3. **条件准入项 `[P1-Stretch]`**：仅满足三大前提时于 `12-05 ~ 12-07` 开发 `viewer/`，**`12-07 24:00` 强制封口**。 | A 冻结修复 Bug 与 B 跑评测脚本互不冲突；`viewer/` 严格只读消费冻结后的 CLI JSON/JSONL，零侵入核心。 | **若极大规模梯度（`50k` 文件/`10k` Epoch）超时**：于 `12-07 24:00` 触发 **`CL3`** 降档最高一档或减重复轮次并如实披露，保核心 `D1~D5` 100% 全量完成。<br>**若 `M4` 评测需要 B 全力支援或 `12-07 24:00` `viewer/` 未收口**：立即整目录裁剪 `viewer/`。<br>**门禁 `G4`（`12-08`）**：原始日志、汇总 CSV 与图表全部产出。 |
| **`M5`**<br>`12-09 ~ 12-11`<br>（3 天） | **预计投入：`12 ~ 16 人时`**<br>1. 干净 WSL2 `ext4` 环境验证一键构建与 `demo_e2e.sh` 复现；<br>2. 终审技术报告系统设计与实测章节，核对 `[OQ-01]` 赛方最新打包格式；<br>3. 执行最终交付物归档校验。 | **预计投入：`6 ~ 9 人时`**<br>1. 核对技术报告中全部量化表、统计量与 `figures/` 图表对应；<br>2. 录制端到端高清演示视频（展示 `S1~S4` 与 CLI/可选只读面板）；<br>3. 执行洁净环境四件套独立复现走查。 | 仅基于已产出数据与冻结源码封板，不碰高风险代码改动。 | 无延期余量；最迟 `12-10 20:00` 完成四件套打包预演，确保 **`2026-12-11`（`G5`）硬死线**准时提交。 |

### 1.3 `2026-12-04 24:00`（`G3`）功能冻结与 `[P1-Stretch]` `viewer/` 例外准入约束

```mermaid
flowchart LR
    G2["G2 12-01 核心闭环通过"] --> M3["M3 12-02 至 12-04 联调 S1 至 S4"]
    M3 --> G3{"G3 12-04 24:00 冻结 crates/* 与 CLI"}
    G3 -->|"条件1 核心 S1-S4 连续全通"| C1["检查条件2 六维与故障脚本试跑通过"]
    G3 -->|"核心尚存未解阻塞"| DROP["裁剪 P1 与 viewer 保 P0 稳定性"]
    C1 -->|"条件2 满足"| C2["检查条件3 成员 B 具备富余独立工时"]
    C1 -->|"试跑受阻"| DROP
    C2 -->|"三大前提全满足"| VIEW["12-05 至 12-07 独立窗口开发 viewer/"]
    C2 -->|"工时不足"| DROP
    VIEW --> CUTV{"12-07 24:00 强制封口评估"}
    CUTV -->|"已收口且不挤占 M4 评测"| KEEP["保留轻量只读 viewer/ 随包提交"]
    CUTV -->|"未收口或 M4 评测需支援"| TRIM["立即整目录裁剪 viewer/ 保 M5 封板"]
    DROP --> M4["M4 12-05 至 12-08 量化评测"]
    KEEP --> M4
    TRIM --> M4
    M4 --> M5["M5 12-09 至 12-11 封板提交 G5"]
```

图 1-1：核心功能冻结（`G3`）与 `[P1-Stretch]` `viewer/` 唯一显示层例外准入决策流

1. **冻结范围与唯一例外口径**：
   - **`2026-12-04 24:00`（`G3`）** 严格冻结全部 **`crates/*` 核心实现、SQLite Schema 与 CLI 接口签名**；此时间点之后仅允许修复评测发现的确定性崩溃或数据一致性缺陷，严禁新增核心功能或改动 CLI 参数。
   - **唯一显示层冻结例外项**：独立目录 `viewer/`（定位为 `[P1-Stretch]`，与仍属 `[P2]` 纯架构预留的 `TaskHandoffBundle`、MCP 工具封装及 Socket 服务严格区分）允许在 **`12-05 ~ 12-07`** 作为非核心展示层独立推进。
2. **启动三大硬性准入前提**（缺一不可）：
   - **前提一**：`12-04` 前核心场景 `S1 ~ S4` 全链路脚本连续通过；
   - **前提二**：六维量化评测脚本（`scripts/run_benchmarks.sh`）与故障注入脚本（`scripts/fault_inject.sh`）已在冻结代码上完整试跑一轮确认数据管线无阻；
   - **前提三**：成员 B 在留足 `M4` 正式多轮评测与出图工时后，仍拥有富余独立工时。
3. **强制封口与数据源红线**：
   - `viewer/` 必须在 **`2026-12-07 24:00` 强制封口**；若到期未稳定收口或只要 `M4` 正式评测跑分需要成员 B 支援，**立即裁剪 `viewer/`**，确保 **绝不挤占 `M5`（`12-09 ~ 12-11`）封板期**。
   - **已承诺结构化导出约束**：最小可用版 `viewer/` **仅消费既有设计规格已承诺结构化输出的三个 CLI 接口**：
     1. `epoch history --json`（纪元时间线与主体触发摘要）
     2. `epoch knowledge list`（结构化 `--json` 知识状态与 `STALE` 因果清单）
     3. `epoch audit --export <jsonl>`（六要素归因事件流）
     **严禁事项**：① 严禁消费或假定当前未承诺 `--json` 输出的 `epoch diff`；② 严禁绕过 CLI 直接耦合读取 `~/.epochfs/workspaces/<ws_uuid>/meta.sqlite` 私有表。

---

## 2. 跨模块四大运行期交接契约（`H-01 ~ H-04`）与共享夹具规范

### 2.1 双线模块化交接拓扑图

```mermaid
flowchart TD
    subgraph SG_A["成员 A 主责模块 (zone_a: 65%)"]
        FUSE["crates/epoch-fuse: VFS 拦截与双栅栏"]
        CAS["crates/epoch-core/src/cas.rs 与 restore_fork.rs"]
        WAL["crates/epoch-core/src/wal_store.rs (SQLite WAL 事务)"]
        FP["crates/epoch-core/src/fault_point.rs (EPOCH_FAULT_POINT)"]
    end

    subgraph SG_B["成员 B 主责模块 (zone_b: 35%)"]
        RS["crates/epoch-core/src/readset.rs (ReadSetRecorder)"]
        KA["crates/epoch-core/src/knowledge.rs (KnowledgeInvalidator)"]
        SEC["crates/epoch-core/src/security_filter.rs (SensitivePolicy)"]
        CLIB["crates/epoch-cli: history / knowledge / audit 与评测脚本"]
        VIEW["viewer/ (P1-Stretch 12-05 至 12-07 例外)"]
    end

    FUSE -->|"H-01: read 返回实际字节定版本 (允许 read_at_epoch 为 NULL)"| RS
    WAL -->|"H-02: 同写事务 COMMIT 前同步失效 VALID 到 STALE"| KA
    CAS -->|"H-03: 归档与 restore/fork 敏感判定"| SEC
    FUSE -->|"H-03: 敏感审计脱敏标识"| SEC
    FP -->|"H-04: 统一变量 EPOCH_FAULT_POINT 注入故障"| CLIB
    CLIB -->|"H-04: history --json / knowledge list / audit --export"| VIEW
```

图 2-1：成员 A 与成员 B 跨模块四大运行期交接契约（`H-01 ~ H-04`）交互拓扑图

### 2.2 `H-01 ~ H-04` 运行期接口、精确时点与降级契约总表

公共 Trait 与传递数据结构统一定义于契约区文件 `crates/epoch-core/src/traits.rs` 与 `crates/epoch-core/src/types.rs`（对齐 [分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §1.2–1.3 与 [分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §1.2–2.3）。

| 契约编号 | 调用方 / 被调方 | Rust 核心接口签名（`crates/epoch-core/src/traits.rs`） | 输入与输出（I/O） | 精确调用时点与状态红线 | 失败 / 无法核验降级行为 | 联调截止日 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`H-01`** | **调用方**：`crates/epoch-fuse`（成员 A）<br>**被调方**：`crates/epoch-core::readset`（成员 B） | `on_open_intent(fh, principal, sess, task, path)`<br>`on_read_bytes_returned(ReadConfirmInput) -> Result<ReadConfirmAck, CoreError>`<br>`flush_session_readset(tx_opt, session_id) -> Result<usize, CoreError>` | **输入**：`ReadConfirmInput`（含 `rel_path`, `fh`, `offset`, `bytes_returned`, `blob_hash: Option<String>`, `hash_verified: bool`, `read_at_epoch: Option<u64>`, `mono_ts_ns`, `wall_ts_ns`）<br>**输出**：合并去噪后的 `ReadConfirmAck` | 1. **按实际返回字节定版本**：`open` 仅建句柄意图，**严禁在 `open` 时锁死可能过期的内容哈希**；必须在 `read`（或映射页加载）向调用方实际返回字节时，按该批返回字节所属真实版本入账；<br>2. **未封存写突发窗口**：若文件已改写且已确认新 `blob_hash`，但自动微纪元尚在 250 ms 静默合并窗等待封存、尚无已提交 `EpochID`，**允许 `read_at_epoch` 为空（Rust `Option<u64>` / SQLite `INTEGER NULL`），严禁错挂旧纪元**；<br>3. **未知哈希红线**：无法核验哈希时置 `hash_verified = false`（SQLite `0`，允许 `blob_hash` 为 `NULL`）；**`hash_verified = false` 仅作审计与覆盖率统计，严禁绑知识；`hash_verified = true` 但 `read_at_epoch IS NULL` 时，执行 `knowledge record` 绑知识前须先触发挂起突发同步封存并核实目标文件在已提交纪元中仍为该 `blob_hash` 后方可绑定（封存前已被覆写则拒绑）**。 | SQLite 暂忙时内存缓存意图待 `flush`/`release` 或下个排空点重试（`E_READSET_SYNC_RETRY`）；无法确认内容哈希时安全降级写 `hash_verified = false`，绝不阻断客户端标准 `read(2)` 返回。 | **`M2` `11-28`**（模拟单测 `11-26`，真实挂载收口 `12-01`） |
| **`H-02`** | **调用方**：`crates/epoch-core::wal_store`（成员 A）<br>**被调方**：`crates/epoch-core::knowledge`（成员 B） | `propagate_invalidation(&self, tx: &rusqlite::Transaction<'_>, committed_epoch: u64, branch_id: &str, actor_principal: &str, mono_ts_ns: u64, net_changes: &[NetFileChange]) -> Result<InvalidationReport, CoreError>` | **输入**：已开启的 WAL 写事务 `&Transaction`、新纪元 ID、分支、致变主体与净文件变更集 `net_changes`<br>**输出**：`InvalidationReport`（含新转入 `STALE` 的 `artifact_id` 列表） | **同事务 `COMMIT` 前同步失效**：必须在产生工作树内容实质变更（普通写入、`restore`、`fork`、Git 变更 `GIT_BOUNDARY`）的**同一个 SQLite WAL 写事务（`BEGIN IMMEDIATE`）内、执行 `COMMIT` 之前**同步调用完成 `knowledge_artifacts` 与 `can_fast_revalidate` 状态更新（严禁改为 `COMMIT` 后异步通知）；纯 `mtime`/`chmod` 变更由哈希对比守卫过滤跳过。 | 若本接口报错或写事务因任何异常回滚，**整事务原子回滚，关联 `KnowledgeArtifact` 必须原样保持变更前状态（如 `VALID`）**，杜绝“纪元未落盘但知识误失效”或“文件已变但知识暂留 `VALID`”。 | **`M2` `11-29`**（事务单测 `11-27`，挂载联调 `11-29`） |
| **`H-03`** | **调用方**：`crates/epoch-core::{cas, restore_fork}` & `epoch-fuse`（成员 A）<br>**被调方**：`crates/epoch-core::security_filter`（成员 B） | `classify_for_cas(&self, rel_path: &str, head_sample: Option<&[u8]>) -> SensitiveAction`<br>`decide_on_restore(&self, rel_path: &str, local_exists: bool) -> RestoreSensitiveDecision`<br>`decide_on_fork(&self, rel_path: &str) -> ForkSensitiveDecision` | **输入**：相对路径与可选前 4 KiB 头部采样<br>**输出**：是否拒写明文至 CAS（改写 `REDACTED_SENSITIVE:<keyed_digest>`）、`restore` 是否保留本地文件并提示、`fork` 是否跳过明文拷贝并告警 | 1. 写入 `cas/staging/` 前先行判定，命中则零明文落盘 CAS；<br>2. `restore` Phase 1/4 逐路径判定保留本地现存敏感文件并输出 `[PROTECTED]` 提示；<br>3. `fork` 物化前判定跳过明文拷贝并打印警告。 | 规则引擎或私有盐初始化异常时 **Fail-Closed 拒绝挂载启动**（`E_POLICY_INIT`），防止敏感凭据因规则未加载而意外明文入库；`.env.example`/`.sample`/`.template` 等白名单显式放行。 | **`M2` `11-25`**（与 `cas.rs` 首轮同步闭环） |
| **`H-04`** | **故障钩子**：`fault_point.rs`（A） $\rightarrow$ `fault_inject.sh`（B）<br>**导出契约**：`cmd_{history,knowledge,audit}`（B） $\rightarrow$ 评测 / `viewer/`（B） | `maybe_trigger_fault_point(point_id: &str)`（读取环境变量 **`EPOCH_FAULT_POINT`**）<br>CLI 契约：`epoch history --json`、`epoch knowledge list --json`、`epoch audit --export <jsonl>` | **输入**：`EPOCH_FAULT_POINT` 靶点名或 CLI 查询参数<br>**输出**：触发确定性崩溃中断；或标准 JSON/JSONL 流 | 1. 故障注入环境变量全仓唯一锁定 **`EPOCH_FAULT_POINT`**（严禁使用异名）；<br>2. 仅在 `--features fault-injection` 测试编译时激活；<br>3. 结构化导出字段在 `M3` 定稿并于 `12-04 24:00`（`G3`）冻结，**不含未承诺 `--json` 的 `epoch diff`**。 | 非测试编译的 Release 主二进制中注入钩子为空操作（Zero-Overhead），绝不响应环境变量意外中断服务；`viewer/` 遇到空输出或非零退出码仅提示离线/无数据，不直连 `meta.sqlite`。 | **`M2` `11-29`**（钩子可用）；**`M3` `12-03`**（JSON 冻结） |

> **关键数据结构约束同步提示**：为支撑 `H-01` 的未封存写突发窗口与降级审计边界，[分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §1.4 的 Rust `ReadEntry` 与 SQLite `read_set_entries` DDL 统一采用 `read_at_epoch: Option<u64>`（`INTEGER NULL`）、`hash_verified: bool`（`INTEGER NOT NULL CHECK (hash_verified IN (0, 1))`）与 `blob_hash: Option<String>`（`TEXT NULL CHECK (hash_verified = 0 OR blob_hash IS NOT NULL)`），确保跨模块类型零摩擦。

### 2.3 `H-01` 知识绑定前同步封存与 `H-04` 统一注入点命名细节

1. **未封存写突发记录绑定知识的同步封存协议（`H-01` 延伸）**：
   - 当智能体在静默合并窗（$W_{quiet} = 250\text{ ms}$）内刚读到新文件内容并产生了一条 `hash_verified = true` 且 `read_at_epoch IS NULL` 的 `ReadEntry` 后立即执行 `epoch knowledge record --from-readset` 时：
   - 成员 B 实现的 `cmd_knowledge` / `knowledge.rs` **必须先通过控制面通知成员 A 的存储协调器强制刷新当前挂起写突发（Flush Pending Burst）提交为正式 `EpochID`**，随后核查目标文件在最新已提交分支头部 `branch_head_state` 中的 `blob_hash` 是否仍等于该 `ReadEntry.blob_hash`：
     - **仍一致**：回填或关联最新已提交 `EpochID` 并顺利绑定写入 `knowledge_artifacts` / `knowledge_deps`；
     - **已被后续并发写入再度覆写**：拒绝使用该已过期的未封存瞬态内容绑定知识，返回 `E_READSET_STALE_UNCOMMITTED` 并提示重新读取最新版本。
2. **`EPOCH_FAULT_POINT` 确定性靶点清单（`H-04`）**：
   - `cas_staging_half_written`：对应 `FI-02`，向 `cas/staging/<uuid>.part` 写入 50% 后立即中止；
   - `wal_before_commit`：对应 `FI-03` 及反例 `N2`，在写入 WAL 事务帧并执行完 `H-02` 逻辑后、`COMMIT` 落盘之前中断；
   - `restore_materialize_halfway`：对应 `FI-05`，在 `epoch restore` 落盘 `locks/restore_intent.json` 且物化至第 50% 文件时中断；
   - `checkpoint_drain_delay_ms:<ms>`：对应 `FI-04`，在活动写入线程中注入可控排空延迟用于验证 `DRAIN_TIMEOUT_MS` 与截点隔离。

### 2.4 共享标准夹具 `fixtures/handover_trace_v1.jsonl` 规范与正反例序列

`fixtures/handover_trace_v1.jsonl` 归属 `contract_zone`（成员 A 与 B 共管，任何修改须经 PR 异人审核）。每行为一个自包含的 JSON 对象，采用 **两步验证法** 驱动跨模块验收：

- **两步验证法（Two-Stage Verification）**：
  1. **Step 1（`M2` 阶段 — 无 FUSE 依赖模拟事件单测）**：在 `crates/epoch-core` 集成测试中读取 `fixtures/handover_trace_v1.jsonl`，绕过 `/dev/fuse` 内核驱动，直接通过 `ReadSetRecorder`、`wal_store` 事务及 `KnowledgeInvalidator` 依次重放记录并校验全部 `assert` 断言，确保模块级契约在无内核挂载权限的 CI 沙箱下亦可 100% 运行。
  2. **Step 2（`M2` 末至 `M3` — 真实 FUSE 挂载端到端贯通）**：在 WSL2 原生 `ext4` 上启动真实 `epoch mount`，驱动将同一份夹具翻译为真实的 `open`/`write`/`read`/并发覆写/`epoch knowledge`/故障事务控制，检验 `meta.sqlite` 实际落盘行与预期完全一致。

以下完整定义 **正常流 `NORM-01`** 及两个强制反例 **反例 `N1`（`NEG-N1`）** 与 **反例 `N2`（`NEG-N2`）** 的标准 JSONL 序列与断言规格：

```json
{"case_id":"NORM-01","seq":1,"actor":"tx_coord","op":"seed_commit","rel_path":"app/session.rs","blob_hash":"1111111111111111111111111111111111111111111111111111111111111111","epoch_id":10,"principal_id":"user:dev:s0"}
{"case_id":"NORM-01","seq":2,"actor":"fuse_mock","op":"open_intent","fh":1,"rel_path":"app/session.rs","principal_id":"agent:antigravity:s1","session_id":"sess-norm","task_id":"t-norm"}
{"case_id":"NORM-01","seq":3,"actor":"fuse_mock","op":"read_bytes","fh":1,"rel_path":"app/session.rs","offset":0,"bytes_returned":256,"actual_blob_hash":"1111111111111111111111111111111111111111111111111111111111111111","hash_verified":true,"read_at_epoch":10}
{"case_id":"NORM-01","seq":4,"actor":"fuse_mock","op":"dirty_burst_write","rel_path":"app/session.rs","new_blob_hash":"2222222222222222222222222222222222222222222222222222222222222222","committed":false,"principal_id":"user:dev:s0"}
{"case_id":"NORM-01","seq":5,"actor":"fuse_mock","op":"read_bytes","fh":2,"rel_path":"app/session.rs","offset":0,"bytes_returned":264,"actual_blob_hash":"2222222222222222222222222222222222222222222222222222222222222222","hash_verified":true,"read_at_epoch":null,"session_id":"sess-norm","task_id":"t-norm"}
{"case_id":"NORM-01","seq":6,"actor":"cli","op":"knowledge_record","artifact_id":"KA-NORM","kind":"risk_analysis","session_id":"sess-norm","task_id":"t-norm","trigger_sync_burst_seal":true}
{"case_id":"NORM-01","seq":7,"actor":"assert","assert_kind":"readset_and_knowledge","expected":{"read_entry_epoch_before_seal":null,"sealed_epoch_id":11,"artifact_status":"VALID","dep_blob_hash":"2222222222222222222222222222222222222222222222222222222222222222"}}
{"case_id":"NORM-01","seq":8,"actor":"tx_coord","op":"tx_write_and_commit","rel_path":"app/session.rs","old_hash":"2222222222222222222222222222222222222222222222222222222222222222","new_hash":"3333333333333333333333333333333333333333333333333333333333333333","epoch_id":12,"principal_id":"user:dev:s0","call_h02_before_commit":true}
{"case_id":"NORM-01","seq":9,"actor":"assert","assert_kind":"invalidation_committed","expected":{"artifact_id":"KA-NORM","status":"STALE","caused_by_epoch":12,"trustworthy_for_current_head":false}}

{"case_id":"NEG-N1","seq":1,"actor":"tx_coord","op":"seed_commit","rel_path":"app/config.rs","blob_hash":"aaaa000000000000000000000000000000000000000000000000000000000001","epoch_id":20,"principal_id":"user:dev:s0"}
{"case_id":"NEG-N1","seq":2,"actor":"fuse_mock","op":"open_intent","fh":101,"rel_path":"app/config.rs","principal_id":"agent:antigravity:s1","session_id":"sess-n1","task_id":"t-n1"}
{"case_id":"NEG-N1","seq":3,"actor":"tx_coord","op":"concurrent_write_commit","rel_path":"app/config.rs","old_hash":"aaaa000000000000000000000000000000000000000000000000000000000001","new_hash":"bbbb000000000000000000000000000000000000000000000000000000000002","epoch_id":21,"principal_id":"agent:codex:s2"}
{"case_id":"NEG-N1","seq":4,"actor":"fuse_mock","op":"read_bytes","fh":101,"rel_path":"app/config.rs","offset":0,"bytes_returned":512,"actual_blob_hash":"bbbb000000000000000000000000000000000000000000000000000000000002","hash_verified":true,"read_at_epoch":21}
{"case_id":"NEG-N1","seq":5,"actor":"assert","assert_kind":"h01_actual_read_version","expected":{"session_id":"sess-n1","rel_path":"app/config.rs","must_record_blob_hash":"bbbb000000000000000000000000000000000000000000000000000000000002","must_not_record_blob_hash":"aaaa000000000000000000000000000000000000000000000000000000000001","read_at_epoch":21,"hash_verified":true}}

{"case_id":"NEG-N2","seq":1,"actor":"tx_coord","op":"seed_commit","rel_path":"app/auth.rs","blob_hash":"cccc000000000000000000000000000000000000000000000000000000000001","epoch_id":30,"principal_id":"user:dev:s0"}
{"case_id":"NEG-N2","seq":2,"actor":"cli","op":"knowledge_record_explicit","artifact_id":"KA-N2","kind":"test_verdict","rel_path":"app/auth.rs","expected_blob_hash":"cccc000000000000000000000000000000000000000000000000000000000001","captured_epoch":30}
{"case_id":"NEG-N2","seq":3,"actor":"tx_coord","op":"tx_begin","intended_epoch_id":31,"rel_path":"app/auth.rs","old_hash":"cccc000000000000000000000000000000000000000000000000000000000001","new_hash":"dddd000000000000000000000000000000000000000000000000000000000002"}
{"case_id":"NEG-N2","seq":4,"actor":"tx_coord","op":"call_h02_in_tx","artifact_id":"KA-N2"}
{"case_id":"NEG-N2","seq":5,"actor":"tx_coord","op":"tx_fault_abort","fault_point":"wal_before_commit","action":"ROLLBACK"}
{"case_id":"NEG-N2","seq":6,"actor":"assert","assert_kind":"h02_rollback_preserves_valid","expected":{"head_epoch_id":30,"artifact_id":"KA-N2","status":"VALID","stale_reason_json":null,"trustworthy_for_current_head":true}}
```

- **反例及边界断言覆盖要点**：
  - **反例 `N1`（打开后、读取前文件被并发改写）**：即使 `fh=101` 在 `E#20` 时 `open`，由于 `H-01` 禁止在 `open` 锁死哈希并在 `read` 实际返回新内容 `bbbb...0002` 时入账，最终 `ReadSet` 必须记录新版本 `bbbb...0002` 与 `E#21`，严禁记录旧哈希 `aaaa...0001`；
  - **反例 `N2`（纪元写事务中途回滚）**：即使 `H-02` 已在事务内更新 `KA-N2` 临时行，由于事务在 `COMMIT` 前受 `EPOCH_FAULT_POINT=wal_before_commit` 或异常触发 `ROLLBACK`，回滚后数据库最高纪元仍为 `30` 且 `KA-N2` 保持 **`VALID`**；
  - **补充单测断言（`hash_verified = false` 禁绑知识）**：夹具套件同步附加一条 `hash_verified = false`、`blob_hash = null` 的读记录用例，断言 `epoch audit` 审计可见，但调用 `epoch knowledge record --from-readset` 时被严格排除或拒绑。

---

## 3. 三态自洽的 GitHub 线性协同工作流、路径全边界规则与主干回退规程

### 3.1 诚实说明 GitHub 原生机制边界与全量 PR Ruleset 升级路径

团队不依赖对 GitHub 托管规则的理想化误判，显式公开以下平台原生边界并给出确定性工程应对：

1. **GitHub 原生机制两大边界**：
   - **单分支路径粒度的服务端分化限制**：GitHub 原生 Branch Protection / Rulesets 对 `refs/heads/main` 只能统一设置“全部分支变更必须走 PR”或“允许拥有 Write 权限的成员直接推送”，**无法在服务端原生根据提交修改的文件路径，做到对“本人独占区直推”放行而仅对“契约区/对方区直推”拦截**。
   - **`CODEOWNERS` 双 Owner 与审核边界**：当同一契约路径（如 `.github/CODEOWNERS` 中的 `contract_zone` 模式置于 `zone_a` / `zone_b` 之后——遵循 `CODEOWNERS` 的 last-match-wins 后匹配覆盖规则使 `crates/*/Cargo.toml` 命中双 Owner）同时列出 `@TlTlsky @lmz-666-lmz` 时，GitHub 原生仅要求列表中的**任一** Code Owner 批准即可，并不自动强制“非作者异人批准”；且在不开启全量 PR Ruleset 时，直推可绕过 `CODEOWNERS`。
2. **三态自洽工程解决方案**：
   - 我们保留日常开发高效性（独占区支持快速快进直推 `main`），同时通过 [`.github/scripts/ci_guard.py`](../.github/scripts/ci_guard.py) 在 **本地 `pre-push`、云端 `pull_request`、云端 `push (main)`** 三个运行状态构成闭环状态机，由脚本确定性核验线性和路径边界，由云端巡检针对契约/跨区提交核验关联 Squash Merge PR 证据。
3. **随时一键开启全量 PR Ruleset 的升级路径**：
   - 若冲刺期希望完全关闭直接向 `main` 推送的通道（例如接近 `G3` 冻结前或人员扩展至 3 人以上），队长 `@TlTlsky` 随时可在 GitHub 仓库 `Settings -> Rules -> Rulesets -> New branch ruleset` 针对 `Default branch (main)` 启用：
     - 勾选 `Restrict deletions`、`Block force pushes` 与 **`Require linear history`**；
     - 勾选 `Require a pull request before merging`（设置 `Required approvals: 1`、勾选 `Require approval of the most recent reviewable push`、`Require review from someone other than the last pusher` 与 `Require review from Code Owners`）；
     - 勾选 `Require status checks to pass`（添加 `ci_guard / pr-gate`）。
   - 该开关为纯服务端配置升级，无需更改任何本地脚本或代码。

### 3.2 `refs/heads/main` 纯线性快进历史铁律与三态确定性状态机

```mermaid
flowchart TD
    DEV["开发者本地准备推送或提交 PR"] --> MODE{"目标引用与运行阶段"}

    MODE -->|"状态一: pre-push 到非 main 分支"| ALLOW_BR["本地直接放行推送至 PR 分支"]
    MODE -->|"状态一: pre-push 到 refs/heads/main"| LIN1{"检查是否非删除、快进且无合并提交 --min-parents=2"}
    LIN1 -->|"失败或含合并提交"| BLOCK1["本地拒绝推送 退出码 1"]
    LIN1 -->|"线性单亲"| WALK1["逐提交 git diff-tree -z --root -M 提取变更路径"]
    WALK1 --> ZONE1{"全批每条提交是否均仅属于本人独占区?"}
    ZONE1 -->|"否: 含 contract_zone / 对方区 / 混改 / 跨区 / unclassified"| BLOCK1_PR["本地拒绝直推 退出码 1 提示切分支走 PR"]
    ZONE1 -->|"是: 全为本人独占区"| PASS1["本地放行快进直推至 origin/main"]

    ALLOW_BR --> PR_CI["状态二: 云端 pull_request (ci_guard.py --mode pr)"]
    PR_CI --> PR_CHK["放行契约与跨区改动; 运行分区互斥自检 + L1 文档门禁 + 条件 Cargo 检查"]
    PR_CHK -->|"异人针对最新 Commit Approve 后 Squash Merge"| MAIN_PUSH

    PASS1 --> MAIN_PUSH["状态三: 云端 main-push 巡检 (ci_guard.py --mode main-push)"]
    MAIN_PUSH --> LIN2{"before..after 是否存在合并提交 --min-parents=2?"}
    LIN2 -->|"是 Evil Merge / 普通 Merge Commit"| ERR1["退出码 1 POLICY_VIOLATION"]
    LIN2 -->|"全单亲线性提交"| WALK2["逐提交提取改动路径并判断归属"]
    WALK2 -->|"提交仅含推送者本人独占区"| PASS3["退出码 0 巡检绿灯"]
    WALK2 -->|"提交触及契约 / 跨区 / 对方区 / 未分类"| API["查询 GitHub API /commits/sha/pulls"]
    API -->|"网络或权限异常"| ERR2["退出码 2 VERIFICATION_API_ERROR"]
    API -->|"查询成功"| PR_MATCH{"关联 PR 同时满足 merged_at 非空 且 base.ref 为 main 且 merge_commit_sha 等于 sha?"}
    PR_MATCH -->|"是"| PASS3
    PR_MATCH -->|"否: 越界无 PR 直推"| ERR1
```

图 3-1：GitHub 纯线性历史铁律与三态（`pre-push` / `pr` / `main-push`）协同状态机流程图

1. **前置铁律：纯线性快进历史（拦截 `--min-parents=2` 防 Evil Merge）**：
   - 所有拉取更新统一执行 **`git pull --rebase origin main`**（禁止 `git pull` 产生本地 Merge Commit）；所有 PR 合入统一使用 **Squash and merge**（生成单亲提交，禁止使用普通 Merge Commit）。
   - **安全机理**：传统单次 `diff` 检查若遇到含 2 个及以上父提交的合并提交（Evil Merge），可能因仅对比第一父节点或树冲突解决夹带而漏检 `Cargo.lock`、`schema.sql` 等暗改。因此**状态一与状态三均最先执行 `git rev-list --min-parents=2 <range>`**——一旦检出合并提交立即阻断，从构造上消除 Evil Merge 盲区。

2. **三态协同运行规范与退出码定义**：
   - **状态一：本地 `.git/hooks/pre-push`（`ci_guard.py --mode pre-push`）**：
     - **严苛读取 `stdin` 四元组**：严格按 Git `pre-push` 协议从标准输入 `stdin` 逐行读取 `<local_ref> <local_oid> <remote_ref> <remote_oid>`，绝不假设本地当前检出分支就是 `main`（从而封堵“本地停在 `main` 却执行 `git push origin topic:main`”或“在某分支执行 `git push origin HEAD:main`”的绕过漏洞）。
     - **目标分流**：仅当 `remote_ref == "refs/heads/main"` 时启动直推门禁；推向 `refs/heads/contract/*`、`refs/heads/feat/*`、`refs/heads/hotfix/*` 一律直接放行。
     - **逐提交严查（防“先改后撤”洗白）**：拦截全零 `local_oid` 删除主干、非快进更新及 `--min-parents=2` 合并提交；随后对 `remote_oid..local_oid` 内的**每一个提交 `sha`** 单独执行 `git diff-tree -z --root --no-commit-id --name-status -r -M <sha>`（采用 `-z` 避免中文/特殊文件名引号转义缺陷，`-M` 同时获取重命名源与目标双路径）。**只要任一中间提交触及 `contract_zone`、对方独占区、混改或 `unclassified`（即使后续提交又将其恢复原状），本地一律拦截拒绝（退出码 `1`）并提示发起短分支 PR**。
   - **状态二：云端 `pull_request` CI 检查（`ci_guard.py --mode pr`）**：
     - 允许修改 `contract_zone`、跨区文件与未分类新路径；
     - 自动执行三道质量检查：① `.github/zone_ownership.json` 非契约区互斥自检；② 仅针对 `git ls-files '*.md'` 受管文件的 Markdown 与 Mermaid L1 门禁；③ 当存在 `Cargo.toml` 时条件激活 `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`；
     - 契约与跨区 PR 须经**提交人之外的另一名成员（异人审核）**针对最新 Commit 批准（`APPROVED`）后再 **Squash Merge**。
   - **状态三：云端 `push` (`refs/heads/main`) 巡检（`ci_guard.py --mode main-push`）**：
     - 首先检查 `before..after` 不含合并提交（`--min-parents=2` 立即退出码 `1`）；
     - 逐提交提取 `diff-tree` 改动路径：仅改推送者本人独占区直接放行；若任一单亲提交 `sha` 触及 `contract_zone`、跨区、对方区或未分类路径，脚本请求 GitHub REST API **`GET /repos/{owner}/{repo}/commits/{sha}/pulls`**（支持离线测试注入 JSON），逐条核验至少存在一个关联 PR **同时满足三项硬判据**：
       1. **`merged_at != null`**
       2. **`base.ref == "main"`**
       3. **`merge_commit_sha == sha`**
       *(支持可选 `--require-peer-approval` 校验异人最新 `APPROVED` 审批；基础模式于 `M1` 用 GitHub 真实记录验收)*。
     - **确定性三态退出码表**：
       - **`0`**：线性无合并提交，且全部提交均遵守独占区规范或命中满足上述三判据的 Squash Merge PR；
       - **`1`（`POLICY_VIOLATION`）**：策略违规——包含合并提交、非快进更新、越界直推且 GitHub API 查询明确证实不存在满足三判据的合入 PR；
       - **`2`（`VERIFICATION_API_ERROR`）**：核验中断——遇到网络断连、请求超时、HTTP 403/5xx 或权限不足无法完成 GitHub API 核验（显式区隔于策略违规，提示重试检查权限而不误判作者作弊）。

### 3.3 `.github/zone_ownership.json` 优先级、整文件归区清单与路径全边界规则

为彻底消除路径通配符重叠歧义与“同一 Markdown 文件内分段划归不同作者”引起的自动化盲区，[`.github/zone_ownership.json`](../.github/zone_ownership.json) 实施以下无二义性的整文件判定逻辑：

1. **配置自检与四级判定优先级**：
   - **不变量自检**：加载规则时验证任意测试/变更路径不得同时命中 `zone_a` 与 `zone_b`；一旦发现配置重叠立即返回 `CONFIG_OVERLAP_ERROR`。
   - **判定优先级**：① **`contract_zone`（最高优先级）** $\rightarrow$ ② `zone_a` / `zone_b` 独占区 $\rightarrow$ ③ 任何未命中前三区的路径一律归入 **`unclassified`（等同契约区，严禁直推，必须走 PR）**。
   - *典型优先级效用*：`crates/epoch-fuse/Cargo.toml` 虽处于 `crates/epoch-fuse/**` 目录前缀下，但因先命中 `crates/*/Cargo.toml`，优先锁定为 `contract_zone`，防止单方擅自篡改 crate 依赖版本或 Workspace 特性开关。

2. **整文件归区清单表**：

| 路径分区 | 责任主体 / 准入规则 | 完整覆盖模式与精确整文件清单（按 `.github/zone_ownership.json` 锁定） |
| :--- | :--- | :--- |
| **`contract_zone`**<br>（最高优先级） | **双人共管**<br>**禁止直推 `main`**，一律走 `contract/<topic>` PR 经异人批准后 Squash Merge | - Workspace 与依赖锁定：根 `Cargo.toml`、`crates/*/Cargo.toml`、`Cargo.lock`<br>- 核心公共接口与建表： `crates/epoch-core/src/lib.rs`、`crates/epoch-core/src/schema.sql`、`crates/epoch-core/src/types.rs`、`crates/epoch-core/src/traits.rs`<br>- CLI 主入口与参数定义：`crates/epoch-cli/src/main.rs`、`crates/epoch-cli/src/cli_args.rs`<br>- 共享夹具与治理套件：`fixtures/**`、`.github/**`、`AGENTS.md`<br>- 整文件归属主文档：`README.md`、`docs/00_PROPOSAL_MASTER.md`、`docs/01_VFS_AND_ATTRIBUTION.md`、`docs/02_STORAGE_VERSIONING_CONCURRENCY.md`、`docs/03_READSET_KNOWLEDGE_SECURITY.md`、`docs/04_BENCHMARK_AND_DELIVERY_PLAN.md`、`docs/05_TEAM_AND_GITHUB_WORKFLOW.md` |
| **`zone_a`** | **成员 A（`@TlTlsky`）独占区**<br>仅 `@TlTlsky` 可线性快进直推 `main` | - `crates/epoch-core/src/cas.rs`、`wal_store.rs`、`epoch_dag.rs`、`concurrency.rs`、`recovery.rs`、`restore_fork.rs`、`fault_point.rs`<br>- `crates/epoch-fuse/**`<br>- `crates/epoch-cli/src/cmd_mount.rs`、`cmd_checkpoint.rs`、`cmd_restore.rs`、`cmd_fork.rs`、`cmd_gc.rs`<br>- 成员 A 个人日常开发手记目录：`docs/notes_a/**` |
| **`zone_b`** | **成员 B（`@lmz-666-lmz`）独占区**<br>仅 `@lmz-666-lmz` 可线性快进直推 `main` | - `crates/epoch-core/src/readset.rs`、`knowledge.rs`、`security_filter.rs`<br>- `crates/epoch-ebpf/**`<br>- `crates/epoch-cli/src/cmd_run.rs`、`cmd_history.rs`、`cmd_diff.rs`、`cmd_audit.rs`、`cmd_knowledge.rs`<br>- `scripts/**`、`benches/**`、`viewer/**`<br>- 成员 B 个人日常开发手记与评测手记目录：`docs/notes_b/**` |
| **`unclassified`** | **默认视同契约区**<br>**禁止直推 `main`** | 任何未匹配上述列表的新建文件、新增目录、测试夹具或临时脚本，须经 PR 评审或先经 PR 登记入 `.github/zone_ownership.json` 后生效 |

3. **特殊变更边界裁决**：
   - **主文档 vs 个人手记边界**：禁止在 `README.md` 或 `docs/00`~`docs/05` 主文件内部以章节切割归属；主文档整文件归 `contract_zone`。需要快速免 PR 提交阶段调试日志、压测草稿时，分别写至各自独占目录 `docs/notes_a/**` 与 `docs/notes_b/**`。
   - **跨区重命名 / 复制（`R*` / `C*`）**：`ci_guard.py` 解析 `diff-tree -z -M` 输出时将**源旧路径 `src` 与目标新路径 `dst` 同时纳入校验**。只要源路径或目标路径落入不同分区（如从 `docs/notes_a/` 移动到 `fixtures/`，或从 `zone_a` 重命名为 `zone_b`），一律判定为跨区变更拒绝直推，必须走 PR。
   - **单次/同批混改**：单提交或一次推送序列同时包含 `zone_a` 与 `zone_b` 文件时，本地 `pre-push` 拒绝直推并提示拆分为两次独占区提交或发起联合 PR。

### 3.4 与三态门禁完全自洽的 $\le 10$ 分钟主干破坏急救 SOP

当 `refs/heads/main` 上的云端 CI 出现红灯（编译/单测破坏、L1 文档报错或误触发 `POLICY_VIOLATION`）时，团队按以下标准化应急程序在 **10 分钟内** 恢复主干绿灯，**全过程与三态门禁 100% 自洽，绝不绕过或破坏审计链**：

| 时序窗口 | 操作步骤与负责人 | 标准命令行动作与门禁对齐规则 | 严禁红线 |
| :--- | :--- | :--- | :--- |
| **`T+0 ~ 1 min`** | **1. 广播暂停直推**（发现者） | 在协作频道发送 `[MAIN RED - PAUSE DIRECT PUSH]` 警报，双方立即停止向 `main` 发起直推。 | 严禁未通知队友情况下继续向 `main` 叠压新提交。 |
| **`T+1 ~ 2 min`** | **2. 同步并定位坏 SHA**（队长或致错者） | 执行 `git fetch origin main`，查看最新 GitHub Actions 报错日志，确认具体破坏构建/门禁的单一线性提交 `<bad_sha>` 及其所涉路径分区。 | 严禁盲目猜测前驱历史或手工覆盖文件掩盖问题。 |
| **`T+2 ~ 6 min`** | **3A. 情况一：坏提交仅涉本人独占区** | 由该独占区负责人执行：<br>`git checkout main && git pull --rebase origin main`<br>`git revert --no-edit <bad_sha>`<br>本地核验 `ci_guard.py --mode pre-push` 绿灯后执行 `git push origin main`。 | **严禁使用 `git reset --hard` + `git push --force`（或 `--force-with-lease`）抹除队友已推线性提交！** |
| **`T+2 ~ 6 min`** | **3B. 情况二：坏提交涉 `contract_zone` 或跨区** | 因契约区或跨区提交禁止直推，执行与三态门禁自洽的**紧急回退 PR**：<br>`git checkout -b hotfix/revert-<short_sha> origin/main`<br>`git revert --no-edit <bad_sha>`<br>`git push -u origin hotfix/revert-<short_sha>`<br>发起标题 `[HOTFIX] Revert <short_sha>` PR，请另一名成员快速确认 `Approve` 后点击 **Squash and merge** 合入 `main`。 | 严禁临时关闭本地 `pre-push` 或用 `--no-verify` 强行把契约区 `revert` 直推进 `main`（否则云端 `main-push` 仍会报 `POLICY_VIOLATION` 变红）。 |
| **`T+6 ~ 10 min`** | **4. 复绿验证与解冻广播** | 确认 GitHub `main-push` 工作流退出码 `0` 变绿后，双方执行 `git pull --rebase origin main` 同步最新主干，广播 `[MAIN GREEN - RESUME]` 恢复常规协同，随后另开正常分支根治原缺陷。 | 确认双端本地指针均已对齐新 `origin/main` 后再恢复直推。 |

---

## 4. 双端 AI 助手防踩脚操作规范、Day-1 上手清单与分阶段验收演练剧本

### 4.1 双端 AI 助手防踩脚操作规范（与 `AGENTS.md` 协同生效）

成员 A（主要使用 `Antigravity` / `Codex CLI`）与成员 B（使用各自 AI 编码助手）在各自工作机协作时，必须配合仓库根目录 [AGENTS.md](../AGENTS.md) 遵循五条防踩脚操作守则：

1. **前置声明权威性与最终仲裁边界**：`AGENTS.md` 负责在编写代码前引导 AI 助手识别 `zone_a` / `zone_b` / `contract_zone`；**最终推送拦截与云端合入判定一律以 `.github/scripts/ci_guard.py` 确定性执行结果为准**。
2. **派工提示词显式锁区**：每次启动 AI 会话开发新模块前，在任务前缀显式注明操作人身份（`A` 或 `B`）、目标分支及仅限修改的精确文件集，杜绝 AI 顺手重构对侧文件。
3. **AI 越界停机与切分支铁律**：一旦 AI 助手发现当前任务必须修改 `contract_zone`（如 `traits.rs`、`types.rs`、`schema.sql`、`Cargo.toml`、`Cargo.lock`、`docs/00~05`）、对方独占区或 `unclassified` 新路径，**必须立即停下编码**，向开发者提示所涉文件及分区，由人类从最新 `origin/main` 切出短分支 `contract/<topic>` 发起 PR 获批后再继续。
4. **个人手记目录物理隔离**：AI 调试过程产出的实验日志、基准笔记严禁写入 `README.md` 或 `docs/00`~`docs/05` 主册，必须写入 `docs/notes_a/**`（A）或 `docs/notes_b/**`（B）。
5. **推送前强制本地自检三连**：任何提交或推送前，在终端运行以下自检（其中 `EPOCH_DEV_ACTOR` 按身份填 `TlTlsky` 或 `lmz-666-lmz`）：
   ```bash
   python3 .github/scripts/ci_guard.py --mode pr --check-docs --check-cargo
   printf "refs/heads/main %s refs/heads/main %s\n" "$(git rev-parse HEAD)" "$(git rev-parse origin/main)" \
     | EPOCH_DEV_ACTOR=TlTlsky python3 .github/scripts/ci_guard.py --mode pre-push
   # 存在 Cargo.toml 后追加运行：
   cargo fmt --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace
   ```

### 4.2 Day-1 环境准备与开机上手清单（`M1` 启动必检）

新环境克隆或 `M1` 首日开机，成员 A 与成员 B 按以下顺序逐项核对完成准备：

1. **WSL2 原生 `ext4` 分区核验（严禁 `/mnt/c` 9P 路径）**：
   - 将源码仓库与后续测试挂载目录全部置于 WSL2 虚拟磁盘原生 `ext4`（如 `~/workspace/EpochFS`），运行以下核验确认返回 `ext2/ext3`（Linux 内核对 `ext4` 魔数 `0xEF53` 的标准输出）且前缀不命中 `/mnt/[a-zA-Z]/`：
     ```bash
     realpath "$PWD"
     stat -f -c %T "$PWD"
     findmnt -n -o FSTYPE -T "$PWD"
     ```
2. **系统依赖与 `libfuse3-dev` 安装核验**：
   - 执行系统软件包安装并检查 `/dev/fuse` 与 `fuse3` 头文件路径：
     ```bash
     sudo apt-get update && sudo apt-get install -y build-essential pkg-config libfuse3-dev fuse3 sqlite3 git python3 python3-pytest
     pkg-config --modversion fuse3
     ls -l /dev/fuse
     ```
3. **`rustup` 工具链安装与版本锁定**：
   - 若尚未安装 `rustup`，运行官方安装脚本并固定团队一致的 Stable 工具链及静态检查组件：
     ```bash
     curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
     rustup toolchain install stable && rustup default stable
     rustup component add rustfmt clippy
     rustc --version && cargo --version
     ```
4. **仓库协作者权限确认（`@TlTlsky` & `@lmz-666-lmz`）**：
   - 确认队长 `@TlTlsky` 已在 GitHub 仓库 `Settings -> Collaborators` 为 `@lmz-666-lmz` 授予 `Write` 权限，且在 `Settings -> General -> Pull Requests` 中取消勾选 `Allow merge commits`、仅保留 `Allow squash merging`；
   - `.github/CODEOWNERS`、`.github/zone_ownership.json`、`AGENTS.md` 及文档已统一绑定 `@lmz-666-lmz`，并由 `@lmz-666-lmz` Review 批准开机契约 PR 后 Squash Merge。
5. **仓库克隆、`pull.rebase` 设定与 `install_hooks.sh` 钩子安装**：
   - 拉取主仓后立即执行 rebase 默认设置、Git 身份配置（`ci_guard.py` 读取 `EPOCH_DEV_ACTOR` 或 `git config user.name` 匹配 `zone_ownership.json` 中的 GitHub 登录名）与本地 `pre-push` 钩子安装：
     ```bash
     git clone git@github.com:TlTlsky/EpochFS.git ~/workspace/EpochFS && cd ~/workspace/EpochFS
     git config pull.rebase true
     # 成员 A 设 TlTlsky，成员 B 设 lmz-666-lmz（须与 .github/zone_ownership.json 中一致）
     git config user.name TlTlsky
     bash .github/scripts/install_hooks.sh
     ```
   - 验证 `.git/hooks/pre-push` 具备可执行权限（`chmod +x`），且内部通过 `stdin` 逐行透传 `<local_ref> <local_oid> <remote_ref> <remote_oid>` 至 `python3 .github/scripts/ci_guard.py --mode pre-push`。
6. **Day-1 门禁冒烟检查**：
   - 执行 `python3 .github/scripts/ci_guard.py --mode pr --check-docs --check-cargo` 验证输出退出码 `0`。

### 4.3 分阶段验收演练剧本（严格区隔当前沙箱实测、`M1` 真人 GitHub 验收与 `M2` 挂载贯通）

为保证各阶段门禁证据真实可追溯，团队明确区分以下三阶段验收剧本：

1. **阶段 A：`[本轮 M0/协同底座沙箱实测]`（离线隔离临时裸仓库校验）**
   - **验证对象**：`.github/scripts/ci_guard.py`、`.github/zone_ownership.json`、`install_hooks.sh` 及 `.github/workflows/ci.yml`。
   - **核心演练矩阵**（全部在 `/tmp` 隔离裸仓库与临时工作树完成，测毕即删）：
     1. 停在 `main` 分支执行 `git push origin topic:main` 触碰 `Cargo.lock` 等契约文件 $\rightarrow$ `pre-push` 拦截；
     2. 同批两提交“提交 1 改契约、提交 2 改回原状” $\rightarrow$ 逐提交遍历拦截；
     3. 合并提交（`--min-parents=2` Evil Merge 在合并中改 `Cargo.lock`） $\rightarrow$ `pre-push` 与 `main-push` 拦截；
     4. 成员 A 仅改 `zone_b`、成员 B 仅改 `zone_a`、混改 `A+B`、跨区重命名、`crates/epoch-fuse/Cargo.toml`（契约优先级测试）、`unclassified` 路径 $\rightarrow$ 全部拦截；
     5. A 仅改 `zone_a` 单亲快进、B 仅改 `zone_b` 单亲快进、推送 `refs/heads/contract/*` $\rightarrow$ 正常放行；
     6. `main-push` 离线注入 GitHub PR JSON：满足 `merged_at != null` & `base.ref == "main"` & `merge_commit_sha == sha` 时返回 **`0`**；无合法 PR 或含合并提交返回 **`1 POLICY_VIOLATION`**；模拟网络/HTTP 异常返回 **`2 VERIFICATION_API_ERROR`**；
     7. 纯文档仓库运行返回 `0`（Cargo 自动跳过），临时沙箱注入非法 Mermaid 或占位词准确报非零，且用测试 Cargo 桩验证命令链可执行。
2. **阶段 B：`[M1 阶段真人 GitHub 记录验收]`（`2026-11-19 ~ 2026-11-22` 实机协同闭环）**
   - **前置条件**：成员 B 真实账号 `@lmz-666-lmz` 绑定与权限配置已完成且双方均运行 `bash .github/scripts/install_hooks.sh`。
   - **真人实操剧本**：
     1. **同基线并行直推**：成员 A 与成员 B 从同一 `main` Commit 分别修改 `docs/notes_a/m1_hv01.md` 与 `docs/notes_b/m1_hv02.md`；A 先直推 `main` 绿灯，B 执行 `git pull --rebase origin main` 后直推 `main` 绿灯（无 merge commit）；
     2. **越界拦截与契约 PR 闭环**：成员 A 本地故意修改 `README.md` 尝试直推 `main` 确认被 `.git/hooks/pre-push` 拦截；随后切出 `contract/m1-sync-check` 推送并发起 PR；成员 B 针对最新 Commit 点击 `Approve` 并执行 **Squash and merge** 合入 `main`；
     3. **证据留档**：保存 GitHub Actions 中该 PR 的 `pull_request` 绿灯记录与合入后自动触发的 `push (main)` `main-push` 巡检绿灯记录（退出码 `0`），作为 `G1` 门禁验收证据。
3. **阶段 C：`[M2 ~ M3 阶段真实挂载贯通与急救演练]`（`2026-11-23 ~ 2026-12-04`）**
   - **共享夹具两步贯通**：
     1. `M2` 中期通过 `cargo test -p epoch-core` 使用 `fixtures/handover_trace_v1.jsonl` 跑通模拟流（正常流 + `N1` + `N2` + `hash_verified = false` 禁绑测试）；
     2. `M2` 末至 `M3` 在 WSL2 原生 `ext4` 上执行真实 `epoch mount`，重放同组操作序列验证 `FUSE read -> ReadSet(read_at_epoch / hash_verified) -> 文件修改 / git rebase -> 同事务 STALE 传播` 全链真实落盘吻合。
   - **故障注入接入**：成员 B 调用 `scripts/fault_inject.sh` 触发成员 A 在 `fault_point.rs` 交付的 `EPOCH_FAULT_POINT`，逐项验收 `FI-01 ~ FI-07`。
   - **主干 $\le 10$ 分钟急救演练**：于 `M2` 阶段执行一次桌面演练，验证“独占区直推 `git revert`”与“契约区 `hotfix/revert-*` PR Squash Merge”均可在 $\le 10$ 分钟内使 `main` 恢复绿灯。

---

## 5. 跨分册一致性核对清单

- **与 [README.md](../README.md) & [分册零](./00_PROPOSAL_MASTER.md) 一致性**：全周期 `2026-11-17 ~ 2026-12-11`（25 天）与剩余窗口 `2026-11-19 ~ 2026-12-11`（23 天）统一，`65:35` 分工、`[HV-01]`/`[HV-02]` 各自牵头与 `G3`（`12-04 24:00`）核心冻结 / `viewer/`（`12-05 ~ 12-07`）例外完全对齐。
- **与 [分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) & [分册三](./03_READSET_KNOWLEDGE_SECURITY.md) 一致性**：`H-01` 按实际返回字节版本入账、`Option<u64>` `read_at_epoch` 允许写突发未封存期为空、`hash_verified = false` 禁绑知识、绑定前同步封存核实、`H-02` 同事务 `COMMIT` 前失效更新与回滚保持 `VALID` 完全对齐；`viewer/` 定位区分于 `[P2]` 的 `TaskHandoffBundle`/MCP/Socket，仅消费 `epoch history --json`、`epoch knowledge list`、`epoch audit --export`。
- **与 [分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md) & [AGENTS.md](../AGENTS.md) 一致性**：故障注入环境变量全仓统一 **`EPOCH_FAULT_POINT`**，分区优先级、整文件归区清单与三态检查退出码（`0` / `1 POLICY_VIOLATION` / `2 VERIFICATION_API_ERROR`）100% 同步。
