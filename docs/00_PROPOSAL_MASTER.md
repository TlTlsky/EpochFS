# EpochFS（纪元工作区）—— 面向编码智能体的版本化与可溯源工作区系统

## 参赛项目总体方案规划书

> [!IMPORTANT]
> **当前阶段交付定位声明（`M0` 纯文档规划与协同治理底座阶段 `eng_doc`）**
> 本文档为 **EpochFS（纪元工作区）** 在 **`M0` 方案规划与详细设计阶段（2026-11-17 至 2026-11-18）** 产出的总体方案规划书主报告，与仓库根导航 [README.md](../README.md)、双端 AI 协同宪章 [AGENTS.md](../AGENTS.md)、分册一至分册五（[分册一](./01_VFS_AND_ATTRIBUTION.md)、[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md)、[分册三](./03_READSET_KNOWLEDGE_SECURITY.md)、[分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md)、[docs/05_TEAM_AND_GITHUB_WORKFLOW.md](./05_TEAM_AND_GITHUB_WORKFLOW.md)）及 `.github/` 治理套件共同构成 **纯文档与治理规范交付物（`eng_doc`）**。
> **本阶段不交付任何系统原型源码，也不包含或虚构任何尚未执行的原型实测跑分结果**：文中出现的性能目标区间、存储写放大边界、归因准确率门槛及故障恢复判据，均属指导后续双人团队编码与 `M4` 实机验证的工程规格与实验判定标准；全部代码实现与实测数据将在后续 `M1 ~ M5` 阶段（`2026-11-19` 至 `2026-12-11`，共 23 个自然日研发交付窗口）完成开发并经独立自动化脚本产出。

| 项目基础信息 | 锁定规格与客观工程约束 |
| :--- | :--- |
| **项目代号与定位** | **EpochFS（纪元工作区）** —— 面向编码智能体的版本化与可溯源工作区系统 |
| **Run ID** | `run-20261119-004800` |
| **GitHub 远端主仓** | `https://github.com/TlTlsky/EpochFS.git`（受保护主干分支 `refs/heads/main`，仅接受快进单亲线性提交） |
| **竞赛赛道** | 操作系统方向设计赛（面向智能体的版本化工作区） |
| **团队编制、工时假设与现有订阅** | **双人参赛（2 名开发者协同：`65%` 成员 A 队长 `@TlTlsky` : `35%` 成员 B 队友 `@partner-b` 占位符有效工时假设 `[H]`，`M1` 开机前须将 `@partner-b` 替换为具备本仓库 Write 权限的真实 GitHub 账号）**；复用现有 **`Antigravity (Gemini Ultra)`** 作为主力辅助研发与主被测智能体，复用 **`ChatGPT Plus (Codex CLI)`** 作为辅助独立代码审查与第二异构被测智能体 |
| **全周期时间预算与交付窗口** | **全周期 `2026-11-17` 至 `2026-12-11`（含首尾共 25 个自然日）**（含 `M0` `2026-11-17 ~ 2026-11-18`）；自本轮协同重规划起算的研发与交付窗口为 **`2026-11-19` 至 `2026-12-11`（含首尾共 23 个自然日）**——涵盖 `M1` 首周可行性门禁与 GitHub 协同验收、`M2` 核心研发与交接联调、`M3` 联调与 **`12-04 24:00` 核心/CLI 冻结**、`M4` 量化评测（及受门禁管控的 **`12-05 ~ 12-07` `viewer/` 显示层例外窗**）及 `M5` 提交封板全周期，不重复计算工期 |
| **开发语言与主平台** | **Rust**；主验收平台锁定 **Linux `x86_64`（本机 WSL2 Ubuntu Kernel 6.18 原生 `ext4` 分区，严禁 `/mnt/c` 9P 挂载）**；无 macOS 与 `aarch64` 实机设备 |
| **总体技术方向** | **Linux FUSE 用户态文件系统 + 进程级多主体归因 + 内容寻址对象存储（CAS）与 SQLite WAL 事务元数据** |

---

## 1. 立项背景、核心问题定义与阶段定位

### 1.1 编码智能体工作区四重系统断层 `[R-赛题硬要求]`

当人类开发者与多个异构编码智能体（如 `Antigravity` 主会话与 `Codex CLI` 辅助会话）在同一个本地代码工作区协同工作，并频繁拉起 `git`、`cargo`、`rustc`、`pytest` 及 Shell 管道等多层子进程时，传统操作系统文件接口（POSIX 文件系统）与人工提交式版本管理（`git commit`）之间暴露出四重结构性断层：

1. **高频读写与细粒度中间态断层**：编码智能体及编译工具链常在数秒内执行数百次小偏移重写、临时文件替换（`save-via-rename`）与生成产物刷新。`git commit` 仅能捕获开发者主动确认后的粗粒度里程碑，一旦智能体在多次试错改写中覆盖了尚可工作的中间态，事后缺乏细粒度溯源与精确时间旅行回退能力；反之若对每次 `4 KiB` 系统调用直接切片存盘，又会造成严重的 I/O 放大与碎片历史污染。
2. **多主体与多层工具链归因断裂**：在共享目录中，直接调用 `write(2)` 或 `rename(2)` 的往往不是智能体主进程自身，而是其派生出的多级短命工具子进程（例如 `sh -> cargo -> rustc` 或 `python3 -m pytest`）。常规文件系统只记录文件最终字节与属主 `uid`，丢失了“哪个责任主体、在哪个独立会话中、通过哪一条工具调用链、以何种前后内容哈希变化、在什么单调顺序与时刻修改了哪份工作树对象”的完整上下文；而在普通用户无特权权限（如 `kernel.yama.ptrace_scope = 1`、无 `CAP_BPF`）下，跨终端进程的归因采集极易遭遇 `EACCES` 失败或误归属。
3. **共享工作区并发写、检查点与异常恢复冲突**：当两个智能体基于同一历史基线并发写同一源码文件，或在智能体活动写入期间需要创建一致检查点、执行工作区回滚（`restore`）或分支派生（`fork`）时，缺乏并发基线检查会导致无前镜像记录的静默覆盖；回滚生效后若不隔离旧写句柄，残余写入会静默破坏恢复状态；恢复物化或 CAS 写入中途遭遇 `SIGKILL`/断电若无明确状态契约，极易陷入半恢复混合态或误删工作区内的用户及工具临时文件。
4. **派生知识上下文过期与 Git 流程失协**：编码智能体常将此前阅读源码生成的结构摘要、风险判断或测试通过结论沉淀为长期上下文；一旦底层文件被其他智能体或开发者执行 `git switch` / `git reset` / `git rebase` 改写，脱离文件内容版本的旧结论继续被后续任务采信就会诱发“过期知识幻觉”。同时，任何工作区版本化层若干扰 `.git/*.lock` 原子重命名事务或粗暴回滚 `.git/` 元数据，都会破坏 Git 仓库一致性。

### 1.2 本阶段交付定位与分类准则

遵循 **“双人小队（2 人）开发 + 25 天全周期”** 的现实约束，EpochFS 采取**“架构克制、优先评估成熟系统原语、按清晰模块边界并行推进、全力保障单平台 8 项核心任务基础闭环”**的工程路线。全套规划文档严格采用表 1-1 定义的四级分类标签，杜绝将未评估假设或开放扩展特性混写成无条件承诺。

| 标签 | 类别含义 | 本规划书处理准则 | 典型条目示例 |
| :--- | :--- | :--- | :--- |
| **`[R-赛题硬要求]`** | 赛题任务 1~8 及必答特征规定的底线要求 | 必须完整响应，明确输入/输出/状态变化/失败行为/适用条件五要素、覆盖边界与验证方案 | 六要素 `AttributionEvent`、自动版本与可中断恢复、`C1~C5` 并发语义、仅清内部暂存的崩溃恢复、`ReadSet` 失效、Git 共存、裸 `ext4` $\ge 3$ 次对照评测、安全隐私与开源增量披露 |
| **`[C-已确认约束]`** | 已锁定的工程前提、订阅资源与硬件环境 | 作为固定设计输入；用于解释子方案取舍依据与适用边界 | 双人开发（2 人团队）、`2026-11-17`~`2026-12-11` 周期、复用 `Antigravity` 与 `Codex CLI`、Rust 语言、Linux `x86_64` WSL2 Ubuntu 6.18 原生 `ext4`、FUSE+进程归因+CAS/SQLite 大方向、无 macOS/`aarch64` |
| **`[D-候选设计]`** | 在已确认大方向下优先评估的具体实现子方案 | **不得未评先判或将组件组合直接等同于正确性证明**；必须给出替代方案横向对比、选择依据、成立前提及回退触发条件 | Loopback-Backed FUSE vs 虚拟 Inode/OverlayFS；整文件 BLAKE3 CAS vs `FastCDC`/Delta；三态降级归因融合策略；三大写冲突策略；默认工作树 `restore` vs 整仓恢复；保守单向重激活策略 |
| **`[H-待验证假设]`** | 依赖目标权限环境、外部智能体形态或原型实测确认的事项 | 全部登记于统一台账（`[HV-01]`~`[HV-04]`），标明验证节点、影响范围与降级对策；高风险项前移至 `M1` 首周验证 | `[HV-01]` `Antigravity` 在 WSL2 挂载点进程形态与归因连通；`[HV-02]` 无 `root`/`CAP_BPF` 下 `cgroup v2` 与 `/proc` 可用性；`[HV-03]` 性能/存储开销区间；`[HV-04]` 截点排空与 `-ESTALE` 行为 |

### 1.3 面向 `2026-12-11` 交付的范围分级裁剪（`P0` / `P1` / `P1-Stretch` / `P2`）

| 能力层级 | 交付承诺定位 | 纳入范围的核心能力、模块与命令 |
| :--- | :--- | :--- |
| **`[P0]` 必交基础闭环** | **`2026-12-04 24:00`（`G3`）冻结核心与 CLI 接口；`2026-12-11` 截止前全力保通并完成完整量化评测的编码范围** | 单主平台 **Linux `x86_64`（WSL2 原生 `ext4`）** 完整实现赛题任务 1~8；包含 `crates/epoch-core`、`crates/epoch-fuse`、`crates/epoch-ebpf`（可选增强，无 `CAP_BPF` 自动降级）、`crates/epoch-cli` 四模块及 9 个核心子命令（`mount`、`run`、`history`、`diff`、`checkpoint`、`restore`、`fork`、`knowledge`、`audit`）；端到端走通 `S1 ~ S4` |
| **`[P1]` 高性价比优化** | **仅在 P0 核心闭环验证稳定后切入；若 `M3` 进度滞后则触发二级止损裁撤以保 P0** | 高频构建派生目录过滤规则（`epoch mount --filter-profile build-bypass`，覆盖 `target/`、`__pycache__/` 等，**评测报告强制并列披露所用规则与双组数据**）、写突发合并参数调优、以及冷历史安全清理命令 **`epoch gc`** |
| **`[P1-Stretch]` 显示层冻结例外项** | **受 `12-04` 核心/CLI 冻结门禁管控的唯一独立显示层例外；仅在 `12-04` 门禁全绿、六维评测与故障脚本已完整试跑且成员 B 具备富余独立工时时，于 `12-05 ~ 12-07`（`12-07 24:00` 强制封口）实施；若 `M4` 评测需要工时或未收口则立即整目录裁剪，绝不挤占 `M5` 封板** | 独立目录 `viewer/`，**仅消费既有已承诺结构化输出的 CLI JSON/JSONL 导出**：`epoch history --json`、`epoch knowledge list` 结构化输出与 `epoch audit --export <jsonl_path>`（**不含未承诺 `--json` 输出的 `epoch diff`，严禁直连 `meta.sqlite` 内部私有表**） |
| **`[P2]` 纯架构扩展预留** | **仅在本阶段文档与 `crates/epoch-core` Trait 契约中完成接口抽象，明确不纳入 2026-12-11 前编码承诺** | Windows 宿主机适配扩展设计（`crates/epoch-winfsp` + `crates/epoch-etw` + `Job Object`）、结构化三路合并辅助、`TaskHandoffBundle` 多智能体交接协议、MCP 工具封装与守护进程 Unix Domain Socket DTO 查询服务 API 契约 |

---

## 2. 端到端核心交互场景（`S1 ~ S4`）与闭环契约

为消除接口设计与评测验收中的语义歧义，EpochFS 围绕赛题任务 1~7 建立四个端到端核心场景，所有模块联调与最终演示脚本（[分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md) §3.3 `scripts/demo_e2e.sh`）均以此作为验收主线。

### 2.1 场景 `S1`：开发者与双智能体会话协同修改及工具链归因（任务 1、2）

- **参与者与前置条件**：开发者终端 `User`（`user:dev:term1`）、主编码智能体会话 `Agent-A`（`agent:antigravity:sess-a`）与第二独立智能体会话 `Agent-B`（`agent:codex:sess-b`）经由 FUSE 挂载点 `<mnt_dir>` 并发访问同一工作区（含 Git 仓库与 Rust/Python 混合项目）；各自通过 `epoch run` 启动以建立会话根锚点，同时允许工作区存在未携带会话信标的旁路探测进程。
- **操作过程**：`User` 编辑项目配置 `config.toml` 并执行 `git status`；`Agent-A` 修改 `app/parser.py` 并启动子进程执行 `pytest`；`Agent-B` 读取源码并运行 `cargo check`（拉起底层 `rustc` 子进程）；旁路无信标进程读取或触碰工作区文件。
- **预期结果**：`epoch audit` 输出完整记录，严格包含赛题最低六要素——**主体**（`principal` + `tool_exec`）、**操作**（`op_kind`）、**对象**（`rel_path` + `inode` / `inode_gen`）、**前后状态**（`pre_state` / `post_state` 含 `blob_hash`, `size`, `mode`）、**顺序**（单调 `lamport_seq`）、**时间**（`mono_ts_ns` + `wall_ts_ns`）；清晰分离 `User`、`Agent-A`、`Agent-B` 及各自调用的至少两种子进程工具链（`git`、`pytest`、`cargo`/`rustc`）。
- **失败与边界行为**：挂载点之外的全局路径（如 `/tmp`、`~/.cargo/registry`）严格归为不覆盖边界（`Out-of-Scope`）；任何无法通过受管采集链追溯至会话锚点的进程，**严禁猜归至其他已知智能体**，系统必须如实标记为 **`UNKNOWN_SESSION`** 并保留可得的 `pid`/`uid`/`gid`/`comm`/`exe_path` 原始证据（在 [分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md) §2.2 评测中全额计入 `FN` 与 `UnknownRate` 统计）。（详设落点：[分册一](./01_VFS_AND_ATTRIBUTION.md) §3、§4.3）

### 2.2 场景 `S2`：共享工作区同文件并发写冲突、可解释处理与检查点恢复（任务 3、4）

- **参与者与前置条件**：`Agent-A` 与 `Agent-B` 在共享实时挂载点中先后读取同一源码文件 `app.rs` 的基线版本 `V1`，会话跟踪表均登记 `observed_blob_hash = V1`。
- **操作过程**：`Agent-A` 率先完成改写并提交生成版本 `V2`；随后 `Agent-B` 基于过期基线 `V1` 发起写入（或另一主体并发执行重命名/删除）。接着 `User` 调用 `epoch diff` 对比变更并执行 `epoch restore` 回退至 `V1`（或指定检查点）。
- **预期结果**：依据挂载时 `--conflict-policy` 策略确定响应——`Shadow-Diverge`（并发评测推荐）使后到达写请求返回成功并将修改落盘至同目录影子文件 `<name>.epoch-conflict.<principal>.<seq><ext>`，使 `V2` 与影子版本同时完整可见；`Strict-CAS` 在写入/提交期拒绝过期写入返回 `-EACCES` 保卫主路径 `V2`；`Audited-LWW` 确保 `V2` 已入 CAS 后更新为 `V3` 并记录完整前镜像。三种策略均向 `conflict_records` 与 `attribution_events` 写入可解释冲突元组，**避免无前镜像记录的静默覆盖**。执行 `epoch restore` 后 `app.rs` 精确回到 `V1`，恢复动作自身作为 `RESTORE` 纪元入库审计，而此前 `V2` 及冲突记录仍在 `epoch history` 中完整可查。
- **失败与边界行为**：与表 4-2 保持严格一致——`restore` 前置预检（目标 CAS 对象完整性、1.2 倍空间余量校验、`.git/*.lock` 与活跃写锁检查）任一失败时，**工作区严格保持恢复前原状并返回明确非零错误码**；若物化写入中途遭遇系统崩溃或 `SIGKILL`，`locks/restore_intent.json` 持久保留 `"IN_PROGRESS"` 意图标记，重挂载后阻断普通写入并要求显式执行 `--abort-unfinished`（回退至 `PreRestoreAutoBackup` 锚点）或 `--resume-unfinished`（幂等续完成），**绝不静默停留在半恢复混合状态**。（详设落点：[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §2.3、§3.2~3.3）

### 2.3 场景 `S3`：活动进程期间检查点、故障注入恢复与历史派生独立工作区（任务 3、4、5）

- **参与者与前置条件**：`Agent-A` 正在工作区内执行多文件修改并启动构建/测试子进程（存在持续写入中的未闭合文件句柄以及工作进程自建临时文件如 `agent_draft.tmp`、`rustc_tmp_99.o`）。
- **操作过程**：① 在活动子进程运行期间触发 `epoch checkpoint create C1`；② 在后续文件写入与 CAS 暂存写盘中途先后向工作进程或 `EpochFS` 守护进程注入 `SIGKILL`；③ 重启恢复并重挂载后，从 `C1` 执行 `epoch fork ckpt/C1 --mountpoint <ws_branch>` 派生独立分支工作区，并在 `<ws_branch>` 中启动 `cargo check` / `pytest`。
- **预期结果**：
  1. **非破坏性截点保证**：`C1` 满足 **文件系统级时间点状态一致**（目录树与文件 `BlobHash` 映射自洽、无悬空引用；凡在写栅栏开启前已返回成功的 `fsync`、`close` 与目录元操作必定完整包含于 `C1`，并捕获截至截点 $T_{cut}$ 已抵达底层文件的在途写入前缀），且**检查点释放栅栏后不使活动写句柄失效**，同时明确区隔“文件系统状态一致”与“编辑中业务代码可编译通过”；
  2. **严格隔离的崩溃恢复**：重挂载执行恢复状态机后，已提交历史完整可恢复（`RPO = 0`、`DanglingRefCount = 0`）；**自动清理严格限定于 `EpochFS` 内部未提交暂存区 `cas/staging/*.part`，工作区挂载点内用户及工具链创建的临时文件按持久化契约 100% 保留，绝不因文件名模式或内容半写状态被误删**；
  3. **独立派生运行**：`<ws_branch>` 通过同文件系统硬链接与对称写时复制断链实现与主工作区隔离，测试命令可在 `<ws_branch>` 内正常启动、读写、编译运行并正常退出。
- **失败与边界行为**：当对仍存在旧代际活跃写句柄的原工作区执行破坏性 `epoch restore` 时，系统先等待可配置排空宽限（`500 ms`），按配置安全拒绝返回 `E_ACTIVE_WRITERS` 或递增持久化工作区代际号 `mount_gen += 1` 令旧句柄在后续写入时收到 **`-ESTALE`**（并记入 `STALE_FD_REJECT` 审计），彻底阻断旧句柄残余写入静默覆盖回滚后状态。（详设落点：[分册一](./01_VFS_AND_ATTRIBUTION.md) §2.2.1；[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §3.3、§4.2~4.3）

### 2.4 场景 `S4`：读取依赖绑定结论、内容变更自动过期与 Git 变基共存（任务 6、7）

- **参与者与前置条件**：`Agent-A` 经由 FUSE 读取工作树文件 `{f1@h1, f2@h2}` 后，调用 `epoch knowledge record` 保存一条绑定当前版本指纹的模块风险分析或测试结论 `KA-101`（初始状态 `VALID`）；随后 `User` 在工作区执行 `git commit`、`git switch`、`git reset` 或 `git rebase` 使 `f2` 内容变为 `h2'`（而 `f1` 内容哈希维持 `h1` 不变）。
- **操作过程**：`Agent-B` 调用 `epoch knowledge query` 查询模块历史结论，同时 `User` 运行 `git fsck --full --strict` 验证仓库健康度，并测试在 Git 操作前后执行工作树恢复与 `--include-git` 整仓恢复的边界交互。
- **预期结果**：① 全部 Git 命令在 `.git/*.lock` 感知下正常完成，`git fsck --full --strict` 全程零错误；明确 Git 语义锚点历史（存储于 `.git/`）与 EpochFS 连续操作审计历史（存储于旁路 `~/.epochfs/`）的正交互补关系，且默认 `epoch restore` 仅恢复工作树以保护近期 Git 提交，需要挽救失败变基时通过 `--include-git` 整仓还原；② 反向依赖引擎在提交 `f2 -> h2'` 的**同一个 SQLite WAL 写事务内、执行 `COMMIT` 之前（`H-02`）**同步将 `KA-101` 原子标记为 **`STALE`**（若写事务回滚则保持 `VALID`）并记录致变纪元、致变主体与变化路径（`f2: h2 -> h2'`），同时跳过内容未变的 `f1`（免疫纯 `mtime`/`chmod` 改动的误失效）；`Agent-B` 查询时收到 `"trustworthy_for_current_head": false` 明确阻断提示，防止把旧结论误当成当前代码版本事实。
- **失败与边界行为**：若后续执行 `git reset --hard` 或 `epoch restore` 使工作树重新回到 `{f1@h1, f2@h2}`，EpochFS 比较“保守单向失效 + 显式重验证（策略 A）”与“全依赖匹配自动重激活（策略 B）”后，选定 **策略 A 作为默认统一语义**——`KA-101` 保持 `STALE` 但置位 `can_fast_revalidate = true` 提示，需经 `epoch knowledge revalidate` 核验后方恢复 `VALID`，防止底层宿主环境变量或未受管外部状态变化引发过期 `test_verdict` 误复燃。（详设落点：[分册一](./01_VFS_AND_ATTRIBUTION.md) §5；[分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §1~§2）

| 场景编号 | 对应赛题任务 | 核心交互与关键机制 | 失败与边界处置摘要 | 详设分册落点与验收段 |
| :--- | :--- | :--- | :--- | :--- |
| **`S1`** | 任务 1、2 | `User` + `Agent-A (Antigravity)` + `Agent-B (Codex CLI)` + `git`/`pytest`/`cargo`，六要素 `AttributionEvent` | 挂载点外 `Out-of-Scope`；无信标脱钩进程如实标 `UNKNOWN_SESSION` 入账 | [分册一](./01_VFS_AND_ATTRIBUTION.md) §3~§4；`demo_e2e.sh` S1 |
| **`S2`** | 任务 3、4 | 基线 `V1` 并发写冲突（`Shadow-Diverge`/`Strict-CAS`/`Audited-LWW`）、`diff`、`restore` | 预检失败保持原状；物化中断记 `locks/restore_intent.json` 强制续/撤恢复 | [分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §2.3、§3.2~3.3；`demo_e2e.sh` S2 |
| **`S3`** | 任务 3、4、5 | 活动进程 `checkpoint C1`（`Cut-off Point`）、`SIGKILL` 崩溃恢复、`fork` 派生独立测试 | 仅清旁路 `cas/staging/` 保留用户/工具临时文件；`restore` 递增 `mount_gen` 拦截旧句柄 `-ESTALE` | [分册一](./01_VFS_AND_ATTRIBUTION.md) §2.2；[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §3.3、§4.2~4.3；`demo_e2e.sh` S3 |
| **`S4`** | 任务 6、7 | `H-01` `ReadSet` 绑定 `KA-101`、Git 变基改写 `f2`、`H-02` 同事务 `COMMIT` 前 `STALE` 传播、`git fsck` 全程通过 | 默认仅恢复工作树（`--include-git` 整仓）；回退后采用策略 A 保守失效与显式重验证 | [分册一](./01_VFS_AND_ATTRIBUTION.md) §5；[分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §1~§2；`demo_e2e.sh` S4 |

---

## 3. 国内外相关工作对比、本队技术创新与开源合规披露（特征 1、7）

### 3.1 与代表性工作区版本化及溯源系统五维横向对比

为精准定位本课题的研究边界与系统增量，表 3-1 从赛题最关切的五个维度客观对比了工程界与学术界的五类代表性系统：传统分布式版本控制 **`Git`**、内核级写时复制挂载/快照 **`OverlayFS / Btrfs`**、面向 Linux 的用户态版本化 FUSE 文件系统 **`Wayback`**、系统级数据血缘追踪系统 **`PASS`（Provenance-Aware Storage System）**，以及面向 AI 智能体的虚拟沙盒工作区 **`Turso AgentFS`**。

| 对比维度 | 传统 **`Git`** | **`OverlayFS / Btrfs`**（联合挂载/快照） | **`Wayback`**（FUSE 自动版本文件系统） | **`PASS`**（内核谱系感知存储系统） | **`Turso AgentFS`**（Agent 文件状态封装） | **`EpochFS`**（本方案定位） |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1. 多主体与工具链子进程归因** | **无实时主体与读取归因**：仅记录提交者名义作者字段，无法追溯中间编辑与 `cargo`/`pytest` 子进程副作用 | **缺失**：底层块/联合层不追踪调用进程祖先链与会话主体身份 | **仅支持极简单机元数据**：主要记录写入时间线，缺乏多智能体会话与多级工具调用链识别 | **强但重内核侵入**：通过内核 LSM/系统调用挂钩采集跨进程数据流血缘图，部署需定制内核且难以在普通用户 WSL2 无特权沙盒运行 | **偏向应用会话单层**：通常由单一 Agent 运行时主动驱动 SQLite/虚拟 FS 接口，缺乏对外部随意拉起的原生混合子进程（`git`/`rustc`）的 OS 级透明多主体归因 | **分层可降级 OS 级归因**：`aya` eBPF / `cgroup v2` / `yama` 免疫 `ProcStatRootAnchor` 三态降级 + `(pid, starttime_ticks)` 防回绕 + `UNKNOWN_SESSION` 诚实入账 |
| **2. 高频微版本与写突发合并** | **人工显式驱动**：两次提交之间连续改写全部丢失；强行高频自动 `git commit` 会令 `.git/objects` 膨胀且锁死用户操作 | **定时或显式快照粒度**：`Btrfs subvolume` 快照难按跨主体操作语义边界自动切片 | **逐系统调用级微日志**：对每次 `write`/`unlink` 记录逆向操作日志，但高频编译/缓冲写易造成日志急剧膨胀 | **侧重因果边而非工作树回滚**：记录全系统海量细粒度因果边，查询与存储膨胀控制难度大 | **虚拟文件层按表更新**：适合 Agent 结构化沙盒，对大型原生构建流缺乏面向宿主工作树的自适应突发边界划分 | **语义屏障 + 250ms 静默窗突发合并**：主体切换、`fsync`、`.git/*.lock` 强制切分，既折叠缓冲写碎片又保证单 `EpochID` 主体纯洁 |
| **3. 共享工作区多写者并发协调** | **不支持同工作树在线并发协调**：多智能体同时改写同一文件直接物理覆盖，甚至触发 `.git/index.lock` 互撞报错 | **无读取基线冲突检测**：后写者静默覆盖先写者；`OverlayFS` 仅支持单 `upperdir` 层 | **单写者模型**：缺乏“读取基线版本追踪 + 可配置冲突处理”与并发句柄代际隔离 | **仅事后因果追踪**：可事后查明谁覆盖了谁，但不提供在线防冲突策略选择 | **依赖 SDK 单会话锁**：对并发 OS 进程间共享同一真实目录的同文件基线冲突缺少多策略可控协同 | **乐观读取基线 + 三大可控策略 + `C1~C5` 状态机**：`Shadow-Diverge`/`Strict-CAS`/`Audited-LWW` 与旧代际写 `-ESTALE` 隔离 |
| **4. 活动进程安全恢复与 Git 共存** | **本身即仓库层**：`git reset --hard` 会抹除未提交中间态且无法对正在写锁中的并发工作流做两阶段安全中断恢复 | **回滚粗粒度且孤立**：回滚整个子卷会连带把用户新提交的 `.git/` 对象与本地 `.env` 密钥一并抹回旧态 | **无 `.git` 事务感知与中断保护**：回滚过程若遇 `.git/*.lock` 或崩盘缺少两阶段意图锁，且无敏感文件保本地语义 | **非面向即时回滚的工作区工具**：重点在取证查询，缺少与 Git 协同的局部工作树/整仓恢复协议 | **与原生宿主 Git 工具链生态耦合弱**：面向专用沙盒容器，难以直接在现有本地 Git 工作树无缝复用开发者的普通终端与 `git rebase` | **`.git/*.lock` 感知 + 两阶段可中断恢复**：默认工作树恢复与 `--include-git` 解耦、`locks/restore_intent.json`、`cas/staging/` 仅限清理与敏感文件保护 |
| **5. `ReadSet` 与派生知识自动过期** | **无**：不采集读操作集合，无法感知哪个历史结论依赖哪些已变更文件 | **无**：存储层不知道上层智能体消费了哪些文件 | **无**：只管文件历史版本还原 | **有事后影响追踪，无语义知识状态机**：可查询血缘传播受影响节点，但未原生抽象面向编码智能体的 `ReadSet` 去噪、`STALE` 查询阻断与保守重验证协议 | **依赖外部记忆框架提示词**：多为向量检索或显式记忆标记，脱离文件真实内容哈希绑定后易出现“改了文件但记忆未失效”幻觉 | **`H-01` 实读定版 `ReadSet` + `H-02` 同事务 `COMMIT` 前 `knowledge_deps` 反向失效**：纯 `mtime` 改动免误报、策略 A 保守失效与 `"trustworthy_for_current_head"` 阻断 |

### 3.2 基于对比提炼的核心工程技术增量与务实取舍

不堆砌空洞概念口号，本方案从上述五维缺口出发，围绕 **“双人小队（`65%` A : `35%` B）25 日全周期 / 23 日研发交付窗口可稳定交付 + 普通用户 WSL2 可验证”** 提炼出以下五项具体且可独立检验的系统工程增量：

1. **免疫 `yama.ptrace_scope = 1` 的三态渐进降级归因体系**：
   - *针对缺口*：`PASS` 等内核级归因依赖特权部署，而单纯靠读取 `/proc/<pid>/environ` 在 Ubuntu/WSL2 默认 `yama.ptrace_scope = 1` 跨终端场景下会被内核拒绝（`EACCES`）。
   - *工程增量*：`EpochFS` 构建 `Mode-Full`（`aya` eBPF）$\rightarrow$ `Mode-CgroupProc`（`cgroup v2` 委派）$\rightarrow$ `Mode-Minimal`（`ProcStatRootAnchor`）三态降级链。在最低权限模式下，利用 `epoch run` 管道同步建锚与世界可读 `/proc/<p>/stat` 的 `(pid, starttime_ticks)` 实例键沿 `ppid` 上溯匹配，既免疫 `ptrace_scope = 1` 与 PID 回绕，又恪守将真不可溯源孤儿事件标为 `UNKNOWN_SESSION` 并计入统计分母的诚实原则。
   - *验证方式*：`[HV-02]` 首周实测与 [分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md) §2.2 双权限交叉读写 Ground-Truth 对照实验。
2. **双栅栏解耦的活动进程检查点与恢复隔离协议**：
   - *针对缺口*：传统快照或文件历史工具在存在活动写句柄时，往往在“粗暴切断写句柄”与“静默遗漏/损坏快照”之间顾此失彼。
   - *工程增量*：将 `checkpoint` 的轻量读写栅栏（`vfs_op_gate`，等待飞行中写入排空至 $T_{cut}$ 并捕获已达前缀快照后**保持所有原活动写句柄继续有效**）与 `restore` 的持久化工作区代际号（`mount_gen += 1`，令恢复前未关闭的旧写句柄在后续写入时收到 **`-ESTALE`**）彻底解耦，同时以两阶段 `locks/restore_intent.json` 阻断半恢复混合态。
   - *验证方式*：`FI-03`、`FI-04`、`FI-05` 故障注入矩阵与 `[HV-04]` 压测。
3. **基于乐观读取基线的多策略冲突协调与工具兼容性折中**：
   - *针对缺口*：盲目覆盖（`LWW`）丢失并发修改信息，而一刀切拒绝写入（`Strict-CAS`）会导致未做并发重试处理的普通 CLI 工具链报错退出。
   - *工程增量*：在 VFS 拦截层跟踪每会话的 `observed_blob_hash` 并开放 `--conflict-policy` 三种语义；默认并发实验模式推荐使用 `Shadow-Diverge`，通过将过期基线的并发写入重定向至规范命名的影子文件，使标准 CLI 工具链不因并发冲突拒写（`-EACCES`）而意外异常中断，同时保持双版本文件同目录可见并完整落库冲突元组；**对于真实存储介质或系统状态异常（如磁盘满 `-ENOSPC`、I/O 故障 `-EIO` 及旧代际句柄 `-ESTALE`），仍按 POSIX 契约严格返回显式错误码**。
   - *验证方式*：场景 `S2` / `C2` 并发冲突回归测试与 `FI-06`。
4. **`.git/*.lock` 感知的双层正交历史协同**：
   - *针对缺口*：版本化工作区常因无视 `.git/index.lock` 状态而在 Git 写事务中途实施回滚导致仓库结构损坏，或因默认回滚 `.git/` 意外抹掉用户新做出的本地 `git commit`。
   - *工程增量*：`GitLockMonitor` 在 FUSE 元操作与 `restore` 预检双路径探测 `.git/*.lock` 与多步态目录，活跃锁期间精确返回 `E_GIT_LOCK_ACTIVE` 拒绝并发恢复；选定“默认仅恢复非 `.git/` 工作树 + `--include-git` 显式整仓还原”正交语义，兼顾日常源码纠错与异常变基挽救。
   - *验证方式*：`CMP-GIT-WORKFLOW`（全阶段 `git fsck --full --strict`）与 `FI-07`。
5. **去噪 `ReadSet` 与同事务反向依赖知识失效引擎**：
   - *针对缺口*：传统版本系统与大语言模型记忆割裂，难以防止纯 `mtime` 刷新引发误失效或回退后忽略外部副作用导致误激活。
   - *工程增量*：采用 `open` 仅建句柄上下文 + `read` 实际返回字节定版本入账模型（`H-01`，未封存写突发窗口允许 `read_at_epoch` 为空，无法核验时置 `hash_verified = false` 且禁绑知识），将知识依赖锚定至具体 `BLAKE3` 内容哈希而非文件名或时间戳；在产生内容变更的同一 SQLite WAL 写事务内、`COMMIT` 之前（`H-02`）同步以 $O(k(\log |K_{\text{deps}}| + d))$ 复杂度同步完成失效标记，并采用保守单向失效策略 A 配合 `"trustworthy_for_current_head": false` 阻断过期误用。
   - *验证方式*：场景 `S4` 回归、纯元数据防误报单元测试与 `epoch knowledge query` 状态断言。

### 3.3 开源基础库复用清单、原创边界及安全隐私摘要 `[R-赛题硬要求]`

严格区分成熟系统基础原语的合规复用与本队自研的操作系统工作区逻辑，表 3-2 列出拟复用的开源组件与自研增量边界（详表见 [分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §3.4）：

| 开源基础库 / 组件 | 规划版本 | 开源许可证 | 复用的成熟能力 | 本队独立原创工程增量与边界（`crates/...`） |
| :--- | :--- | :--- | :--- | :--- |
| **`fuser`** | `0.15` 系列 | MIT | `/dev/fuse` 协议编解码、挂载会话调度与 `Filesystem` Trait 分发 | `crates/epoch-fuse`：Loopback-Backed 动态 `InodeTable`/`OpenHandleTable`、per-`fh` 幂等 `flush`、双栅栏解耦、`.git/*.lock` 感知及两阶段 `ReadSet` 触发 |
| **`rusqlite`** | `0.32` 系列 | MIT | 嵌入式 SQLite 引擎与 WAL 事务接口（`bundled` 静态内嵌编译） | `crates/epoch-core`：多分支纪元表、六要素 `attribution_events`、反向依赖失效表、`restore_intent` 状态机及单写协调事务层 |
| **`blake3`** | `1.5` 系列 | CC0-1.0 / Apache-2.0 | 256-bit 密码学摘要原语与流式并行哈希 | 整文件 CAS 两阶段暂存重命名布局（`cas/staging/` $\rightarrow$ `cas/blobs/`）、内容哈希去误报守卫与带工作区私有盐的敏感指纹计算 |
| **`aya` / `aya-ebpf`** | `0.13` 系列 | MIT / Apache-2.0 | 纯 Rust eBPF CO-RE 加载框架与 RingBuf 通道（`[P0-可选增强]`） | `crates/epoch-ebpf`：内核 `sched_process_fork/exec/exit` 谱系边追踪逻辑，以及无 `CAP_BPF` 时向 `cgroup v2`/`ProcStatRootAnchor` 平滑降级框架 |
| **`zstd`** | `0.13` 系列 | BSD-3-Clause | 流式无损压缩编解码库 | 分级压缩决策（跳过 `< 128 B` 小文件与已压缩高熵媒体格式）及校验流程 |
| **`globset` / `regex`** | `0.4` / `1.10` | MIT / Apache-2.0 | 通配符与规则匹配状态机 | 敏感文件保护规则引擎（`.env` 匹配与 `.env.example` 放行）及 `[P1]` `build-bypass` 联动披露规则 |
| **`clap` / `serde` / `serde_json`** | `4.x` / `1.x` | MIT / Apache-2.0 | CLI 子命令参数解析与 JSON/JSONL 序列化 | 统一 `epoch` CLI 命令契约、`AttributionEvent`/`KnowledgeArtifact`/`TaskHandoffBundle` 与六维评测原始数据 Schema |
| **`nix` / `libc` / `uuid`** | `0.29` / `0.2` / `1.x` | MIT / Apache-2.0 | POSIX 系统调用、`fsync`/`renameat`、`/proc` 读与 UUID 生成 | 串联“数据先于元数据”落盘序、旁路权限校验与会话唯一锚点生成 |

**安全与隐私保护核心摘要（详设见 [分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §3）**：
- **敏感文件识别与隔离**：P0 默认启用基于 `globset` 的高速路径匹配（覆盖 `.env`、`.env.*` 但放行 `.env.example`/`.sample`/`.template`，及 `*.pem`、`*.key`、`*.p12`、`id_rsa*`、`id_ed25519*`、`*credentials*.json`、`*secret*.*` 等，另提供可选前 4 KiB 特征头扫描）；对敏感文件仅记录操作审计事件并使用工作区私有盐计算 `REDACTED_SENSITIVE:<keyed_digest>`，**默认绝不将明文写入 `cas/blobs/` 持久历史库**；`epoch restore` 默认保留本地现存敏感文件不被覆盖清空并输出明确提示；`epoch fork` 默认不复制明文凭据并打印告警。
- **旁路存储加固与脱敏导出**：旁路根目录 `~/.epochfs/workspaces/<ws_uuid>/` 强制应用私有权限（目录 `0700`、数据库与意图文件 `0600`、CAS 对象 `0400`），挂载启动时校验属主与掩码；`epoch audit --export` 支持路径与敏感文件名脱敏占位符输出，防止实验日志或缺陷复现包泄露开发者本地凭据与用户名。

---

## 4. 系统总体架构、旁路存储布局与统一范围边界声明

### 4.1 总体分层架构图

```mermaid
flowchart TD
    subgraph SG_ACTOR["上层工作主体与真实工具链 (经由挂载点访问)"]
        U["开发者终端 User (epoch run)"]
        A1["Antigravity 主智能体 (epoch run)"]
        A2["Codex CLI 第二智能体 (epoch run)"]
        TOOLS["派生工具链进程 (git / cargo / rustc / pytest)"]
        U --> TOOLS
        A1 --> TOOLS
        A2 --> TOOLS
    end

    subgraph SG_SYS["EpochFS 用户态系统规划 (crates/...)"]
        CLI["crates/epoch-cli (epoch 统一入口与启动包装器 P0)"]
        FUSE["crates/epoch-fuse (Loopback FUSE 拦截与双栅栏 Linux P0)"]
        EBPF["crates/epoch-ebpf (aya eBPF 增强 无CAP_BPF时自动降级 P0-可选)"]
        CORE["crates/epoch-core (CAS WAL 并发状态机 ReadSet 与 Trait 抽象 P0)"]
        P2["crates/epoch-winfsp 与 epoch-etw (跨平台扩展预留 P2)"]
    end

    subgraph SG_STORE["旁路存储与底层原生分区 (WSL2 Ubuntu ext4)"]
        BACK["backing/main 与 backing/branches (底层受管工作树)"]
        CAS["cas/blobs 与 cas/staging (只读对象库与唯一可清扫暂存区)"]
        META["meta.sqlite 与 WAL (synchronous=FULL 事务元数据)"]
        LOCK["locks/restore_intent.json 与 run/control.sock (恢复意图与控制面)"]
    end

    TOOLS -->|"POSIX VFS 读写与目录操作"| FUSE
    U -->|"CLI 管理与会话注册"| CLI
    A1 -->|"CLI 查询与知识记录"| CLI
    A2 -->|"CLI 查询与审计检查"| CLI

    CLI -->|"控制面指令与会话锚点"| FUSE
    CLI -->|"只读查询与恢复管理"| CORE
    FUSE -->|"请求阻塞期 /proc 与 cgroup 或 eBPF 协同"| EBPF
    EBPF -.->|"降级至 Mode-CgroupProc 或 Mode-Minimal"| FUSE
    FUSE -->|"事务提交、冲突仲裁与 ReadSet"| CORE

    FUSE -->|"透传底层读写与原子重命名"| BACK
    CORE -->|"两阶段原子发布与崩溃清扫"| CAS
    CORE -->|"单写协程事务持久化"| META
    CORE -->|"两阶段恢复锁与根锚点注册"| LOCK
    CORE -.->|"WorkspaceVfsBackend 与 LineageCollector Trait"| P2
```

图 4-1：EpochFS 四模块总体分层架构与旁路存储隔离图

### 4.2 Cargo Workspace 模块职责与 `[P2]` 跨平台预留边界

遵循全局架构与路径分区契约（[README.md](../README.md) §1.3 与 [docs/05_TEAM_AND_GITHUB_WORKFLOW.md](./05_TEAM_AND_GITHUB_WORKFLOW.md)），代码仓库采用精简四模块 Cargo Workspace 布局（业务核心代码均严格限定于 `crates/...`，独立显示层例外项 `[P1-Stretch]` 位于 `viewer/`）：

- **`crates/epoch-core` `[P0]`**：平台无关核心引擎，封装整文件 BLAKE3 CAS 对象库（两阶段写盘与校验）、SQLite WAL 状态机（`epochs`、`branches`、`tree_entries`、`attribution_events`、`conflict_records`、`read_set_entries`、`knowledge_artifacts`、`knowledge_deps`）、`WriteBurst` 自适应突发合并器、并发冲突仲裁器、`ReadSet` 与反向依赖失效引擎、敏感文件策略、两阶段 `restore` 与仅清扫内部 `cas/staging/` 的崩溃恢复状态机，以及面向平台解耦的 `WorkspaceVfsBackend` 和 `LineageCollector` Trait（详见 [分册一](./01_VFS_AND_ATTRIBUTION.md) §6.2）。
- **`crates/epoch-fuse` `[P0]`**：Linux `/dev/fuse` 拦截层，基于 `fuser` 实现 Loopback-Backed FUSE；维护动态 `InodeTable`（支持打开期 `unlink` 隔离）、per-`fh` `OpenHandleTable`（消除多 FD 与内核 refcount 歧义）、`GitLockMonitor`（感知 `.git/*.lock`）、检查点 `vfs_op_gate` 排空栅栏与恢复 `min_valid_write_epoch`（`mount_gen`）代际隔离。
- **`crates/epoch-ebpf` `[P0-可选增强]`**：基于 `aya` CO-RE 的 Linux `sched_process_fork/exec/exit` 谱系追踪模块；在启动期自动探测 `CAP_BPF` 与 `/sys/kernel/btf/vmlinux` 可用性，无特权时零阻断平滑降级至 `cgroup v2` 或 `/proc/<pid>/stat` 保底通道。
- **`crates/epoch-cli` `[P0]`（含 `[P1] gc`）**：提供统一命令行入口 `epoch` 与全部 P0/P1 子命令（表 4-1），包含会话包装器 `epoch run`（通过 `pipe` 同步获取子进程 `(pid, starttime_ticks)` 注册 `SessionRegistry`，并支持可选 `cgroup v2` 委派与 `EPOCH_SESSION_TOKEN` 注入）。
- **`crates/epoch-winfsp`、`crates/epoch-etw` `[P2-纯架构预留]`**：对应 Windows `WinFsp + ETW + Job Object + GetProcessTimes` 的未来扩展映射设计（[分册一](./01_VFS_AND_ATTRIBUTION.md) §6.3），**明确不纳入 2026-12-11 前的编译、编码或测试承诺**。

| 优先级 | 统一 CLI 命令签名（`crates/epoch-cli`） | 核心职责与关键语义约束 |
| :--- | :--- | :--- |
| **`[P0]`** | `epoch mount <backing_or_init_dir> --mountpoint <mnt_dir> [--store <store_dir>] [--conflict-policy shadow-diverge\|strict-cas\|audited-lww] [--filter-profile full\|build-bypass]` | 启动 Loopback-Backed FUSE 挂载并运行 `Step R1~R5` 恢复自检；默认 `--filter-profile full` |
| **`[P0]`** | `epoch run --principal <principal_id> [--role user\|agent] -- <cmd> [args...]` | 会话包装器；建立 `(pid, starttime_ticks)` 根实例锚点、按权限分配 `cgroup v2` 子树并传递 `EPOCH_SESSION_TOKEN` |
| **`[P0]`** | `epoch history [--limit <n>] [--principal <id>] [--path <rel_path>] [--json]` | 只读分页检索 `E#<id>`、触发类型、检查点标签及发起主体（支持挂载离线状态查询） |
| **`[P0]`** | `epoch diff <from_ref> [<to_ref>] [--path <rel_path>] [--include-git] [--stat]` | 对比两引用或当前实时工作树差异；敏感文件脱敏仅显状态摘要，默认过滤 `.git/` |
| **`[P0]`** | `epoch checkpoint create <name> [--message <msg>]` / `epoch checkpoint list` | 触发非破坏性 VFS 写栅栏至截点 $T_{cut}$ 并提交 `is_keyframe = 1` 检查点 `ckpt/<name>`，释放后原写句柄继续有效 |
| **`[P0]`** | `epoch restore <target_ref> [--include-git] [--abort-unfinished \| --resume-unfinished]` | 五阶段可中断恢复；默认仅恢复工作树（`--include-git` 整仓）；检测 `.git/*.lock` 拒锁、预检失败保原状、递增 `mount_gen`、保留本地敏感文件 |
| **`[P0]`** | `epoch fork <source_ref> --mountpoint <new_mnt_dir> [--branch <branch_name>]` | $O(1)$ 元数据创建分支，底层以硬链接+对称 CoW 断链实现隔离，默认跳过敏感凭据明文拷贝并告警 |
| **`[P0]`** | `epoch knowledge record\|query\|list\|invalidate\|revalidate ...` | 绑定去噪 `ReadSet` 记录知识条目，查询输出 `VALID`/`STALE`/`SUPERSEDED` 与阻断位 `trustworthy_for_current_head`，支持策略 A 重验证 |
| **`[P0]`** | `epoch audit [--from-seq <n>] [--principal <id>] [--tool <bin>] [--export <jsonl_path>]` | 检索或导出六要素归因事件流，保留 `UNKNOWN_SESSION` 证据，支持 `--redact-paths` 脱敏导出 |
| **`[P1]`** | `epoch gc [--keep-days <days>] [--dry-run]` | 基于可达性 Pin Set（保护分支头、`ckpt/*`、`restore_intent`、活跃知识依赖）安全清理冷自动纪元与孤立 CAS 对象 |

表 4-1：EpochFS 统一 CLI 命令签名与优先级契约

### 4.3 旁路存储目录布局与数据安全落盘原则

工作区挂载点 `<mnt_dir>` 内绝不混入任何版本系统元文件；EpochFS 全部状态集中存储于旁路目录 `~/.epochfs/workspaces/<ws_uuid>/`（必须位于 WSL2 原生 `ext4` 分区且与 `<mnt_dir>` 同分区或显式指定 `--store <dir>`）：

- `meta.sqlite`、`meta.sqlite-wal`、`meta.sqlite-shm`：SQLite WAL 模式（`PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;`）事务元数据库；
- `cas/blobs/<2char>/<2char>/<blake3_64hex>`：经过流式校验与物理刷盘后通过原子 `rename(2)` 发布的只读内容对象（权限 `0400`）；
- `cas/staging/<tmp_uuid>.part`：**EpochFS 自建内部未提交暂存区，为崩溃恢复自动清理动作唯一允许删改的临时对象目录，严禁触碰工作区内任何用户或构建工具临时文件**；
- `backing/main/` 与 `backing/branches/<branch_id>/`：Loopback-Backed FUSE 底层受管工作树存储目录（同文件系统内的 `cas/staging/` 与 `cas/blobs/` 保证原子重命名；分支间采用同目录文件系统硬链接结合对称 `cow_break_if_shared` 写时复制断链）；
- `locks/restore_intent.json`：`epoch restore` 两阶段恢复预写意图与中断状态锁定文件；
- `run/control.sock`：`epoch run` 控制面注册本地 UNIX 域套接字（权限 `0600`）。

### 4.4 统一《采集、归档、恢复与外部边界声明表》

为确保规划总册、各详细设计分册与后续评测报告在过滤、恢复、敏感文件与越界处置上口径 100% 一致，表 4-2 确立全系统统一的六类对象行为边界（严格对齐 [README.md](../README.md) §5.2、[分册一](./01_VFS_AND_ATTRIBUTION.md) §2.3/§5、[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §2.3 与 [分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §3）：

| 对象类别 | 事件采集与归因范围 | 内容版本归档策略 | `restore / fork` 恢复与派生行为 | 越界或异常处置原则 |
| :--- | :--- | :--- | :--- | :--- |
| **普通工作树受管文件**（源码、配置、文档等非 `.git/`、非敏感规则文件） | 采集完整读写与目录变更事件并生成包含六要素的 `AttributionEvent` | 保留操作前后 `BLAKE3` 内容哈希与完整版本对象至 `cas/blobs/`（P0 全量模式按统一契约归档全部非敏感受管文件） | 按目标历史状态恢复文件内容与基础元数据；可完整派生至 `fork` 分支工作区（硬链接+对称 CoW 断链） | 恢复前预检（对象完整性、磁盘空间余量、活跃锁）失败时严格保持恢复前原状；若物化中途异常中断，须在 `locks/restore_intent.json` 显式标记未完成恢复状态并支持 `--abort-unfinished` 回退或 `--resume-unfinished` 幂等续恢复，严禁静默停留于半恢复态 |
| **Git 仓库元数据目录（`.git/`）** | 采集关键引用与索引变更事件，通过 `GitLockMonitor` 实时感知 `.git/*.lock` 事务锁与多步状态目录 | 归档完整对象与引用快照以支撑整仓级灾难恢复 | **`restore` 默认仅恢复非 `.git/` 工作树**（保护近期手动 `git commit` 与 `HEAD`）；显式传入 `--include-git` 时连同 `.git/` 整仓恢复 | **Git 命令活动期间（存在 `.git/*.lock` 或活跃 Git 写进程）拒绝并发 `restore`** 并返回 `E_GIT_LOCK_ACTIVE`，防止破坏仓库结构 |
| **敏感凭据文件**（匹配 `.env`、`.env.*` 排除 `.env.example` 等模板、`*.pem`、`*.key`、`id_rsa*`、`id_ed25519*` 等） | 记录访问/修改审计事件与状态摘要 `REDACTED_SENSITIVE:<keyed_digest>`，标记敏感属性 | **默认绝不将明文内容写入持久 `cas/blobs/` 历史库**（支持配置对 `agent:*` 主体只读阻断） | 因不归档历史明文，执行 `restore` 时**默认保留当前本地现存敏感文件不被覆盖清空**并输出明确提示；`fork` 时**默认不自动复制明文凭据**并输出告警 | 严禁静默删除或清空用户现有本地密钥文件 |
| **高频构建派生目录**（如 `target/`、`__pycache__/` 等，**仅当启用 `[P1] --filter-profile build-bypass` 时**） | 按配置保留目录级与关键产物汇总审计事件，不产生全盘盲区 | P0 默认 `--filter-profile full` 全量归档；启用 P1 `build-bypass` 时跳过中间产物的逐次内容归档以控制写放大 | 恢复至历史源码版本后，跳过归档的派生目录标记为需重新构建（`.epochfs_needs_rebuild`）或按清理策略置空非受管缓存，绝不混用旧二进制产物冒充一致状态 | **评测报告必须显式披露是否启用该规则**，并列区分 `full` 全量归档与 `build-bypass` 过滤模式下的性能/存储数据 |
| **挂载点之外的外部系统路径**（如 `/tmp`、`~/.cargo`、系统库） | **属于不覆盖范围（`Out-of-Scope`）** | 不采集、不归档 | 不受工作区 `restore` 与 `fork` 影响 | 如实声明为系统采集边界（评测统计单列 `DeclaredOutOfScope`），不承诺跨挂载点全局监控 |
| **绕过 FUSE 挂载点直接读写底层存储目录（`backing_dir`）** | **属于违反使用契约的非支持行为（`Unsupported Usage`）** | 破坏在线 `InodeTable` 视图与元数据一致性假设 | 在线运行期间要求所有主体统一经由挂载点 `<mnt_dir>` 访问 | 不承诺在线实时旁路监控与拦截；仅在显式运行离线诊断（如完整性自检）时做被动哈希比对提示 |

表 4-2：EpochFS 采集、归档、恢复与外部边界统一声明表

---

## 5. 核心机制五要素与候选设计决策总览

### 5.1 核心子系统机制五要素（输入、输出、状态变化、失败行为、适用条件）

表 5-1 凝练汇总分册一至分册三的关键系统机制契约，确保每项赛题核心能力在设计和验收阶段具备无歧义的五要素闭环：

| 机制编号与名称 | 输入 | 输出 | 状态变化 | 失败行为 | 适用条件与分册出处 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`M-01` Loopback FUSE 拦截与幂等 `flush`** | `open`/`create`/`write`/`setattr`/`flush`/`release`/`rename`/`unlink` 及 `req.pid()` | POSIX 返回码/字节数；更新内存表及提交事件 | 动态维护 `InodeTable`（含 `unlinked` 句柄保护）与 `OpenHandleTable`；按 per-`fh` 独立 `dirty_since_open` 标记幂等提交至 CAS 与 SQLite；主归因优先写者 `last_writer_principal` | CAS 刷盘或 WAL 提交失败时保持脏标不变，向 `close(2)` 精确返回 `-EIO` 或 `-ENOSPC`；`restore` 后旧写句柄返回 `-ESTALE` | `/dev/fuse` 可用且经由挂载点访问；`MAP_SHARED` 脏页异步延迟至 `msync`/`flush`/`release` 捕获（[分册一](./01_VFS_AND_ATTRIBUTION.md) §2.2~2.3） |
| **`M-02` 三态可降级多主体归因与六要素生成** | `req.pid()`、`/proc/<p>/stat`、`cmdline`、可选 `cgroup` 与 `aya` eBPF `LineageGraph` | 含主体、操作、对象、前后状态、顺序、时间六要素 `AttributionEvent` | 维护 `SessionRegistry` 与 `ProcessCache[(pid, starttime_ticks)]` 防回绕；`Mode-Full` -> `CgroupProc` -> `Minimal`（`ProcStatRootAnchor` 免疫 `ptrace_scope=1`）逐级降级 | `/proc` 返回 `ESRCH` 或孤儿进程断链且 `environ` 遇 `EACCES` 时，**严禁猜归他人**，一律标 **`UNKNOWN_SESSION`** 并保留原始 PID/UID/命令行证据 | 受控实验覆盖 `User`+双智能体+$\ge 2$ 工具（[分册一](./01_VFS_AND_ATTRIBUTION.md) §3） |
| **`M-03` 两阶段整文件 CAS 与 WAL 提交** | 非敏感文件稳定快照流与元数据批次 | 只读对象 `cas/blobs/...` 与提交态 `EpochID` | 严格遵循“数据先于元数据”：写 `cas/staging/*.part` -> `fdatasync` -> `fchmod(0444)` -> 同文件系统原子 `rename` -> `fsync(dir_fd)` -> SQLite WAL `synchronous=FULL` 单协程 `COMMIT` | 任一步中断仅残留未提交 `.part` 或无引用孤立对象，已提交历史绝不指向缺失 Blob | `cas/staging` 与 `cas/blobs` 位于同一原生 `ext4` 分区且开启写屏障（[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §1.1~1.3） |
| **`M-04` 自适应写突发合并（Burst Coalescing）** | VFS 突变事件流、`PrincipalID` 与 `.git/*.lock` 状态 | 按波次原子封装的逻辑 `EpochID` | 同主体连续写入在 $W_{quiet}=250\text{ ms}$（上限 $W_{max}=2000\text{ ms}$）内合并；遇主体切换、`fsync`/`checkpoint`、关闭或 `.git/*.lock`（`GIT_LOCK_PAUSED`）强制封存切片 | 脏路径超队列上限（`2048` 路径 / `128 MiB`）进入同步背压；窗内新建即删除动作折叠保留审计轨迹 | 交互编码与编译工作流；参数可随 `[HV-03]` 调整（[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §2.1） |
| **`M-05` 五阶段可中断 `restore` 与硬链 CoW `fork`** | `<target_ref>`、`--include-git`、`--abort/resume-unfinished` | 还原的工作树/整仓，或隔离分支挂载点 | `restore` 执行 `Phase 0~5`：预检 -> 打锚点 `PreRestoreAutoBackup` -> 落盘 `locks/restore_intent.json` -> 物化（保本地敏感文件）-> 递增 `mount_gen`；`fork` 创建 $O(1)$ 分支元记录+硬链接并前置 `cow_break_if_shared` 断链 | 预检失败（缺失 Blob/空间不足/`.git/*.lock`）零改写保持原状；物化崩溃留意图文件阻断常规写，支持幂等撤销或续完成 | 底层同文件系统硬链接；`fork` 默认跳过敏感凭据明文拷贝（[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §2.3） |
| **`M-06` 五大并发场景状态机（`C1~C5`）** | 并发读/写/重命名/删除请求及活动期 `checkpoint`/`restore` | 确定系统调用响应、影子/拒绝/覆盖结果及冲突审计 | `C1` Per-Inode 稳定快照防跨主体撕裂；`C2` 乐观基线冲突按策略分发；`C3` 拓扑定序防重命名死锁与 `TOMBSTONE`；`C4` 截点 `T_cut` 排空与 `mount_gen` 旧 FD 拦截；`C5` 分支隔离 | `C3` 迟到者返回 `-ENOENT`；`C4` 排空超时 `DRAIN_TIMEOUT_MS=3000 ms` 返回 `E_DRAIN_TIMEOUT` 且不打半完成标签；`restore` 后旧 FD 写返回 `-ESTALE` | 保证文件系统时间点一致性，区分于代码业务可编译性（[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §3.2~3.3） |
| **`M-07` 四级持久化与仅清内部暂存恢复** | 守护进程重启初始化参数与 `store_dir` | 恢复报告与一致性挂载工作区 | 执行 `Step R1~R5`：`R1` SQLite WAL 自动重放；`R2` **严格且仅清扫 `cas/staging/*.part`**；`R3` 检出未完成 `restore_intent.json` 进入挂起保护；`R4` 核验关键 Blob 并吸收断电前突发窗口未提交漂移；`R5` 递增 `mount_gen` | 若关键历史 CAS 对象损坏则中止挂载报 `CorruptedCasObject`；严禁依据后缀猜测删除工作区内用户或工具临时文件 | 依赖正常 `ext4` 硬件刷盘；未满 250ms 突发窗整机掉电在 `R4` 对齐保留已落盘文件（[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md) §4.1~4.2） |
| **`M-08` `ReadSet` 两阶段捕获与反向失效** | FUSE `open`/`read`/`flush` 序列与新提交纪元净变更集 `net_changes` | 去噪 `read_set_entries` 与置位 `STALE` 的知识条目 | `open` 仅建句柄意图 + `read` 实际返回字节按所属版本入账（`H-01`，允许未封存突发窗 `read_at_epoch` 为空，`hash_verified = false` 禁绑知识，未封存绑定先触发同步封存核实），按 `(session, task, path, hash)` 合并；提交期凭 `idx_kdeps_path_hash` 仅对哈希实变路径在**同一 WAL 写事务 `COMMIT` 前同步触发（`H-02`）** $O(k(\log\lvert K_{\text{deps}}\rvert + d))$ 同事务失效；支持策略 A 保守 `revalidate` | SQLite 暂忙保留缓冲重试或报 `E_READSET_SYNC_RETRY`；`revalidate` 哈希不匹配返回 `E_DEPS_HASH_MISMATCH`；`query` 置 `"trustworthy_for_current_head": false` | 聚焦工作区受管文件哈希变更；纯 `mtime`/`chmod` 变动不误触发（[分册三](./03_READSET_KNOWLEDGE_SECURITY.md) §1~§2） |
| **`M-09` `.git/*.lock` 感知与正交共存** | VFS 命中 `.git/` 锁创建/重命名/删除与活跃 Git 写进程 | `GitTxState` 与锁保护拒止状态 | `GitLockMonitor` 实时追踪 `.git/*.lock` 与 `.git/rebase-merge/` 等多步态；`restore` 预检同步进行底层磁盘锁兜底扫描 | 活跃 Git 锁期间 `epoch restore` 立即拒绝返回 `E_GIT_LOCK_ACTIVE`（非零退出码），保证 `.git/` 全程通过 `git fsck` | 标准 Git 锁协议（[分册一](./01_VFS_AND_ATTRIBUTION.md) §5） |

表 5-1：核心子系统机制五要素汇总契约

### 5.2 `[D-候选设计]` 关键技术选型横向对比与回退触发条件总览

在 `[C-已确认约束]` 锁定的总体架构方向下，任何具体子方案均经过横向评估并附带明确的成立前提与回退触发条件，绝不以“模块组合”替代“正确性与代价分析”（表 5-2）：

| 决策领域 `[D-候选设计]` | 优先评估选定方案 | 替代对比方案 | 选择依据与成立前提 | 风险与回退触发条件 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 文件系统拦截方式** | **Loopback-Backed FUSE（`fuser` 底层目录代理）** | 纯内存虚拟 Inode FUSE；OverlayFS+异步扫描；`LD_PRELOAD`/`ptrace` | 将复杂 POSIX 锁、稀疏文件、硬链接与页缓存语义委托原生 `ext4` 底层 `backing/`，开发周期可控（3~4 天打通透传）且请求阻塞期可同步采集 `req.pid()`；避免 `LD_PRELOAD` 漏截静态二进制（Go/Rust）与 OverlayFS 异步丢短命进程上下文 | 若 `[HV-03]` 实测 `stat`/小文件遍历相对裸 `ext4` 损耗过高：开启受控 `entry/attr_timeout` 配合主动失效回调、调整页缓存策略，或启用 `[P1] build-bypass` 并列披露规则；若环境禁用 `/dev/fuse` 则明示不支持 |
| **2. CAS 对象存储粒度** | **整文件 BLAKE3 CAS + 分级 `zstd`**（`BlobStorageKind::WholeFile`） | `FastCDC` 变长分块 CAS；Delta-Chain 补丁链 | 单文件 `BLAKE3` 哈希与单对象原子 `rename` 路径极短，与 `ReadSet` 单文件校验天然对齐，消除 Manifest 多层图导致的 GC 与恢复复杂度，契合 9 天 P0 核心编码窗口；P0 对全部非敏感受管普通文件保持完整前后版本快照与 CAS 归档，保障 `restore`/`fork` 一致性 | 风险为高频局部微改较大文件产生整文件拷贝写放大（通过写突发合并缓解，并由 `ST-MICRO-EDIT` 专项测定）；`BlobStorageKind` 枚举预留 `ChunkManifestReserved` 供后续跨出 P0 周期的大文件分块演进 |
| **3. 多主体与工具归因通道** | **分层融合降级体系**（`aya` eBPF + `cgroup v2` 委派 + `ProcStatRootAnchor` `/proc` 锚点 + 信标） | 单一 eBPF 方案；单一 `/proc/<p>/environ` 方案 | 规避无 `CAP_BPF` 环境彻底失效与 `yama.ptrace_scope=1` 跨终端读取 `environ` 报 `EACCES` 的硬缺陷；即便降级至 `Mode-Minimal` 仍可依靠世界可读 `/proc/<p>/stat` 与 `pipe` 注册根锚点完成任务 2 受控三方验证 | 受 `[HV-01]`/`[HV-02]` 首周门禁检验：若遇 IDE 共享宿主代理盲区则触发 Level-1 止损锁定 `epoch run` CLI 主路径；无特权下二次 `fork` 孤儿进程诚实标 `UNKNOWN_SESSION` 并计入统计分母 |
| **4. 同文件并发写冲突策略** | **可配置三策略协调**（并发实验推荐 `Shadow-Diverge`，同步提供 `Strict-CAS` 与 `Audited-LWW`） | 单一强制 `LWW` 或单一硬拒绝 `Strict-CAS` | 单一 `LWW` 掩盖并发基线过期覆盖风险；单一 `Strict-CAS` 易致无合并重试能力的 CLI 脚本报错中断；`Shadow-Diverge` 使标准 CLI 工具链不因并发写冲突拒写（`-EACCES`）而意外异常中断，同时保持双版本可见与可审计；**真实存储异常（`-ENOSPC`/`-EIO`）及旧代际写（`-ESTALE`）仍返回显式错误码** | 若下游自动化构建脚本未感知影子文件名约定导致读取旧主文件，可显式切换 `--conflict-policy strict-cas` 强保护主版本或由开发者运行 `epoch diff` 消解合并 |
| **5. `epoch restore` 默认恢复范围** | **默认仅恢复非 `.git/` 工作树，显式 `--include-git` 才整仓恢复** | 默认连同 `.git/` 元数据整仓恢复 | 日常源码纠错回滚时保护用户最近执行的新 `git commit` 与分支指针不被抹除；当遭遇错误 `git reset --hard` 或坏 `git rebase`（场景 `S4`）时可通过 `--include-git` 完整挽救；全模式均受 `.git/*.lock` 并发拒止保护 | 若某些自动化脚本期望无参数恢复连带回退分支指针，可通过文档契约显式要求传入 `--include-git` |
| **6. 回退后过期知识重激活语义** | **策略 A：保守单向失效 + `can_fast_revalidate` 提示 + 显式 `revalidate`** | 策略 B：全依赖集哈希重匹配自动回置 `VALID` | 工作树源码虽回退，但外部环境（本地库状态、未受管变量）可能已漂移，自动将旧 `test_verdict` 复燃为 `VALID` 存在安全隐患；且策略 A 仅检查净变更路径 $O(k(\log\lvert K_{\text{deps}}\rvert + d))$ 而非全量反查其余依赖 | 若频繁 `git switch` 往返场景下静态 `summary` 条目重验证成本过高，后续可按 `KnowledgeKind` 对只读 `summary` 开放 `--revalidate-policy summary-auto` 开关，而 `test_verdict` 默认保持保守策略 A |

表 5-2：核心候选设计决策、替代对比与回退条件总览

```mermaid
sequenceDiagram
    participant AgA as Agent-A 进程
    participant AgB as Agent-B 进程
    participant VFS as EpochFS FUSE 拦截层
    participant Store as CAS 与 SQLite WAL
    participant CLI as epoch 控制与知识命令

    AgA->>VFS: 读取 f1 与 f2 获取实际返回内容版本 h1 与 h2
    VFS->>Store: H-01 按实际返回字节记录 ReadSet（read_at_epoch 可空）
    CLI->>Store: epoch knowledge record 同步封存核验并绑定 KA-101 为 VALID
    Note over AgA,CLI: 活动进程写入期间触发检查点与并发恢复隔离
    AgA->>VFS: 打开写句柄持续写部分字节流
    CLI->>VFS: 调用 checkpoint C1 建立非破坏性写栅栏至 T_cut
    VFS->>Store: 刷盘封存 T_cut 前已返回 fsync/close 与在途前缀快照
    VFS-->>AgA: 释放栅栏后原写句柄继续保持有效
    Note over AgB,Store: Git 变基或并发改写触发 STALE 与代际隔离
    AgB->>VFS: 运行 git rebase 修改 f2 为 h2_new
    VFS->>Store: H-02 同写事务 COMMIT 前同步置 KA-101 为 STALE
    CLI->>VFS: 执行 epoch restore C1 递增 mount_gen
    AgA->>VFS: 旧代际写句柄继续发起残留 write
    VFS-->>AgA: 检出 fh_gen 低于 mount_gen 返回 ESTALE 拦截覆盖
    CLI->>Store: Agent-B 查询 KA-101 返回 STALE 并阻断误信
```

图 5-1：活动进程检查点截点、`STALE` 知识失效传播与旧代际句柄 `-ESTALE` 隔离协同全链路时序图

---

## 6. 六维量化评测概要、全周期排期与风险止损矩阵

### 6.1 六维量化评测体系与科学基准概要（[分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md)）

为全面回应赛题任务 8 并保证后续实测过程客观、可复现、无修饰，EpochFS 在 `M4` 阶段依托统一自动框架在 **WSL2 Ubuntu 6.18 原生 `ext4` 分区**（硬校验魔数 `0xEF53` 并阻断 `/mnt/c` 9P 协议）执行六维量化评测，所有原始数据落盘于 `artifacts/eval/<eval_run_id>/`：

1. **实验环境与统计规范**：采用无特权对称缓存控制方案（冷态采用独立新路径配合 `posix_fadvise(DONTNEED)`；稳态采用 **1 次不计入统计的丢弃预热 + $N \ge 3$ 推荐 $N = 5$ 次正式轮次**），固定随机种子 `EPOCH_EVAL_SEED`，统一汇总 **均值、中位数、样本标准差、Min–Max 极差与 IQR**；**强制在每条实验记录与汇总表中并列披露 `--filter-profile`（`full` 全量归档与 P1 `build-bypass` 过滤组）**。
2. **区分维度的科学对照基准（不混淆指标类型）**：
   - **维度一（真实工作区语义、Git 共存与敏感文件边界）**：验证 POSIX 基础语义、`git commit/switch/reset/rebase` 全程通过 `git fsck --full --strict`、`cargo`/`pytest` 编译运行、`Antigravity`/`Codex CLI` 实机任务、`DeclaredOutOfScope` 单列边界，以及敏感文件四项铁律（`SensitiveLeakCount = 0`、`SensitiveLocalPreservationRate = 100%`）。
   - **维度二（多主体与工具链操作归因）**：通过确定性交叉读写生成器（混合写入载荷令牌与读/重命名/删除多维指纹对齐）产生 Ground Truth，强制拆分 **标准增强模式** 与 **无特权降级模式（禁用 `CAP_BPF` 与 `cgroup` 写入）** 独立验证任务 2 达标能力。所有 `UNKNOWN_SESSION` 事件 **全额计入 $FN$ 与 $\text{UnknownRate}$**，假阳性率采用标准 One-vs-Rest 公式 $\text{FPR}_c = \frac{FP_c}{FP_c + TN_c}$ 计算 $\text{FPR}_{\text{macro}}$ 与 $\text{FPR}_{\text{micro}}$（严禁将 $TP$ 放入分母或剔除未知事件美化得分）。
   - **维度三（I/O 与开发工具链性能）**：设置 **同机器、同 `ext4` 分区、同工具链版本、无 `EpochFS` 的原生裸 `ext4` 基线（`bare_ext4`）**，覆盖微基准（`MB-SEQ-IO` `128 MiB` 顺序流、`MB-RAND-4K`、`MB-META-SMALL`、`MB-STAT-MIX`）与宏基准（`MB-MACRO-GIT`、`MB-MACRO-CARGO`、`MB-MACRO-PYTEST`），计算相对均值/中位数耗时开销比与吞吐折损，用于闭合验证 `[HV-03]`。
   - **维度四（存储空间开销、写放大与去重比）**：严格分离测量“局部微改导致整文件拷贝写放大上限（`ST-MICRO-EDIT`，含爆发合并折叠效果）”与“内容寻址复用去重收益（`ST-DEDUP-REVERT` / `ST-DEDUP-FORK`）”，以及增量构建双配置对照（`ST-CARGO-PROFILE`），精确统计 $\text{SAF}_{\text{worktree}}$、$\text{SAF}_{\text{total}}$、$\text{WAF}$ 与 $\text{DedupRatio}$。
   - **维度五（故障注入、活动检查点与崩溃恢复完整性）**：采用“测试特性开关确定性阶段钩子（全仓统一环境变量 **`EPOCH_FAULT_POINT`**，对应 `H-04`） + 无钩子 Release 二进制随机异步 `SIGKILL`”混合注入全覆盖 `FI-01 ~ FI-07`（含客户端崩溃、CAS 暂存写入期崩溃、WAL 提交临界崩溃、活动写者检查点截点与旧句柄隔离、恢复中途中断续/撤测试、`ENOSPC` 预检保持原状、`.git/*.lock` 并发恢复拒止），强校验 `RPO = 0`、`DanglingRefCount = 0`、`StagingCleanupRate = 100%`（无注入时剩余为 0）、`UserTempFileSurvivalRate = 100%` 与 `SensitiveFileSurvivalRate = 100%`。
   - **维度六（文件规模、并发与历史深度扩展性）**：测定 `1k -> 10k -> 50k` 文件、`1 -> 2 -> 4` 并发会话与 `100 -> 1,000 -> 10,000` Epoch 的 `P50/P95/P99` 分位数延迟斜率。
3. **自动化交付脚本规划**：在后续编码期落地 `scripts/check_env.sh`、`scripts/build.sh`、`scripts/test_all.sh`、`scripts/fault_inject.sh`、`scripts/run_benchmarks.sh`、`scripts/plot_benchmarks.py` 与 `scripts/demo_e2e.sh`（当前 `M0` 阶段仅完成接口与判定规范设计）。

### 6.2 双人 `65:35` 团队分工、跨模块交接契约、GitHub 三态治理与全周期排期

#### 6.2.1 `65:35` 分阶段职责重构（纠偏初版草案）

针对“双人协同 + `2026-11-17 ~ 2026-12-11`（25 个自然日全周期）/ `2026-11-19 ~ 2026-12-11`（23 个自然日研发交付窗口）”约束，团队按 **`65%（成员 A 队长 @TlTlsky） : 35%（成员 B 队友 @partner-b，M1 开机前须替换为具备仓库 Write 权限的真实 GitHub 账号）`** 可投入有效工时假设 `[H]`，依托 `.github/zone_ownership.json` 的整文件互斥边界实施 **“解耦并行 + 交接契约驱动 + 人机分层协同”** 研发模式（详细逐阶段人时表与解耦预案见 [docs/05_TEAM_AND_GITHUB_WORKFLOW.md](./05_TEAM_AND_GITHUB_WORKFLOW.md)）：

- **成员 A（队长 `@TlTlsky`，约 `65%` 有效工时，`zone_a`）**：主责高耦合系统底层与存储恢复主干，包括 `crates/epoch-fuse`（Loopback-Backed FUSE 拦截、检查点 `vfs_op_gate` 排空栅栏、`mount_gen` 恢复代际隔离、`GitLockMonitor` `.git/*.lock` 保护）、`crates/epoch-core` 存储/并发/恢复主干（`cas.rs` 两阶段原子发布、`wal_store.rs` 单协程 WAL 事务及 **`H-02` `COMMIT` 前同步失效触发**、`epoch_dag.rs`、`concurrency.rs` `C1~C5` 与三大策略、`recovery.rs` 仅清内部 `cas/staging/` 崩溃恢复、`restore_fork.rs` 五阶段可中断恢复与硬链 CoW，并**随存储/恢复功能同步交付与分册四严格同名的 `EPOCH_FAULT_POINT` 确定性故障注入钩子 `fault_point.rs` 与恢复断言日志**）、`crates/epoch-cli` 写路径命令（`cmd_{mount,checkpoint,restore,fork,gc}.rs`）与 `docs/notes_a/**`；在 `M1` 主牵头 **`[HV-01]`**，并主导 `S2`/`S3` 联调。
- **成员 B（队友 `@partner-b`，约 `35%` 有效工时，`zone_b`）**：
  - **`M1` 独立牵头 `[HV-02]` 与裸机基线脚本**：**不等待成员 A 的 FUSE 挂载完工**，直接独立构建并实测 `epoch run` 会话信标、普通用户权限下 `/proc/<pid>/stat` 读取与 `cgroup v2` 委派探测及 `Mode-Minimal` 降级归因原型，同时率先搭建无本系统依赖的**裸 `ext4`（`bare_ext4`）基准测量脚本与交叉读写 Ground-Truth 发生器**；
  - **`M2` 独立交付逻辑子模块与渐进式评测接入**：负责 `crates/epoch-core` 中的 **`ReadSet` 去噪记录器（`readset.rs`，`H-01`）、`KnowledgeArtifact` 反向依赖失效引擎（`knowledge.rs`，`H-02`）与敏感文件分类器（`security_filter.rs`，`H-03`）**、负责 `crates/epoch-cli` 启动/查询子命令（`cmd_{run,history,diff,audit,knowledge}.rs`）及可选增强 `crates/epoch-ebpf`、以及 `scripts/**`、`benches/**`、`docs/notes_b/**`；随成员 A 暴露的 `EPOCH_FAULT_POINT` 同步接入 `scripts/fault_inject.sh`、`scripts/test_all.sh` 与六维评测复核脚本，并主导 `S1`/`S4` 联调；
  - **受门禁管控的 `[P1-Stretch]` 显示层例外项（`viewer/`）**：仅当 `12-04` 满足核心与 CLI 冻结门禁全绿、评测与故障脚本已完整试跑且成员 B 有余力时，于 `12-05 ~ 12-07`（`12-07 24:00` 强制封口）实施。
- **AI 辅助协同角色**：复用现有 **`Antigravity (Gemini Ultra)`** 与 **`Codex CLI (ChatGPT Plus)`** 开展跨模块实现、独立并发/SQLite 审查及 `S1`/`S2` 异构被测验证；双方工作流由根目录 [AGENTS.md](../AGENTS.md) 前置引导按区作业，**最终权限与合入判定一律以 `.github/scripts/ci_guard.py` 确定性检查为准**。

#### 6.2.2 跨模块运行期交接契约（`H-01 ~ H-04`）与共享夹具规范

| 契约编号 | 交接边界 | 精确调用时点、数据类型与失败/降级约束 |
| :--- | :--- | :--- |
| **`H-01`** | `epoch-fuse`（A） $\rightarrow$ `epoch-core::readset`（B） | 1. **按实际返回字节定版本**：`open` 仅登记句柄上下文，**严禁在 `open` 阶段锁死可能过期的哈希**；必须在 `read`（或映射页读取）实际向调用方返回字节时，按返回字节所属实际内容版本入账。<br>2. **未封存写突发窗口**：若文件已改写并确认新 `blob_hash` 但自动微纪元尚在合并窗等待封存、尚无已提交 `EpochID`，**允许 `read_at_epoch` 为空（Rust `Option<u64>` / SQLite `INTEGER NULL`），严禁错挂旧纪元**。<br>3. **降级与知识绑定红线**：并发极端窗口或未校验映射页无法确认哈希时置 `hash_verified = false`（SQLite `0`，`blob_hash` 可为 `NULL`）。**`hash_verified = false` 仅作审计与覆盖率统计，严禁用于绑定或验证 `KnowledgeArtifact`；`hash_verified = true` 但 `read_at_epoch IS NULL` 的记录执行 `epoch knowledge record` 前必须先触发挂起突发同步封存，并核实目标文件在已提交纪元中仍为该 `blob_hash` 方可绑定**。 |
| **`H-02`** | `epoch-core::wal_store`（A） $\rightarrow$ `epoch-core::knowledge`（B） | **同事务 `COMMIT` 前同步失效**：必须在产生工作树实质内容变更的**同一个 SQLite WAL 写事务（`BEGIN IMMEDIATE`）内、执行 `COMMIT` 之前**同步调用并完成 `KnowledgeArtifact` 失效更新（`VALID -> STALE`）；若该写事务因任何异常回滚，关联 `KnowledgeArtifact` 状态原样保持变更前原值（如 `VALID`）。 |
| **`H-03`** | `cas` / `restore_fork` / `fuse`（A） $\rightarrow$ `security_filter`（B） | 输入相对路径与可选前 4 KiB 采样字节：敏感文件拒绝明文写入 CAS（改为带盐摘要 `REDACTED_SENSITIVE:<keyed_digest>`）；`restore` 默认保留本地现存敏感文件并提示；`fork` 默认跳过明文拷贝并告警；规则初始化失败 Fail-Closed 拒挂。 |
| **`H-04`** | `fault_point.rs`（A） & `cmd_{history,knowledge,audit}`（B） $\rightarrow$ 评测 / `viewer/`（B） | 全仓统一故障注入环境变量 **`EPOCH_FAULT_POINT`**（禁用异名）；`viewer/` 仅消费已承诺结构化输出的 `epoch history --json`、`epoch knowledge list` 与 `epoch audit --export <jsonl>`（**不含未承诺 JSON 的 `epoch diff`，严禁直连 `meta.sqlite` 内部表**）。 |

- **共享标准夹具 `fixtures/handover_trace_v1.jsonl`（归属 `contract_zone`）**：覆盖正常贯通流及两个强制反例——**反例 `N1`**（`open` 后、`read` 前文件被并发覆写，断言 `ReadSet` 记录 `read` 实际返回的新版本哈希而非 `open` 旧哈希）与 **反例 `N2`**（纪元写事务在执行 `H-02` 后、`COMMIT` 前因 `EPOCH_FAULT_POINT=wal_before_commit` 或异常 `ROLLBACK`，断言 `KnowledgeArtifact` 保持 `VALID`）以及 `hash_verified = false` 禁绑断言；在 `M2` 中期通过 `crates/epoch-core` 无 FUSE 模拟单测、**`M2` 末（`12-01` 前）真实挂载两步贯通**。

#### 6.2.3 三态线性 GitHub 协同治理、`12-04` 冻结例外门禁与全周期排期

1. **三态协同门禁与主干线性铁律**：
   - **纯线性快进历史**：`refs/heads/main` 仅接受快进式单亲线性提交（所有拉取执行 `git pull --rebase`，所有 PR 合入统一使用 **Squash Merge**）；**本地 `pre-push` 与云端 `main-push` 均拦截 `--min-parents=2` 合并提交防 Evil Merge**。
   - **单一分区优先级（`.github/zone_ownership.json`）**：加载即校验 `zone_a` 与 `zone_b` 互斥（重叠报 `CONFIG_OVERLAP_ERROR`）；判定顺序为 **`contract_zone` 最高优先级 $\rightarrow$ `zone_a`/`zone_b` 独占区 $\rightarrow$ `unclassified`（等同契约区，禁直推）**；日常手记隔离于 `docs/notes_a/**` 与 `docs/notes_b/**`，主文档与 `crates/*/Cargo.toml` 整文件归契约区。
   - **三态检查行为与退出码**：① **本地 `pre-push`**：读取 `stdin` refspec，仅对 `refs/heads/main` 逐提交检查 `diff-tree -z --root -M`，拦截越界直推；② **云端 `pull_request`（`pr`）**：放行契约/跨区修改并运行分区自检、Markdown/Mermaid L1 门禁及条件 Cargo 检查，契约/跨区 PR 须经提交人之外的**另一名成员（异人审核）**对最新 Commit `Approve` 后 Squash Merge；③ **云端 `main-push` 巡检**：若单亲提交触及契约/跨区/对方区/未分类，调用 GitHub API 核验关联 PR 同时满足 `merged_at != null`、`base.ref == "main"` 且 `merge_commit_sha == sha`（合规返回 **`0`**，违规返回 **`1 POLICY_VIOLATION`**，API 异常返回 **`2 VERIFICATION_API_ERROR`**）。
   - **主干回退规程（目标 $\le 10$ 分钟）**：严禁 `git reset --hard` + `force-push`，统一采用 `git revert <bad_sha>`（仅涉己方独占区直推，涉 `contract_zone` 或跨区则发起 `hotfix/revert-<sha>` 紧急 PR Squash Merge）。
2. **`2026-12-04 24:00`（`G3`）核心/CLI 冻结与 `[P1-Stretch]` `viewer/` 例外门禁**：
   - `2026-12-04 24:00` 严格冻结全部 `crates/*` 核心实现、SQLite Schema 与 CLI 接口签名；
   - 独立目录 **`viewer/`** 为唯一的显示层冻结例外项，仅当 `12-04` 满足“核心 `S1~S4` 全通 + 六维评测与故障注入脚本已完整试跑 + 成员 B 具备富余独立工时”三前提时方于 **`12-05 ~ 12-07`** 实施，且 **`12-07 24:00` 强制封口**；若 `M4` 评测需支援或未收口立即整目录裁剪，绝不挤占 `M5` 封板期。

表 6-1 将 `M0` 规划与后续 `M1 ~ M5`（`2026-11-19 ~ 2026-12-11`，23 个自然日）统一纳入 `25` 日全周期预算，明确双人按 `65:35` 分阶段交付物、**退出门禁（`G0 ~ G5`）** 与 **止损裁剪线（`CL1 ~ CL3`）**：

| 阶段（预计人时） | 日期区间（天数） | 核心研发与双人独立交付物（`65%` A : `35%` B） | 退出门禁（Exit Gate） | 止损裁剪线（Cut-Line） |
| :--- | :--- | :--- | :--- | :--- |
| **`M0`**<br>规划冻结基线 | `2026-11-17` — `2026-11-18`（2 天） | **方案规划、详细设计与治理底座冻结**：完成 `README.md`、`docs/00` ~ `docs/05`、`AGENTS.md` 及 `.github/` 门禁套件定稿与跨分册对齐 | **`G0`（11-18）**：L1/L2、Mermaid 及三态门禁沙箱验证全部通过 | 无裁剪；确保设计与契约边界冻结 |
| **`M1`**<br>A: `20~26 h`<br>B: `11~14 h` | `2026-11-19` — `2026-11-22`（4 天） | **首周门禁、脚手架与 GitHub 协同验收**：<br>• **A**：PR 初始化 `crates/` Workspace 与契约文件，跑通 `fuser` 最小挂载，**主牵头 `[HV-01]`**<br>• **B**：**不等 FUSE 完工，独立牵头 `[HV-02]`**（`epoch run`/降级归因原型）并率先完成**裸 `ext4` 基线脚本与交叉读写生成器** | **`G1`（11-22）**：Git/`cargo`/`pytest` 挂载连通；`[HV-02]` 双权限达标；**GitHub `M1` 演练**：替换 `@partner-b` 真实账号并完成双人独占区直推 + 契约 PR 异人 Review Squash Merge 绿灯留证 | **`CL1`（11-22 24:00）**：无 `CAP_BPF` 或遇 IDE 共享宿主盲区立即锁定 `epoch run` CLI 主路径 + `Mode-Minimal` 推进 |
| **`M2`**<br>A: `42~56 h`<br>B: `23~30 h` | `2026-11-23` — `2026-12-01`（9 天） | **P0 核心闭环并行研发与真实挂载联调**：<br>• **A**：`cas.rs`/`wal_store.rs`（`H-02` `COMMIT` 前失效）/`C1~C5`/仅清 `cas/staging/` 恢复/`restore_fork.rs`/写路径 CLI + **`fault_point.rs`（`EPOCH_FAULT_POINT`）**<br>• **B**：`readset.rs`（`H-01`）/`knowledge.rs`（`H-02`）/`security_filter.rs`（`H-03`）/查询启动 CLI/可选 `epoch-ebpf` + 故障/评测脚本接入 | **`G2`（12-01）**：`cargo test --workspace` 全绿；`FI-01~05` 跑通；`fixtures/handover_trace_v1.jsonl`（含 `N1`/`N2`）于模拟单测及 **`M2` 末（`12-01` 前）真实 FUSE 挂载两步贯通** | **`CL2` 预检（12-01 24:00）**：若 P0 核心收敛滞后，立即暂缓全部 `[P1]` 准备 |
| **`M3`**<br>A: `14~19 h`<br>B: `8~11 h` | `2026-12-02` — `2026-12-04`（3 天） | **端到端联调与核心/CLI 冻结**：A 主导 `S2`/`S3` 联调与可选 `[P1]` 评估；B 主导 `S1`/`S4`、`scripts/demo_e2e.sh` 与六维/故障脚本完整试跑，固化 CLI JSON/JSONL 导出契约 | **`G3`（12-04 24:00 功能冻结）**：`S1 ~ S4` 连续全通；**冻结全部 `crates/*` 核心实现与 CLI 接口**；核验 `[P1-Stretch]` `viewer/` 三前提 | **`CL2` 终断（12-04 24:00）**：未稳妥收口或试跑未毕则砍掉全部 `[P1]`/`[P2]` 与 `viewer/` 资格，全力保 `P0` 冻结 |
| **`M4`**<br>A: `18~24 h`<br>B: `10~14 h` | `2026-12-05` — `2026-12-08`（4 天） | **六维量化评测与 `[P1-Stretch]` 例外窗**：<br>• **B**：主导运行 `scripts/run_benchmarks.sh`（裸 `ext4` $\ge 3$ 次推荐 5 次重复）、交叉读写 Ground Truth、`FI-01~07` 注入与梯度测试，关闭 `[HV-03]`/`[HV-04]` 并出图；满足三前提时于 **`12-05 ~ 12-07`** 实施 `viewer/`（仅消费已承诺 CLI 导出，不含 `epoch diff`）<br>• **A**：仅修复暴露的稳定性 Bug（禁加核心功能） | **`G4`（12-08）**：全部原始数据（`trials_raw.jsonl`、`attribution_matrix.json`、`fault_injection.jsonl`、`summary_metrics.csv`）与图表产出且纯净环境一键复现脚本跑通 | **`CL3`（12-07 24:00）**：大规模梯度超时则降档最高档保 `D1~D5`；`viewer/` 至 `12-07 24:00` 未收口或 `M4` 需 B 支援则立即整目录裁剪 |
| **`M5`**<br>A: `12~16 h`<br>B: `6~9 h` | `2026-12-09` — `2026-12-11`（3 天） | **交付封板与提交**：A 与 B 协同依 `[OQ-01]` 核对打包格式，回填实测报告章节、录制高清演示视频并校验四件套复现性（`viewer/` 绝不挤占本阶段） | **`G5`（2026-12-11 硬死线）**：正式提交完整参赛作品包 | 无扩展窗口；`12-09` 准时切入整理封板 |

表 6-1：`2026-11-17` 至 `2026-12-11`（25 天全周期 / 23 天研发窗口）`65:35` 排期、门禁与止损线总表

```mermaid
flowchart LR
    M0["M0 设计与治理底座 11-17 至 11-18"] --> G0{"G0 文档与沙箱通过"}
    G0 --> M1["M1 65-35并行与HV-01/02/GitHub演练 11-19 至 11-22"]
    M1 --> CL1{"CL1 11-22 权限或宿主代理受阻?"}
    CL1 -->|"G1 达标含真实PR留证"| M2["M2 核心开发与12-01真挂载贯通H-01至H-04"]
    CL1 -->|"触发 CL1 切换 CLI 与保底归因"| M2
    M2 --> G2{"G2 12-01 单元夹具与恢复全通"}
    G2 --> M3["M3 S1-S4联调与脚本试跑 12-02 至 12-04"]
    M3 --> G3{"G3 12-04 24:00 核心CLI冻结与viewer准入"}
    G3 -->|"条件全满足 启用12-05至12-07 viewer"| VIEW["B独立窗口开发 viewer 仅消费CLI导出"]
    G3 -->|"存在滞后或试跑未毕 触发CL2"| DROP["砍掉P1与viewer 保P0冻结"]
    VIEW --> CL3{"CL3 12-07 评测梯度与viewer收口?"}
    CL3 -->|"均达标"| G4["G4 12-08 六维评测退出门禁通过"]
    CL3 -->|"未收口或M4需支援"| TRIM["立即裁剪viewer并保D1-D5"]
    DROP --> G4
    TRIM --> G4
    G4 --> M5["M5 交付封板 12-09 至 12-11"]
    M5 --> G5["G5 2026-12-11 硬死线提交"]
```

图 6-1：全周期里程碑（`M0~M5`）、`12-04` 核心/CLI 冻结、`viewer/` 例外准入与三级止损线决策流图

### 6.3 全局待确认事项与待验证假设台账（`[OQ]` / `[HV]`）

全套文档严格消除裸露空白与未登记臆测，所有依赖运行环境、外部智能体或实机测量的条目统一纳入表 6-2 管理：

| 编号 | 性质与定位 | 当前默认假设与待决事项 | 影响范围 | 验证节点与量化判定标准 | 不可用或超标时的工程降级对策 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`[OQ-01]`** | 待确认事项 | 大赛 `2026-12-11` 最终提交包的具体目录命名、压缩格式与演示录屏时长上限（默认按“源码仓库 + 一键构建评测演示脚本 + 技术报告 + 演示录屏”四件套准备） | `M5` 交付打包与视频录制 | `M0` 起持续核对赛方通知，**`M5`（`12-09`）终核锁定** | 按最新官方通知通过打包脚本调整封装目录与录屏时长，不触动核心代码实现 |
| **`[HV-01]`** | **首周第 1 门禁** | `Antigravity` 在 WSL2 FUSE 挂载工作区内的实际进程执行形态及子进程调用链能否完整落入归因链；挂载点内能否跑通基础 Git/`cargo`/`pytest` | 场景 `S1` 主被测连通性与 P0 基础可行性 | **`M1`（`11-19` — `11-20`，最迟 `11-21`）**：挂载运行 `git`/`cargo`/`pytest` 退出码 0，`epoch audit` 可清晰区分主次会话及子进程 | 若观测到 IDE 远端共享宿主守护进程复用导致无法拆分多会话边界，**立即执行 `CL1` 降级**：切换为 `epoch run` 显式启动 WSL2 内独立 CLI 智能体会话作为受控验收主路径，并在技术报告如实披露守护进程代理边界 |
| **`[HV-02]`** | **首周第 2 门禁** | 目标验收权限（普通用户无 `root`/无 `CAP_BPF`）下，启动器会话信标、`/proc/<pid>/stat` 读取与 `cgroup v2` 用户子树委派权限的真实可用性及继承稳定性 | 归因模式选型（`Mode-Full` / `CgroupProc` / `Minimal`）与任务 2 达标 | **`M1`（`11-21` — `11-22`）**：探测 `ptrace_scope`、`hidepid` 与 `cgroup` 写权限；在强制禁用 eBPF 与 cgroup 的 `Mode-Minimal` 下独立跑通“用户 + 2 智能体/会话 + $\ge 2$ 工具”受控实验 | 无 `CAP_BPF`/`cgroup` 时平滑降级至 `Mode-Minimal`（`ProcStatRootAnchor` 免疫 `ptrace_scope=1`）；任何脱钩孤儿进程无法确认归属时**严格标记 `UNKNOWN_SESSION` 且全额计入 `FN` 与 `UnknownRate` 统计分母，严禁剔除美化数据** |
| **`[HV-03]`** | 基准验证假设 | Loopback-Backed FUSE + 整文件 BLAKE3 CAS + SQLite WAL (`FULL`) 在 WSL2 原生 `ext4` 运行 `cargo`/`pytest`/`git rebase` 的耗时开销比与存储放大处于工程可接受区间 | 任务 8 性能/存储对比结论、FUSE 缓存参数与 P1 决策 | **`M4`（`12-05` — `12-06`，`M2` 末预估）**：在同环境无本系统裸 `ext4` 基线上执行 $\ge 3$ 次（推荐 5 次）重复对照评测 | 1）开启受控 `entry/attr_timeout` 配合主动失效及优化突发合并窗（`250ms -> 500ms`）；2）跳过高熵二进制与极小文件无效压缩；3）在**并列披露 `full` 与过滤组双数据**前提下启用 `[P1] --filter-profile build-bypass`（后续周期可通过 `ChunkManifestReserved` 演进大文件分块） |
| **`[HV-04]`** | 并发稳定性假设 | 活动进程运行期间触发 `checkpoint` 的写栅栏排空时延 $\Delta T_{drain}$，以及 `epoch restore` 递增 `mount_gen` 返回 `-ESTALE` 对实际工具链的交互稳定性 | 场景 `S2` 恢复保护、场景 `S3` 检查点延续性 | **`M2` 末（`11-30` — `12-01`）与 `M4`（`12-07`）**：执行 `FI-04` 压测观测排空时延与旧句柄拦截退出表现 | 若长阻塞写使排空逼近 `3000 ms` 上限，缩短等待上限按策略截取 $T_{fence\_start}$ 稳定快照或安全超时退回 `E_DRAIN_TIMEOUT`；若特定工具对 `-ESTALE` 触发死循环重试，按配置路径映射 `-EIO` 促其快速退出 |

表 6-2：全局 `[OQ]` 与 `[HV]` 不确定性控制及降级台账
