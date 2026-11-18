# 分册一：工作区文件拦截、多主体操作归因与 Git 共存详细设计

> **项目代号**：`EpochFS（纪元工作区）` — 面向编码智能体的版本化与可溯源工作区系统  
> **Run ID**：`run-20261117-010700`  
> **所属阶段**：`M0` 方案规划与详细设计阶段（纯文档交付 `eng_doc`，不含原型源码或实测结果；性能与开销目标值均以待验证假设及实验判据形式呈现）  
> **覆盖赛题任务**：任务 1（工作区透明文件拦截）、任务 2（多主体与工具链操作归因）、任务 7（与现有 Git 开发流程正交共存）  
> **核心模块归属**：`crates/epoch-fuse` `[P0]`、`crates/epoch-ebpf` `[P0-可选增强]`、`crates/epoch-cli` `[P0]`、`crates/epoch-core` `[P0]`（以及 `[P2]` 跨平台扩展抽象预留）  
> **四级标签图例**：`[R-赛题硬要求]` | `[C-已确认约束]` | `[D-候选设计]` | `[H-待验证假设]`

---

## 1. 设计目标、约束边界与统一采集范围

### 1.1 问题定位与四级分类输入

在编码智能体与开发者协同修改同一代码仓库的工作场景中，传统操作系统文件系统仅保留最终磁盘状态而丢失“由谁、通过何种工具、在何种读取前置下、将文件从何状态改为何状态”的完整上下文；而单纯依赖 `git commit` 只能捕获人工或阶段性提交，无法覆盖高频编辑过程、构建或测试子进程副作用，也难以在多智能体并发交互下提供细粒度回退与溯源能力。

本分册在以下 **`[C-已确认约束]`** 条件下展开具体子系统设计：
- **时间与人力约束**：双人团队（2 名开发者协同）开发，总周期 `2026-11-17` 至 `2026-12-11`（其中 `M0` 文档冻结为 11 月 17 日—18 日，`M1` 首周门禁为 11 月 19 日—22 日，`M2` P0 核心闭环编码为 11 月 23 日—12 月 1 日）。
- **主验收平台**：`Linux x86_64`，基于本机 WSL2 Ubuntu Kernel 6.18 原生 `ext4` 分区（明确规避 `/mnt/c` 9P 协议干扰）；无 macOS 与 `aarch64` 设备。
- **研发与被测资源**：Rust 开发语言；复用现有 `Antigravity (Gemini Ultra)` 作为主力辅助研发与主被测智能体，`Codex CLI (ChatGPT Plus)` 作为辅助审查与第二异构被测智能体。
- **总体技术方向**：Linux FUSE 用户态文件系统 + 进程级多主体归因 + 内容寻址对象存储（CAS）与 SQLite WAL 事务元数据。

对应赛题核心需求 **`[R-赛题硬要求]`**，本分册必须达成以下闭环设计：
1. **透明拦截与兼容工作流**：挂载工作区无需修改 `git`、`cargo`、`rustc`、`pytest` 或智能体自身代码即可透明拦截文件读写与目录元操作，完整走通端到端场景 `S1`、`S3`（活动进程检查点句柄延续性）与 `S4`（Git 共存），并为场景 `S2` 提供确定的 VFS 层冲突错误返回与恢复句柄失效边界。
2. **六要素精细归因**：每次有效文件系统变更均生成包含**主体、操作、对象、前后状态、顺序、时间**六要素的 `AttributionEvent`，能够区分开发者终端 `User`、两个独立智能体会话（`Agent-A`、`Agent-B`）以及至少两种调用工具/子进程（如 `git`、`cargo`/`rustc`、`pytest`）。
3. **权限降级诚实性与受控达标**：在无 `root` / 无 `CAP_BPF` / 无 `cgroup v2` 委派权限的受限环境下具备明确降级链路，如实标记不可溯源进程为 `UNKNOWN_SESSION` 并保留原始证据，且在降级模式下仍能够完成任务 2 规定的受控归因验收实验。
4. **Git 正交共存与保护**：保证 `git commit`、`git switch`、`git reset`、`git rebase` 全程通过 `git fsck` 校验，明确 `.git/*.lock` 并发保护规则与 `epoch restore` 的 `--include-git` 语义边界。

### 1.2 采集、归档与外部边界统一声明映射

为确保本分册 VFS 拦截行为与总体边界规范、分册二存储策略及分册四评测方法完全一致，表 1-1 规定了各对象类别在拦截层与归因层的精确行为边界：

| 对象类别 | VFS 拦截与事件采集行为 | 内容快照与归档规则 | `restore` / `fork` 交互边界 | 异常处理与披露要求 |
| :--- | :--- | :--- | :--- | :--- |
| **普通工作树受管文件**（源码、配置、文档等非 `.git/` 文件） | 全量拦截 `open/write/flush/rename/unlink/symlink/setattr` 并生成六要素 `AttributionEvent` | `flush` 时向 `cas/staging/` 写新对象并原子发布至 `cas/blobs/`，记录 `pre_state` 与 `post_state` | 默认受 `epoch restore` 恢复范围覆盖；可完整派生至 `fork` 分支目录 | 恢复前预检失败保持工作树原状；`restore` 成功后递增恢复代际号，旧写句柄后续写入返回 `-ESTALE` |
| **Git 元数据目录（`.git/`）** | 采集关键引用/索引事件，实时监控 `.git/*.lock` 活跃锁与进行中 Git 目录状态 | 默认随工作区操作记录事件与对象以支撑整仓恢复 | **`restore` 默认仅恢复非 `.git/` 工作树**；仅当显式传入 `--include-git` 时连同 `.git/` 整仓恢复 | 检测到活跃 `.git/*.lock` 或活跃 Git 写进程时，**拒绝并发 `restore`** 并返回 `E_GIT_LOCK_ACTIVE` |
| **敏感凭据文件**（匹配 `.env`、`*.pem`、私钥等规则） | 记录文件访问、创建、修改与删除的审计事件及元信息摘要（`is_sensitive = true`） | **默认不将明文内容写入 `cas/blobs/` 持久库**（`blob_hash = None`，仅记录大小、模式与属性标记） | `restore` 默认保留用户本地现有敏感文件不予覆盖清空并输出明确提示；`fork` 默认不复制明文凭据并输出告警 | 严禁静默清空或覆盖用户本地密钥文件 |
| **高频构建派生目录**（`target/`、`__pycache__/` 等，仅 P1 `--filter-profile build-bypass` 启用时） | 保留目录级与关键构建产物事件，可按规则跳过高频中间字节流 `pre/post` 哈希计算 | 可配置跳过中间产物内容写入 CAS 以降低编译写放大（默认 `full` 全量模式不跳过） | 恢复历史源码版本后，跳过归档的派生目录标记为需重新构建或按规则清理，绝不混用旧二进制冒充一致状态 | **评测报告必须强制显式披露**启用 `full` 还是 `build-bypass` 模式 |
| **挂载点之外的外部系统路径**（`/tmp`、`~/.cargo`、系统库等） | **不覆盖范围（Out-of-Scope）**：FUSE 仅作用于挂载点子树，不拦截跨挂载点路径 | 不采集、不归档 | 不受工作区 `restore` / `fork` 影响 | 在技术报告与评测边界章节如实声明为系统采集边界 |
| **绕过挂载点直改 `backing_dir`**（`~/.epochfs/workspaces/<ws_uuid>/backing/`） | **非支持用法（Unsupported Usage）**：在线运行期违反统一经过挂载点访问的契约 | 破坏在线 `InodeTable` 缓存与 CAS 历史连续性 | 可能导致在线元数据视图与底层文件不一致 | 不承诺在线实时监控阻断；仅在离线诊断命令中通过哈希比对被动提示异常偏差 |

---

## 2. 工作区文件拦截层设计（`crates/epoch-fuse`）

### 2.1 拦截子方案横向评估与选型 `[C][D]`

在已确认采用 **Linux FUSE 用户态文件系统** `[C]` 的总体技术方向下，针对具体文件系统代理模式及潜在替代方案，从 **POSIX 兼容性与静态二进制覆盖**、**同步归因获取能力**、**崩溃数据安全** 与 **双人小队 25 天总周期实现成本** 四个维度进行客观评估（见表 2-1）：

| 评估维度 | 候选方案 A：**Loopback-Backed FUSE**（`fuser` 底层目录透明代理） `[D-优先选定]` | 候选方案 B：**纯内存/虚拟 Inode FUSE**（元数据与对象全托管于用户态） | 候选方案 C：**OverlayFS（内核层联合挂载 + 异步扫描）** | 候选方案 D：**`LD_PRELOAD` / `ptrace` 运行时拦截** |
| :--- | :--- | :--- | :--- | :--- |
| **POSIX 兼容性与工具链覆盖** | **高（委托原生 `ext4`）**：天然继承 `ext4` 的 `flock`/`fcntl` 锁、稀疏文件、`lseek`、`chmod/utimens`、硬链接与原子 `rename` 语义，静态链接二进制（Go/Rust）与脚本语言工具均透明覆盖 | **中低**：需手动重实现全部目录树查找、硬链接引用计数、稀疏文件空洞、文件锁与截断边界，极易在 `git rebase` 或 `cargo` 增量编译期触发冷门 POSIX 边角错误 | **高**：内核 VFS 直接支持全部 POSIX 调用与 `mmap`，但对底层文件权限与 `upperdir` 合并存在跨层语义复杂性 | **低/极差**：`LD_PRELOAD` 无法拦截静态编译二进制（如 Go 工具链、部分 Rust 静态产物）与直接 `syscall`；`ptrace` 拦截导致编译型进程系统调用停顿开销过高且易干扰调试器 |
| **归因上下文同步性** | **同步可控**：内核 `/dev/fuse` 在每个 VFS 请求阻塞期间将调用线程 `tid`（即 `req.pid()`）传入用户态回调函数，目标线程此刻处于等待态，确保进程未在读取 `/proc` 前退出 | **同步可控**：同 Loopback-Backed FUSE | **缺失**：OverlayFS 本身不带操作主体上下文；外挂 `fanotify` 异步接收事件时，短命工具进程往往已退出导致 `pid` 失效或仅能看到聚合写入 | **直接位于上下文内**：`LD_PRELOAD` 可直接读自身环境变量，但无法阻挡未走 `libc` 的调用；`ptrace` 同步但侵入强 |
| **崩溃持久化安全窗口** | **可审计可控**：常规操作透传至受管 `backing/main/`（原生 `ext4`），即使 FUSE 守护进程崩溃，用户已通过 `write` 落入 `backing_fd` 的工作树数据仍在持久化目录中可查，不依赖内存回写 | **依赖自研日志完备性**：若对象只保存在内存缓冲而未及时刷盘，守护进程意外 `SIGKILL` 极易造成整棵工作树状态丢失 | **内核落盘可靠，但版本粒度粗糙**：只能看到最终 `upperdir` 状态，无法按操作序列切片捕获操作前后哈希并阻止无历史覆写 | **与历史版本割裂**：仅拦截接口层，无原子快照与回退栅栏机制 |
| **团队周期实现成本** | **可控（约 3~4 天打通基础读写透传）**：便于双人并行，另一侧同步开发 CAS 版本化、并发冲突控制与归因整合 | **高（超出 9 天核心开发预算）**：大量工时将消耗在 POSIX 目录一致性、内存回收与系统调用细节修补上 | **中（但归因耦合度高）**：需要结合 `fanotify` 或内核级 hook，且 WSL2 普通用户挂载 OverlayFS 的权限与 `xino` 选项受环境限制 | **高且维护脆弱**：需覆盖几十个 `open/openat/openat2/writev/pwrite64` 变体及多线程信号安全 |

#### 选择准则、成立前提与回退触发条件

- **选型结论 `[D]`**：选择 **Loopback-Backed FUSE（基于 `fuser` crate 的底层目录透明代理）** 作为 P0 优先实现路线。其核心工程判断依据为：**将复杂的 POSIX 文件内容存储与局部锁语义委托给 WSL2 原生 `ext4` 上的隔离底层目录 `backing/main/`，而将 `EpochFS` 的核心精力集中于 VFS 请求边界上的“主体归因、操作前后快照捕获、写入代际隔离与状态机并发仲裁”**。
- **成立前提**：
  1. 目标 Linux 环境存在可用的 `/dev/fuse` 设备且普通用户可执行挂载（在 `[HV-01]` 中于 WSL2 Ubuntu 6.18 实测验证）。
  2. 工作区所有参与主体统一经由挂载点 `<mnt_dir>` 访问（旁路直接读写 `backing_dir` 属于 `Unsupported Usage`）。
- **风险与局部回退触发条件**：
  1. **性能回退触发条件**：若 `[HV-03]` 基准测试中 `cargo check` 或 `git rebase` 的相对无 FUSE 裸 `ext4` 基线耗时比显著超出目标预期（例如大仓库 `stat`/小文件读取路径成为主要瓶颈），触发以下分级降载策略而不推翻 FUSE 架构：① 在只读元数据/未修改路径开启受控的内核 `entry_timeout` 与 `attr_timeout`（配合变更事件主动 `notify_inval_entry` / `notify_inval_inode` 失效），减少用户态上下文切换次数；② 针对非敏感高并发只读页开启 Kernel Page Cache 调优；③ 在 P1 阶段激活 `--filter-profile build-bypass` 跳过 `target/` 等派生目录的逐次 CAS 哈希，并在评测报告中如实披露过滤规则。
  2. **环境不可用边界**：若受限容器环境完全禁止 `/dev/fuse` 设备节点（`ENODEV` / `EPERM`），本系统不以残缺的 `LD_PRELOAD` 冒充完整 POSIX 版本化工作区，而将该环境记录为明确不满足总体技术前提的不支持边界。

### 2.2 Loopback-Backed FUSE 核心状态与关键路径设计 `[D]`

#### 2.2.1 核心内存状态表与双栅栏解耦设计

`crates/epoch-fuse` 通过严格的旁路隔离确保挂载点 `<mnt_dir>` 下仅呈现用户源码与 `.git/`，而将真实底层目录置于 `~/.epochfs/workspaces/<ws_uuid>/backing/main/`（`fork` 派生工作区对应 `backing/branches/<branch_id>/`）。守护进程内部维护三组核心并发状态：

1. **`InodeTable: DashMap<u64, InodeMeta>`**（工作区稳定 Inode 映射表）：
   - `ino: u64`（FUSE 对外暴露的稳定 Inode 号，根节点 `FUSE_ROOT_ID = 1`）。
   - `ino_gen: u64`（Inode 代际号，防止节点回收重用引发语义混淆）。
   - `rel_path: PathBuf`（当前相对工作区根目录的路径；若文件在仍被打开期间被 `unlink`，置 `unlinked = true` 并保留 `last_rel_path` 用于审计展示，确保不会与随后在原路径新建的同名文件混淆）。
   - `unlinked: bool`、`backing_ino: u64`、`is_git_meta: bool`、`is_sensitive: bool`、`is_build_bypass: bool`。
   - `cached_blob: Option<BlobHash>`（最近一次已知稳定内容哈希，用于惰性 `pre_state` 快速命中）。
2. **`OpenHandleTable: DashMap<u64, OpenHandleEntry>`**（打开文件句柄表，按内核每次 `open`/`create` 分配唯一 `fh: u64`）：
   - `fh: u64`、`ino: u64`、`ino_gen: u64`（**不静态缓存易因 `rename` 过期的路径字符串；所有事件生成与路径解析均通过 `InodeTable[ino]` 动态获取最新 `rel_path` 与 `unlinked` 状态**）。
   - `backing_fd: OwnedFd`（底层 `backing/main/` 上对应打开的文件描述符）。
   - `flags: i32`、`handle_restore_epoch: u64`（绑定打开时刻的工作区恢复代际号）。
   - `dirty_since_open: AtomicBool`（标识该 `fh` 自打开或上次已持久提交以来是否发生过未提交写修改）。
   - `pre_state: Option<FileStateSnap>`（`O_TRUNC` 时于打开截断前捕获；非 `O_TRUNC` 写入场景惰性延迟至首次实际变更时捕获）。
   - `opener_principal: PrincipalRef`、`opener_tool: ToolExecEvidence`。
   - `last_writer_principal: Option<PrincipalRef>`、`last_writer_tool: Option<ToolExecEvidence>`。
   - `burst_meta: WriteBurstMeta`（仅记录写突发合并元数据：首次脏写单调时间戳 `first_dirty_mono_ns`、末次写入时间戳 `last_write_mono_ns`、累计写入字节 `bytes_written_acc` 与写入次数 `write_ops`，**不缓冲文件载荷字节**）。
3. **双栅栏隔离状态（彻底解耦 Checkpoint 非破坏性截点与 Restore 破坏性句柄失效）**：
   - **`checkpoint_fence_seq: AtomicU64` 与 `vfs_op_gate: RwLock<()>`**：仅用于 `epoch checkpoint create <name>` 在建立时间点截点 $T_{cut}$ 时短时阻塞新进的写类 VFS 回调并排空已在途的 `write`/`flush`/`rename`/`unlink` 回调。**检查点创建完成并释放 `vfs_op_gate` 后，绝不递增 `min_valid_write_epoch`，也不使任何活动进程已持有的打开写句柄失效**，从而严格保障场景 `S3` 中在 `epoch checkpoint C1` 前后持续写入的子进程句柄无缝延续。
   - **`min_valid_write_epoch: AtomicU64`（即恢复代际号 `restore_epoch`）**：**仅在 `epoch restore` 执行破坏性工作区状态回退（工作树或整仓物化切换）时递增**。`write` / `setattr(size)` 等修改回调通过比对 `entry.handle_restore_epoch < min_valid_write_epoch.load(Ordering::Acquire)` 判定句柄是否已被工作区回退作废：若是，则立即返回 `-ESTALE` 阻止旧进程将旧时间线残余数据覆盖回刚恢复的工作区；若工作区仅经历过非破坏性的 `checkpoint`，`entry.handle_restore_epoch == min_valid_write_epoch` 恒成立，活动写句柄继续正常执行 `write(2)`。

#### 2.2.2 关键 VFS 系统调用拦截机制（五要素契约）

遵循“输入、输出、状态变化、失败行为、适用条件”五要素标准，以下精确定义核心拦截回调的行为：

1. **`open` / `create` 回调**：
   - **输入**：`ino`（或 `parent + name`）、`flags`（`O_RDONLY`/`O_WRONLY`/`O_RDWR`/`O_TRUNC`/`O_CREAT`/`O_APPEND`）、`mode`、请求上下文 `req.pid()`。
   - **适用条件**：文件非敏感阻断禁止模式；对挂载点内常规文件与 `.git/` 文件有效。
   - **状态变化**：
     - 解析当前线程归因上下文 `(principal, tool_exec)`。
     - 若仅含读标志（`O_RDONLY`），打开底层 `backing_fd` 分配 `fh`，记录只读访问（若符合 `ReadSet` 过滤条件则通知分册三读取追踪器），`pre_state = None`，`dirty_since_open = false`。
     - 若包含写权限但**不含 `O_TRUNC`**（如 `O_RDWR` 或 `O_WRONLY | O_APPEND`）：打开 `backing_fd`，分配 `fh` 并锁定 `handle_restore_epoch = min_valid_write_epoch.load(Acquire)`，记录 `opener_principal`；**将 `pre_state` 快照捕获延迟至该句柄首次触发 `write` 或 `setattr(size)` 时执行**，避免编辑器或 Git 对文件先做 `O_RDWR` 打开但实际只读未写时触发无谓的 BLAKE3 全文哈希计算。
     - 若包含 **`O_TRUNC`** 且具有写权限（或 `create` 新建文件）：对于既有文件，先在底层截断之前基于原 `backing_fd`（或 `InodeTable.cached_blob` 命中）捕获 `pre_state`；若为新建文件则 `pre_state.exists = false`；随后以 `O_TRUNC` / `O_CREAT` 打开 `backing_fd`，置 `dirty_since_open = true`，`last_writer_principal = Some(opener_principal)`，更新 `InodeTable` 路径映射。
   - **输出与失败行为**：成功返回 `ReplyOpen { fh }`；若底层 `ext4` 返回 `EACCES`/`ENOENT`/`ENOSPC` 等错误，如实向调用方透传标准 errno，不污染 `InodeTable` 或 `OpenHandleTable`。

2. **`write`（及 `setattr` 截断/扩展、`fallocate`）回调**：
   - **输入**：`ino`、`fh`（路径型 `truncate(2)` 触发的 `setattr` 为 `None`，`ftruncate(2)` 与 `write` 为 `Some(fh)`）、`offset`、`data: &[u8]`、`req.pid()`。
   - **适用条件**：`fh` 对应有效 `OpenHandleEntry` 且具备写打开标志（路径型 `setattr(size)` 直接在当前恢复代际内对目标路径捕获 `pre_state` 后截断并立即提交 `Truncate` 事件）。
   - **状态变化**：
     - **代际失效拦截（仅针对 `restore`）**：对带 `fh` 的回调检查 `entry.handle_restore_epoch < min_valid_write_epoch.load(Ordering::Acquire)`。若为真，**立即拒绝并返回 `-ESTALE`**，防止 `restore` 之前打开的旧句柄在恢复后向工作树写入或截断残余脏数据；若此前仅执行过 `epoch checkpoint`，`handle_restore_epoch` 与 `min_valid_write_epoch` 相等，校验通过。
     - 获取 `vfs_op_gate` 共享读锁（若当前正处于 `epoch checkpoint` 短时栅栏窗口，则短暂等待截点排空完成后继续）。
     - **惰性 `pre_state` 捕获**：若 `entry.pre_state.is_none()`（且文件非敏感、非跳过规则），在修改 `backing_fd` 之前，优先查 `InodeTable[ino].cached_blob`，未命中则对当前 `backing_fd` 计算初始 `BLAKE3` 摘要与元数据快照存入 `entry.pre_state`。
     - **底层直写**：调用 `pwrite(backing_fd, data, offset)` 将载荷直接写入 `backing_fd`（确保底层文件即刻具备一致的 POSIX `read`-after-`write` 可见性）。
     - **写突发元数据更新与写者记录**：设置 `entry.dirty_since_open.store(true, Release)`；更新 `WriteBurstMeta`（记录单调时间窗、累加写字节数等写突发合并元数据，**并不在用户态缓存字节流**）；从当前请求的 `req.pid()` 解析 `(writer_principal, writer_tool)` 并更新 `entry.last_writer_principal` 与 `entry.last_writer_tool`；使 `InodeTable[ino].cached_blob` 失效为 `None`。
     - 若写入目标命中 `.git/` 锁路径或索引，通知 `GitLockMonitor`。
   - **输出与失败行为**：返回写入字节数；若底层 `pwrite` 返回 `ENOSPC`/`EIO`，如实返回错误且不谎称成功；若句柄因工作区已被 `restore` 而过期，稳定返回 `-ESTALE`。

3. **`flush` 与 `release` 回调（基于 per-`fh` 状态的幂等提交与主体优先级）**：
   - **输入**：`ino`、`fh`、`req.pid()`（`flush` 在每次 `close(fd)` 调用时由内核同步触发；`release` 在内核 `struct file` 最后一处引用销毁时异步触发）。
   - **核心设计准则（消除多 FD 与内核 refcount 歧义）**：
     - 在 Linux FUSE 语义中，每次独立的 `open()` 会生成唯一 `fh`，而同一 `fh` 经 `dup()`/`fork()` 复制后的每次 `close(fd)` 均会调用 `flush(fh)`，且只有 `flush(fh)` 的错误码能直接作为 `close(2)` 的返回值传播给应用程序（`release` 返回值无法传回 `close(2)`）。
     - 因此，**`flush(fh)` 的提交判断完全基于该 `fh` 自身独立的 `entry.dirty_since_open == true` 状态，严禁等待“跨独立打开句柄的 per-inode 写者计数归零”或猜测内核 `struct file` 引用计数**。
   - **状态变化（`flush(fh)`）**：
     - 获取该 `OpenHandleEntry` 的串行提交互斥锁。
     - 若 `entry.dirty_since_open == false`（如只读关闭，或同一 `fh` 在 `dup`/`fork` 后的重复 `close(fd)` 且期间未发生新写入）：直接返回 `0`（**完全幂等**）。
     - 若 `entry.dirty_since_open == true`：
       1. 通过 `InodeTable[ino]` 动态解析当前 `rel_path`（以及 `unlinked` 状态）；
       2. 对 `backing_fd` 执行 `fdatasync`/`fsync`（确保持久化落地）；
       3. 若非敏感文件且未命中跳过规则，流式读取当前底层文件内容计算 `post_state`（`BLAKE3` 哈希、`size`、`mode`、`mtime_ns`），先写入 `cas/staging/<tmp_uuid>.part` 并 `fsync` 后原子 `rename` 发布到 `cas/blobs/<2char>/<2char>/<blake3_64hex>`（详见分册二持久化契约）；若为敏感文件则 `post_state.blob_hash = None` 且不落盘明文；
       4. 确定主归因主体与工具（**显式优先级规则**）：`AttributionEvent.principal` 与 `tool_exec` 优先归属至写入期捕获的 **`last_writer_principal` / `last_writer_tool`**；若无写操作记录（例如 `O_TRUNC` 打开后未再 `write` 即关闭），回退至 `opener_principal` / `opener_tool`；仍不可用时再回退至当前 `flush` 调用方；若当前 `flush` 调用方的主体或 `pid` 与主归因写者不同，则额外填充 `closer_evidence: Option<CloserEvidence>` 记录关闭者证据，绝不覆盖真实修改者；
       5. 向 `meta.sqlite`（WAL 模式）原子提交 `EpochRecord`（或在写突发窗口内关联，具体合并规则见分册二）与六要素 `AttributionEvent`；
       6. **仅在 CAS 发布与 SQLite 事务提交均成功后**，将 `entry.dirty_since_open` 置为 `false`，并将 `entry.pre_state` 重置为 `Some(post_state)`（若 `dup`/`fork` 持有者在本次 `close` 后继续向该 `fh` 写入，下一轮提交将以该 `post_state` 为新起点！），同时更新 `InodeTable[ino].cached_blob = post_state.blob_hash`。
   - **输出与失败行为（`flush(fh)` vs `release(fh)`）**：
     - 若 CAS 刷盘或 SQLite 提交失败，`entry.dirty_since_open` **保持为 `true`**，`flush` 向内核返回 **`-EIO`**（磁盘满则返回 **`-ENOSPC`**），准确传递错误至用户进程的 `close(2)` 调用；当两个独立进程各自持有 `fh1` 与 `fh2` 时，进程 1 关闭 `fd1` 立即独立提交 `fh1` 并接收专属返回状态，不会被进程 2 阻塞。
     - `release(fh)`：释放 `flock` 锁状态、销毁 `OpenHandleEntry`（关闭 `backing_fd`）；若此时因 `InodeTable[ino].unlinked == true` 且这是引用该 `ino` 的最后一个活跃句柄，清理 `InodeTable` 孤立条目；若极少数非正常途径导致 `dirty_since_open` 仍为 `true`，记录告警并执行兜底提交尝试。

4. **`rename` / `unlink` / `rmdir` / `link` / `symlink` 回调**：
   - **输入**：源父目录 `parent` + `name`、（对于 `rename`/`link`）目标父目录 `newparent` + `newname`、请求 `req.pid()`。
   - **状态变化**：
     - 获取路径映射写锁；解析 `src_rel_path`（与 `dst_rel_path`）；先捕获操作前受影响对象快照 `pre_state`（含 `rename` 被覆盖目标的原始 `pre_state`）。
     - 若操作涉及 `.git/` 锁文件路径（如 `create/open` `.git/index.lock` 或 `rename` `.git/index.lock -> .git/index`），同步触发 `GitLockMonitor` 状态更新。
     - 执行底层 `ext4` 的 `renameat2`/`unlinkat`/`symlinkat`/`linkat`。
     - 若为 `rename`：原子更新 `InodeTable` 中该 `ino`（若为目录则递归或前缀更新子树条目）的 `rel_path` 为 `dst_rel_path`；所有指向该 `ino` 的活跃 `OpenHandleEntry` 因不静态持有 `rel_path`，后续均可自动解析到最新路径。若覆盖了原有目标 `overwritten_ino`，将其标记 `unlinked = true`。
     - 若为 `unlink`：检查是否仍有其他活跃 `OpenHandleEntry` 打开了该 `ino`；若仍有打开句柄，保留 `InodeTable[ino]` 并置 `unlinked = true`（保留 `last_rel_path`），直至最后一个句柄 `release` 时才移除条目；若无打开句柄则直接清理 `InodeTable` 映射。
     - 同步写入对应 `Rename` / `Unlink` / `Symlink` 类型的六要素 `AttributionEvent` 至 `meta.sqlite`。
   - **输出与失败行为**：成功返回 `0`（或 `ReplyEntry`）；底层失败时保持 `InodeTable` 与历史记录不变，原样返回 POSIX errno（如 `ENOTEMPTY`、`EXDEV`、`EACCES`）。

### 2.3 POSIX 支持子集与已知语义边界

表 2-2 明确列出 `crates/epoch-fuse` 规划支持的文件系统操作子集与已知语义边界：

| 操作类别 | 具体 POSIX 调用 / 回调 | 支持程度 `[P0]` | 语义边界与特殊说明 |
| :--- | :--- | :--- | :--- |
| **目录与路径查找** | `lookup`, `getattr`, `setattr`, `readdir`, `readdirplus`, `statfs`, `access` | **完整支持** | `setattr` 修改文件大小（`truncate`）与权限位（`chmod`）触发 `pre/post` 状态对比与审计事件；`atime` 仅更新不生成版本 |
| **文件读写与生命周期** | `create`, `open`, `read`, `write`, `flush`, `release`, `fsync`, `fsyncdir`, `fallocate`, `lseek` | **完整支持** | `write` 受 `min_valid_write_epoch` 约束（仅在 `epoch restore` 后旧句柄返回 `-ESTALE`）；`flush` 基于 per-`fh` 脏标记幂等提交并向 `close(2)` 精确传播 `-EIO` |
| **命名空间变更** | `mkdir`, `rmdir`, `unlink`, `rename` (`RENAME_NOREPLACE`/`EXCHANGE` 视内核透传), `symlink`, `readlink`, `link` | **完整支持** | 同步维护 `InodeTable` 动态路径与 `unlinked` 打开句柄引用语义；实时感知 `.git/*.lock` 创建与重命名提交 |
| **锁与扩展属性** | `getlk`, `setlk`, `flock`, `getxattr`, `setxattr`, `listxattr`, `removexattr` | **透传支持** | `flock` / POSIX 字节范围锁透传至底层 `backing_fd`，保障 `git` 与 `cargo` 多进程并发加锁安全性 |
| **内存映射（`mmap`）** | `MAP_PRIVATE` 只读/写时复制、`MAP_SHARED` 文件映射 | **有限语义支持** | `MAP_PRIVATE` 完整支持；`MAP_SHARED` 写脏页由内核内存子系统异步刷入 `write` 回调，可能晚于实际 `memcpy` 时刻发生，因此**异步脏页回写存在归因上下文漂移边界**，需在 `msync`/`flush`/`release` 捕获完整 `post_state` 并标注 `mmap` 边界提示；执行 `epoch restore` 时通过 `notify_inval_inode` 失效内核页缓存 |
| **非工作区特殊文件** | `mknod`（块设备/字符设备/FIFO）、Unix 域套接字节点创建 | **显式拒绝 / 受限** | 拒绝在受管源码工作区创建设备节点（返回 `-EPERM`），FIFO 仅可存在不纳入 CAS 内容归档 |
| **绕过挂载点修改** | 直接读写 `~/.epochfs/workspaces/.../backing/` | **不支持（Unsupported Usage）** | 在线期禁止绕过挂载点直改底层目录；仅离线自检工具提供被动哈希不一致告警 |

---

## 3. 多主体与工具链分层归因机制（`crates/epoch-ebpf` & `crates/epoch-cli`）

### 3.1 三级归因模型 `[R]`

为满足赛题任务 2“精确区分用户与多个智能体、保留工具链及子进程上下文”的要求，系统确立如下三级归因模型：
1. **一级：责任主体（`PrincipalID`）**：区分人类开发者（`user:<name_or_uid>:<session>`）、主编码智能体会话（`agent:antigravity:<session_id>`）、第二智能体会话（`agent:codex:<session_id>` 或受控独立会话）以及不可确认来源时的显式未知标记 **`UNKNOWN_SESSION`**。
2. **二级：会话轮次与任务上下文（`SessionID` / 轮次锚点）**：由 `epoch run` 包装器在启动智能体或终端 Shell 时生成唯一会话编号，将同一主体的多次独立执行与不同并发终端区分开。
3. **三级：工具与子进程执行链（`ToolExecEvidence`）**：不仅捕获直接执行 `write`/`rename` 的最底层进程（例如 `rustc`、`cc1`、`python3` 或 `git-receive-pack`），还通过 `/proc/<p>/stat` 或 eBPF 进程谱系记录上层调用工具链（如 `sh -> cargo -> rustc`、`pytest`、`git`），使得审计历史可按“主体 + 工具”多维交叉检索。

### 3.2 四种采集手段横向对比 `[D][H]`

针对 Linux 用户态与内核可观测性机制，系统横向对比了四种进程归因采集通道（见表 3-1）：

| 采集机制 | 原理与输入来源 | 覆盖率与孤儿/脱钩进程表现 | 防 PID 回绕与权限前提 | 工程实现成本与主要局限 |
| :--- | :--- | :--- | :--- | :--- |
| **手段 1：启动器会话信标**（`epoch run` 根进程实例注册 + 环境变量 `EPOCH_SESSION_TOKEN` + 可选继承 FD） | `epoch run` 启动时向 `SessionRegistry` 注册自身及首个子进程的 `(pid, starttime_ticks)`，并注入环境变量标识 | **高（直系后代全覆盖）**：只要未彻底清除环境变量且未脱离进程树均覆盖 | 根进程实例锚点依赖世界可读 `/proc/<p>/stat`，**免疫 `yama.ptrace_scope = 1`**；环境变量读取受 `ptrace_scope = 1` 限制 | **极低（约 0.5 天）**：缺点是若子进程刻意 `clearenv()` 且二次 `fork` 脱离原 `ppid` 链（守护进程化）则锚点丢失 |
| **手段 2：Linux `cgroup v2` 用户子树委派** | 将每个 `epoch run` 会话移入独立子 cgroup（如 `epoch-<ws>.slice/s-<id>`），请求期读 `/proc/<tid>/cgroup` | **极高（含脱钩后台子进程）**：Linux 内核强制子进程继承父进程 `cgroup`，即便父进程退出成为孤儿仍留在原会话 `cgroup` 中 | `/proc/<tid>/cgroup` 默认世界可读；**成立前提是当前用户对挂载的 `cgroup v2` 具备子树委派写权限**（受 `[HV-02]` 验证） | **低（约 1 天）**：在非 systemd 默认 WSL2 或受限只读 `/sys/fs/cgroup` 容器中可能因无委派写权限而不可用 |
| **手段 3：同步 FUSE 请求阻塞期 `/proc/<tid>` 读取** | 在 FUSE 回调线程未释放内核请求前，同步读取 `/proc/<tid>/stat`（字段 22 `starttime` 与 `ppid`）及 `cmdline` 沿 `ppid` 链向上查找 | **高（主线程未退出无竞态）**：调用线程阻塞在 `/dev/fuse`，读取当前 `tid` 不会遇到 `ESRCH`；沿 `ppid` 上溯可在祖先退出的极端情况降级 | **以 `(pid, starttime_ticks)` 为实例键严格防止 PID 回绕**；`/proc/<tid>/stat` 与 `cmdline` 在默认 `hidepid=0` 下即使 `ptrace_scope=1` 仍世界可读 | **中（约 1.5 天）**：深度进程树每次冷查询需多跳读取 `/proc`，须配合 `ProcessCache` 缓存优化 |
| **手段 4：可选 `aya` CO-RE eBPF 追踪**（`crates/epoch-ebpf`） | 挂载内核 tracepoint `sched:sched_process_fork/exec/exit`，通过 RingBuf 向守护进程流式推送进程谱系边与 `argv` | **全覆盖（含瞬态进程与孤儿化历史回放）**：在进程 `fork/exec` 诞生瞬间记录完整父子边，彻底无惧后续祖先退出 | **严苛权限前提**：需要 `CAP_BPF` + `CAP_PERFMON`（或 `root`）以及可用的内核 BTF (`/sys/kernel/btf/vmlinux`)；列入 `[HV-02]` | **中高（约 3~4 天）**：在普通用户无特权评审环境中通常无法开启，必须作为可选增强而非 P0 唯一依赖 |

### 3.3 分层融合归因状态机与降级模式设计 `[D][H]`

基于表 3-1 对比结论，本系统放弃单一强依赖特权通道的方案，设计**“启动器注册根锚点 + 同步 `/proc` 进程实例校验 + 按权限自适应融合 `cgroup v2` / `aya eBPF`”**的三级渐进降级体系，整体数据流如图 3-1 所示：

```mermaid
flowchart TD
    Req["FUSE 请求到达 (req.pid = tid)"] --> Cache["查询 ProcessCache (pid, starttime_ticks)"]
    Cache -->|"缓存命中"| Hit["返回已绑定 PrincipalID 与工具链证据"]
    Cache -->|"未命中或实例键变更"| Cap{"探测运行时采集通道能力"}

    Cap -->|"Mode-Full: eBPF + BTF 可用"| Ebpf["查询 aya eBPF 内存谱系图 LineageGraph"]
    Ebpf -->|"命中已知会话根"| Bind["写入 ProcessCache 并返回 ResolvedPrincipal"]
    Ebpf -->|"未就绪或未覆盖"| CgCheck{"Mode-CgroupProc: cgroup v2 委派可用?"}

    Cap -->|"无 CAP_BPF"| CgCheck
    CgCheck -->|"是: 读 /proc/tid/cgroup"| CgMap["查 SessionRegistry 映射 cgroup_path"]
    CgMap -->|"匹配会话子树"| Bind
    CgMap -->|"未在受管 cgroup 中"| Walk["进入 Mode-Minimal: 沿 /proc/p/stat ppid 链上溯"]

    CgCheck -->|"否: 无委派写权限"| Walk

    Walk --> Anchor{"命中 SessionRegistry 根锚点 (root_pid, starttime)?"}
    Anchor -->|"命中"| Bind
    Anchor -->|"到达 PID 1 且未命中"| EnvTry{"尝试读取 /proc/p/environ (若非 EACCES)"}
    EnvTry -->|"含 EPOCH_SESSION_TOKEN"| Bind
    EnvTry -->|"EACCES 或无信标"| Unk["如实标记 UNKNOWN_SESSION 并保留原始 PID/uid/gid/cmdline 证据"]
```

图 3-1：双通道分层多主体归因数据流与三态降级决策图

#### 3.3.1 三级运行模式、成立前提与 `yama.ptrace_scope = 1` 兼容机制

1. **`Mode-Full`（完整 eBPF + cgroup + `/proc` 增强模式）**：
   - **前提**：挂载用户具备 `CAP_BPF` + `CAP_PERFMON`（或测试环境显式授权）、`/sys/kernel/btf/vmlinux` 可读。
   - **行为**：`crates/epoch-ebpf` 在内核 `sched_process_fork` 与 `sched_process_exec` 发生时即将 `(child_pid, child_starttime, ppid, parent_starttime, comm, filename)` 写入 RingBuf，`epoch-fuse` 维护的 `LineageGraph` 直接记录完整祖先链，哪怕父进程瞬间退出（例如 `sh -c "cmd &"`）也绝不丢失 `PrincipalID`。
2. **`Mode-CgroupProc`（无 `CAP_BPF` 的 `cgroup v2` 委派模式）**：
   - **前提**：用户无 eBPF 特权，但拥有 `cgroup v2` 用户子树委派写权限（即依据 Linux 内核 `cgroup-v2` 委派规范，用户对目标父 cgroup 的 `cgroup.procs`、`cgroup.subtree_control` 具备写权限）。
   - **行为**：`epoch run` 启动会话时创建子目录 `<delegated_root>/epoch-<ws_short>-<session_id>/` 并将自身写入 `cgroup.procs`，使后续全部派生工具进程（含后台子进程）自动继承该 cgroup 路径。FUSE 请求期读取世界可读的 `/proc/<tid>/cgroup` 即可免逐跳上溯定位会话，再读取 `/proc/<tid>/stat` 提取当前工具 `comm`/`cmdline` 信息。
3. **`Mode-Minimal`（受限最小保底模式 — `kernel.yama.ptrace_scope = 1` 免疫设计）**：
   - **前提**：既无 `CAP_BPF`，也无 `cgroup v2` 委派写权限（典型场景：无 systemd 的 WSL2 默认终端环境或严格隔离的普通用户容器）。
   - **关键工程缺陷规避（针对 Ubuntu/WSL2 默认 `yama.ptrace_scope = 1`）**：
     - 在默认开启 `kernel.yama.ptrace_scope = 1` 的 Ubuntu/WSL2 系统中，若 `epoch mount`（守护进程）与 `epoch run`（被测会话）分别由开发者在两个独立终端启动，二者在进程树上属于**兄弟关系而非父子关系**；因此守护进程直接读取 `epoch run` 子进程的 `/proc/<p>/environ` 或 `/proc/<p>/fd` 会被内核以 `EACCES` 拒绝。
     - 为确保 `Mode-Minimal` 在 `yama.ptrace_scope = 1` 下依然稳定建立锚点，系统**禁止将 `/proc/<p>/environ` 作为唯一识别锚点**，而采用基于世界可读 `/proc/<p>/stat`（`0444` 权限，仅需默认 `hidepid=0`）的**根进程实例锚点注册协议**：
       1. `epoch run --principal <id> -- <cmd>` 启动后通过控制面 UNIX 域套接字（`~/.epochfs/workspaces/<ws_uuid>/run/control.sock`）或 `meta.sqlite` 事务向 `SessionRegistry` 注册自身包装进程的 `(wrapper_pid, wrapper_starttime_ticks) -> (PrincipalID, session_id)`。
       2. `epoch run` `fork()` 出待执行子进程并建立同步匿名管道（`pipe`）；子进程阻塞在 `read(pipe_rd)` 等待父进程就绪信号；父进程立即读取 `/proc/<child_pid>/stat` 第 22 字段获取 `child_starttime_ticks`，将 `(child_pid, child_starttime_ticks)` 一并写入 `SessionRegistry` 根锚点表（同时写入 `EPOCH_SESSION_TOKEN` 环境变量作为可选二级信标，并在允许时尝试 `prctl(PR_SET_PTRACER, fuser_pid)`），随后关闭同步管道唤醒子进程执行 `execvp(<cmd>)`。
       3. `epoch run` 作为轻量化包装父进程持续等待子进程结束并原样返回其退出码。
       4. 当 FUSE 回调处理 `req.pid() = tid` 时，仅通过世界可读的 `/proc/<tid>/stat` 获取 `(ppid, starttime_ticks)`，沿 `ppid` 链逐跳向上查询 `SessionRegistry` 的 `(root_pid, root_starttime_ticks)` 哈希表；**一经匹配即无须读取任何受 `ptrace_scope` 保护的 `/proc/<p>/environ` 文件即可完成会话归属判定**，标记 `attr_source = "ProcStatRootAnchor"`。
       5. 仅当进程链已被孤儿化脱离原父链（如被 `systemd` 或 `PID 1` 收养）时，才尝试机会性读取 `/proc/<p>/environ`；若遇 `EACCES` 或无 token，则如实降级标记为 **`UNKNOWN_SESSION`**。
   - **降级模式下赛题任务 2 受控实验达标保障**：只要实验设计中 `User` 终端、`Agent-A`、`Agent-B` 均通过各自的 `epoch run` 启动（工具链 `git`、`cargo`、`rustc`、`pytest` 均作为会话直系后代进程运行），即便在最苛刻的 `Mode-Minimal` + `yama.ptrace_scope = 1` 环境下，系统仍可准确分辨出三方主体及至少两种工具子进程，稳定完成任务 2 受控验证。

#### 3.3.2 防 PID 回绕与 `/proc/<tid>/stat` 精确解析规则

为防止 Linux 高负载复用 PID 导致 `ProcessCache` 误归属，系统采用 `ProcInstanceKey { pid: u32, starttime_ticks: u64 }` 作为进程实例唯一标识，其中 `starttime_ticks` 源自 `/proc/<tid>/stat` 第 22 个字段（进程自开机以来的时钟滴答数）。解析规则必须严格处理进程名 `comm` 中可能包含空格或嵌套括号的情况：
1. 读取 `/proc/<tid>/stat` 单行字符串，定位**最后一个右括号 `')'` 的字节索引 `rparen_idx`**（跳过字段 1 `pid` 与可能含空格括号的字段 2 `(comm)`）。
2. 提取 `stat_line[rparen_idx + 1..]` 并按 ASCII 空白字符切分为切片 `fields`。
3. 校验切片索引对应关系：原字段 3（`state`）对应 `fields[0]`，原字段 4（`ppid`）对应 **`fields[1]`**，原字段 22（`starttime`）精确对应 **`fields[22 - 3] = fields[19]`**。
4. 若同一 `pid` 再次查询时读取到的 `starttime_ticks` 与 `ProcessCache` 中记录不一致，判定发生 PID 回绕，立即驱逐旧缓存条目并重新走归因解析链。
5. **性能前提表述**：`ProcessCache` 命中时，仅执行轻量化 `/proc/<tid>/stat` 进程实例键校验与内存哈希查表，免除逐跳进程树上溯，实际解析与缓存命中时延留待 `[HV-03]` 基准测试阶段在 WSL2 上量化实测。

#### 3.3.3 归因解析机制五要素总结

- **输入**：`fuse::Request.pid()`（内核调用线程 `tid`）、内核 `/proc/<p>/stat` 与 `/proc/<p>/cmdline`、可选 `/proc/<p>/cgroup`、可选 `aya` eBPF `LineageGraph`、以及 `SessionRegistry`。
- **输出**：`ResolvedAttribution { principal: PrincipalRef, tool_exec: ToolExecEvidence, attr_source: String }`（不可识别时返回 `UNKNOWN_SESSION` 封装）。
- **状态变化**：更新 `ProcessCache[(pid, starttime_ticks)]`（LRU 上限控制防内存增长）；新会话启动时更新 `SessionRegistry`。
- **失败行为**：读取 `/proc/<tid>/stat` 返回 `ESRCH`（极罕见跨边界异步场景如内核回写线程切换）或 `ppid` 链在 `PID 1` 处断链且无有效信标时，**严禁猜测或回退至其他已知智能体**，一律输出 `UNKNOWN_SESSION` 并完整记录可得的 `pid/uid/gid/comm/exe_path`。
- **适用条件**：`Mode-Full` 依赖 `CAP_BPF`+BTF；`Mode-CgroupProc` 依赖用户态 cgroup 委派权限；`Mode-Minimal` 仅依赖 `/proc` 默认 `hidepid=0` 可读且核心被测进程保持正常父子血缘链。

### 3.4 `AttributionEvent` 规范 Schema（Rust / SQLite / JSON 严格对齐） `[R]`

以下数据结构完整覆盖赛题规定的六项最低必含字段——**主体、操作、对象、前后状态、顺序、时间**，且所有命名（包括统一字段名 `attr_source` 与用户组标识 `gid`）在 Rust 结构体、SQLite 表定义和 JSON 审计导出格式之间保持 1:1 一致。

#### 3.4.1 Rust 核心数据类型定义（`crates/epoch-core`）

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PrincipalRole {
    User,
    Agent,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum AttrSource {
    EbpfLineage,         // Mode-Full: aya eBPF fork/exec 谱系命中
    CgroupV2Delegation,  // Mode-CgroupProc: /proc/<tid>/cgroup 子树匹配
    ProcStatRootAnchor,  // Mode-Minimal: /proc/<p>/stat + SessionRegistry 根进程实例锚点
    ProcEnvironBeacon,   // 辅助信标: /proc/<p>/environ 令牌命中
    UnresolvedUnknown,   // 无法溯源: 如实归入 UNKNOWN_SESSION
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrincipalRef {
    pub principal_id: String,    // 例: "user:titi:s1", "agent:antigravity:a1", "UNKNOWN_SESSION"
    pub role: PrincipalRole,
    pub session_id: String,      // 无法确认时为 "unknown"
    pub is_unknown: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolExecEvidence {
    pub pid: u32,
    pub tid: u32,
    pub starttime_ticks: u64,    // /proc/<tid>/stat 第 22 字段，防 PID 回绕
    pub ppid: u32,
    pub uid: u32,
    pub gid: u32,
    pub comm: String,
    pub exe_path: String,        // readlink(/proc/<pid>/exe)
    pub cmdline: Vec<String>,
    pub ancestry_tools: Vec<String>, // 例: ["bash", "cargo", "rustc"]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloserEvidence {
    pub principal_id: String,
    pub pid: u32,
    pub starttime_ticks: u64,
    pub comm: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OpKind {
    Create,
    WriteCommit,
    Truncate,
    Rename,
    Unlink,
    Chmod,
    Symlink,
    GitLockAcquire,
    Checkpoint,
    Restore,
    Fork,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileStateSnap {
    pub exists: bool,
    pub blob_hash: Option<String>, // BLAKE3 64位十六进制摘要；敏感文件/目录/被跳过构建产物为 None
    pub size: u64,
    pub mode: u32,
    pub mtime_ns: i64,
}

/// 赛题最低六要素映射：
/// 1. 主体: principal + tool_exec (+ 可选 closer_evidence)
/// 2. 操作: op_kind
/// 3. 对象: rel_path (+ target_rel_path) + inode + inode_gen
/// 4. 前后状态: pre_state + post_state
/// 5. 顺序: lamport_seq (+ epoch_id)
/// 6. 时间: mono_ts_ns + wall_ts_ns
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttributionEvent {
    pub event_id: String,
    pub lamport_seq: u64,        // [要素5: 全局严格单调顺序]
    pub epoch_id: Option<u64>,
    pub mono_ts_ns: u64,         // [要素6: 单调时钟纳秒]
    pub wall_ts_ns: u64,         // [要素6: 墙上时钟纳秒]
    pub principal: PrincipalRef, // [要素1: 主体]
    pub tool_exec: ToolExecEvidence,
    pub closer_evidence: Option<CloserEvidence>,
    pub attr_source: String,     // 统一字段名: "ProcStatRootAnchor" 等
    pub op_kind: OpKind,         // [要素2: 操作]
    pub rel_path: String,        // [要素3: 对象]
    pub target_rel_path: Option<String>, // 用于 Rename / Symlink
    pub inode: u64,
    pub inode_gen: u64,
    pub pre_state: FileStateSnap,  // [要素4: 前状态]
    pub post_state: FileStateSnap, // [要素4: 后状态]
    pub is_sensitive: bool,
    pub conflict_tag: Option<String>,
    pub extra_json: Option<String>,
}
```

#### 3.4.2 SQLite WAL 持久化 DDL（`meta.sqlite`）

```sql
CREATE TABLE IF NOT EXISTS attribution_events (
    event_id            TEXT PRIMARY KEY,
    lamport_seq         INTEGER NOT NULL UNIQUE,
    epoch_id            INTEGER,
    mono_ts_ns          INTEGER NOT NULL,
    wall_ts_ns          INTEGER NOT NULL,
    -- 要素1: 主体与工具证据
    principal_id        TEXT NOT NULL,
    principal_role      TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    is_unknown          INTEGER NOT NULL,
    pid                 INTEGER NOT NULL,
    tid                 INTEGER NOT NULL,
    starttime_ticks     INTEGER NOT NULL,
    ppid                INTEGER NOT NULL,
    uid                 INTEGER NOT NULL,
    gid                 INTEGER NOT NULL,
    comm                TEXT NOT NULL,
    exe_path            TEXT NOT NULL,
    cmdline_json        TEXT NOT NULL,
    ancestry_tools_json TEXT NOT NULL,
    closer_evidence_json TEXT,
    attr_source         TEXT NOT NULL,
    -- 要素2 & 3: 操作与对象
    op_kind             TEXT NOT NULL,
    rel_path            TEXT NOT NULL,
    target_rel_path     TEXT,
    inode               INTEGER NOT NULL,
    inode_gen           INTEGER NOT NULL,
    -- 要素4: 操作前后状态
    pre_exists          INTEGER NOT NULL,
    pre_blob_hash       TEXT,
    pre_size            INTEGER NOT NULL,
    pre_mode            INTEGER NOT NULL,
    pre_mtime_ns        INTEGER NOT NULL,
    post_exists         INTEGER NOT NULL,
    post_blob_hash      TEXT,
    post_size           INTEGER NOT NULL,
    post_mode           INTEGER NOT NULL,
    post_mtime_ns       INTEGER NOT NULL,
    is_sensitive        INTEGER NOT NULL DEFAULT 0,
    conflict_tag        TEXT,
    extra_json          TEXT
);

CREATE INDEX IF NOT EXISTS idx_attr_seq ON attribution_events(lamport_seq);
CREATE INDEX IF NOT EXISTS idx_attr_principal ON attribution_events(principal_id, lamport_seq);
CREATE INDEX IF NOT EXISTS idx_attr_path ON attribution_events(rel_path, lamport_seq);
```

#### 3.4.3 `epoch audit --export` JSON 导出结构示例

```json
{
  "event_id": "evt-000042",
  "lamport_seq": 42,
  "epoch_id": 15,
  "mono_ts_ns": 1842900112345,
  "wall_ts_ns": 1794902400123456789,
  "principal": {
    "principal_id": "agent:antigravity:sess-a1",
    "role": "Agent",
    "session_id": "sess-a1",
    "is_unknown": false
  },
  "tool_exec": {
    "pid": 28419,
    "tid": 28419,
    "starttime_ticks": 491205,
    "ppid": 28401,
    "uid": 1000,
    "gid": 1000,
    "comm": "pytest",
    "exe_path": "/home/titi/ws/.venv/bin/python3.12",
    "cmdline": ["python3", "-m", "pytest", "tests/test_parser.py"],
    "ancestry_tools": ["sh", "pytest"]
  },
  "closer_evidence": null,
  "attr_source": "ProcStatRootAnchor",
  "op_kind": "WriteCommit",
  "rel_path": "tests/test_parser.py",
  "target_rel_path": null,
  "inode": 1042,
  "inode_gen": 1,
  "pre_state": {
    "exists": true,
    "blob_hash": "a1b2c3d4e5f60708091011121314151617181920212223242526272829303132",
    "size": 1240,
    "mode": 33188,
    "mtime_ns": 1794902390000000000
  },
  "post_state": {
    "exists": true,
    "blob_hash": "99887766554433221100ffeeddccbbaa99887766554433221100ffeeddccbbaa",
    "size": 1398,
    "mode": 33188,
    "mtime_ns": 1794902400120000000
  },
  "is_sensitive": false,
  "conflict_tag": null,
  "extra_json": null
}
```

### 3.5 归因覆盖盲区诚实披露

本设计严格界定并公开如下四类已知归因盲区，避免超越操作系统语义边界做出不当承诺：
1. **挂载点外路径（Out-of-Scope）**：`/tmp` 临时构建目录、全局 `~/.cargo/registry` 缓存或系统库的访问不进入 FUSE 层，不产生事件。
2. **跨会话复用常驻守护进程（IPC 代理写）**：若某 IDE 扩展宿主或后台 LSP 守护进程由宿主自行拉起并同时为两个以上独立智能体轮次提供文件读写代理（所有系统调用均由同一个后台守护 PID 发起且未携带请求上下文拆分），纯 OS 进程级归因仅能识别该守护进程本身或标注为同一/未知会话。**该情形正是 `[HV-01]` 首周必须重点核验的风险点**。
3. **`MAP_SHARED` 内存映射异步回写**：经 `mmap(MAP_SHARED)` 修改脏页后，若内核在无明确 `msync` 时由内核工作线程触发异步页回写，其请求 `tid` 可能表现为内核回写线程而非原修改进程，需在 `release` 时核验终态并在事件中标明边界。
4. **极端短暂孤儿进程脱离 `Mode-Minimal` 链**：当未启用 `Mode-Full`（eBPF）且无 `Mode-CgroupProc`（cgroup 委派）时，若某子进程执行二次 `fork` 且中间父进程先退出使其 `ppid` 变为 `1`，又遇 `yama.ptrace_scope = 1` 阻断 `/proc/<p>/environ` 读取，系统会严格将其标为 `UNKNOWN_SESSION` 而非冒充其他已知主体。

---

## 4. 真实智能体接入与首周门禁验证方案（`[HV-01]` / `[HV-02]`）

### 4.1 双智能体接入架构与挂载路径规划 `[C][H]`

- **主平台与分区隔离**：全部工作区与旁路对象库均部署于 WSL2 Ubuntu 6.18 原生 `ext4` 分区（例如 `/home/<user>/ws/backing` 挂载到 `/home/<user>/ws/mnt`，Store 位于 `~/.epochfs/workspaces/<ws_uuid>/`），严禁将工作区或对象库放置于跨宿主挂载的 `/mnt/c/`（9P 协议会导致文件锁与 POSIX 重命名语义失真且产生极高跨边界开销）。
- **接入方式**：
  1. 终端先挂载工作区：`epoch mount ~/ws/backing --mountpoint ~/ws/mnt`
  2. 开发者终端：`epoch run --principal user:dev:term1 --role user -- bash`
  3. 主被测智能体（`Antigravity`）会话：`epoch run --principal agent:antigravity:sess-a --role agent -- <antigravity_cli_or_workspace_cmd>`
  4. 第二异构被测智能体（`Codex CLI`）会话：`epoch run --principal agent:codex:sess-b --role agent -- codex --cd ~/ws/mnt ...`

### 4.2 首周关键门禁 `[HV-01]` 与 `[HV-02]` 可执行验证方案 `[H]`

为防止后续进入核心开发后才发现 WSL2 或真实智能体接入阻塞，**[HV-01] 与 [HV-02] 前移至编码启动首周（`M1`：11 月 19 日—22 日）作为强制通过门禁**，若触发阻塞立即启用预定降级路线：

| 门禁编号 | 目标验证假设与检查项 | 探测与执行步骤（11 月 19 日—22 日执行） | 判定通过标准 | 不可用/受阻时的确定降级对策 |
| :--- | :--- | :--- | :--- | :--- |
| **`[HV-01]`**（M1 首要门禁） | 验证 `Antigravity` 在 WSL2 FUSE 挂载目录中的实际进程形态、能否通过挂载点跑通基础 Git/`cargo`/`pytest`，以及全部文件读写是否进入归因链 | 1. 确认 `/dev/fuse` 权限及最小 Loopback FUSE 挂载成功；<br>2. 在挂载点内跑通 `git init/add/commit/status`、`cargo check`、`pytest`；<br>3. 通过 `epoch run` 引导 `Antigravity` 与 `Codex CLI` 分别对挂载目录执行一次读写与工具调用，查看 `epoch audit` 输出 | 挂载后基础 Git 与构建测试全部退出码 `0`；`epoch audit` 能够准确呈现来自 `Antigravity` 及其派生子进程的文件读写记录，不出现全部被吞没或完全错归的现象 | 若实测确认 `Antigravity` 采用跨会话共享 IDE 远端宿主守护进程模式（导致多个智能体逻辑会话在 Linux 内核态呈现为同一宿主 PID），**立即执行降级策略**：以 WSL2 内由 `epoch run` 直接拉起的独立 CLI 智能体会话（如独立 `Codex CLI` 会话 + 受控双会话终端代理）作为标准受控验收主路径，并在技术报告中客观披露 IDE 共享守护进程归属边界 |
| **`[HV-02]`**（M1 次要门禁） | 验证普通用户无 `root`/无 `CAP_BPF` 权限下的 `cgroup v2` 委派写权限、`/proc` `hidepid`、`yama.ptrace_scope` 值，以及 `Mode-Minimal` 在跨终端下的受控任务 2 达标能力 | 1. 采集宿主参数：`cat /proc/sys/kernel/yama/ptrace_scope`、检查 `mount \| grep proc` 是否含 `hidepid`、测试 `mkdir /sys/fs/cgroup/...` 委派写权限及 `capsh --print`；<br>2. 在强制关闭 eBPF 与关闭 cgroup 委派的条件下，另开独立终端运行 `epoch mount` 与三个 `epoch run` 会话（`User`、`Agent-A`、`Agent-B`），各自运行 `git`、`cargo`、`pytest` | 无论目标环境最终落入 `Mode-Full`、`Mode-CgroupProc` 还是 `Mode-Minimal`（即使 `ptrace_scope = 1`），均能通过根进程实例锚点完整识别 `User`、`Agent-A`、`Agent-B` 及各自工具子进程，且未产生误归因 | 若目标环境既无 `CAP_BPF` 也无 `cgroup v2` 委派，系统自动进入 `Mode-Minimal` 并严格保证受控任务 2 三方+双工具实验达标；对脱钩孤儿进程产生的一切未知事件如实记为 **`UNKNOWN_SESSION` 且全部纳入分册四准确率/漏报率计算分母，严禁剔除美化指标** |

### 4.3 场景 `S1` 端到端走查与交叉读写 Ground-Truth 接口

结合端到端场景 `S1`（开发者 `User` + `Agent-A (Antigravity)` + `Agent-B (Codex CLI)` 在同一挂载工作区协同修改）：
1. `User` 修改配置文件 `config.toml` 并执行 `git status`：`epoch audit` 输出一条 `WriteCommit` 事件归属于 `user:dev:term1`（`comm="vim"` 或 `"sh"`）及对 `.git/index` 等读取上下文。
2. `Agent-A` 修改 `app/parser.py` 并启动子进程执行 `pytest`：`WriteCommit` 事件主体为 `agent:antigravity:sess-a`，`tool_exec.ancestry_tools` 记录调用链至 `pytest`；测试产物/缓存目录按对应过滤策略处理。
3. `Agent-B` 读取源码并执行 `cargo check`：`ToolExecEvidence` 准确捕获 `cargo` 与其派生的 `rustc` 子进程，归属于 `agent:codex:sess-b`。
4. **交叉读写 Ground-Truth 实验接口（衔接分册四）**：评测驱动程序在受控窗口内按预设随机/交错时序调度三个 `epoch run` 通道交替读写共享文件集，**由外部驱动程序独立记录每笔操作的真实 `(rel_path, op_kind, expected_principal, expected_tool, expected_seq_hint)` 作为 Ground Truth**，结束后同 `epoch audit --export` 导出的事件流按对象、操作类型与内容哈希前后变化做精准对齐，计算准确率、误报率、漏报率及单独汇报的 `UNKNOWN_SESSION` 占比。

---

## 5. 与现有 Git 开发流程正交共存设计

### 5.1 双历史正交模型 `[R][D]`

`EpochFS` 不试图取代 Git，而是与其构建**双层正交历史模型**：
- **Git 提交历史（主动语义锚点层）**：由开发者或智能体显式执行 `git commit`、`git tag`、`git rebase` 形成代码仓库的里程碑发布结构，元数据存储于工作区内的 `.git/` 目录中。
- **EpochFS 自动纪元历史（连续微操作与归因审计层）**：在两次 `git commit` 之间自动捕获每次文件保存、工具链副作用、`ReadSet` 依赖以及多主体冲突，存储于旁路 `~/.epochfs/workspaces/<ws_uuid>/` 中。
- 两者正交协同：`.git/` 目录对于 `EpochFS` 属于同一工作区挂载点下的受管元目录，Git 的每次对象写入（`.git/objects/??/*`）、索引刷新（`.git/index`）与分支指针移动（`.git/refs/heads/*`）均在 FUSE 透传下正常落盘至底层 `backing/main/.git/`，保持原生 `git` 命令透明兼容运行。

### 5.2 `.git/*.lock` 事务锁感知与活动期保护 `[R][D]`

Git 使用基于独占新建锁文件的原子重命名事务协议（例如创建 `.git/index.lock`、修改后 `rename(".git/index.lock", ".git/index")`，以及 `.git/HEAD.lock`、`.git/refs/**/*.lock`、`.git/packed-refs.lock`，外加多步态目录 `.git/rebase-merge/`、`.git/rebase-apply/`、`.git/MERGE_HEAD`、`.git/CHERRY_PICK_HEAD`）。

**`.git` 事务感知器（`GitLockMonitor`）机制五要素**：
- **输入**：VFS `open(O_CREAT|O_EXCL)` / `create` / `unlink` / `rename` 回调路径命中 `.git/` 下锁模式或状态标志，以及 `readdir` / 主动状态查询。
- **输出**：布尔状态与详细锁清单 `GitTxState { active_locks: Vec<PathBuf>, ongoing_multi_step: Option<GitMultiStepOp>, active_git_writers: Vec<u32> }`。
- **状态变化**：
  1. 当任何进程在 `.git/` 中新建 `.lock` 结尾文件时，将其加入 `active_locks` 集合并记录归因 PID。
  2. 当对应 `.lock` 文件被 `unlink` 或通过 `rename` 原子替换目标文件时，从 `active_locks` 移除。
  3. 当 `epoch restore` 准备进入执行前预检阶段时，**同时查询 `active_locks` 内存集合与底层 `backing/main/.git/` 目录磁盘扫描**（兜底检查是否存在诸如 `index.lock`、`*.lock` 或活跃的 `git` 写进程），避免缓存延迟漏检。
- **失败行为与保护规则**：若 `active_locks` 非空或检测到活跃 `git` 写进程，**`epoch restore` 立即在预检阶段拒绝执行并返回 `E_GIT_LOCK_ACTIVE`（CLI 退出码非零且明文列出占用中的锁路径与关联 PID）**，工作区严格保持恢复前原状；若正处于 `git rebase` 半途（存在 `.git/rebase-merge/`），普通工作树 `restore` 默认拒绝或要求用户先完成/中止变基（仅在显式追加 `--force` 或使用 `--include-git` 整仓回滚至变基前纪元且无瞬时 `.lock` 文件占用时才允许整仓恢复）。
- **适用条件**：Git 工具遵循自身标准锁文件协议（标准原生 Git 均严格遵守）。

### 5.3 `epoch restore` 恢复范围策略对比与 `--include-git` 语义选型 `[D]`

针对执行 `epoch restore <target_ref>` 时是否连同 `.git/` 元数据目录一并回退，表 5-1 对比了两种候选语义：

| 对比维度 | 候选语义 A：**默认仅恢复非 `.git/` 工作树，显式 `--include-git` 才整仓恢复** `[D-选定推荐]` | 候选语义 B：**默认连同 `.git/` 整仓恢复** |
| :--- | :--- | :--- |
| **常见源码回退行为**（如 `Agent-A` 改坏代码后开发者回滚） | 仅将源码与普通受管文件恢复至目标纪元状态；**保留当前 `.git/HEAD`、`refs` 与新产生的 `git commit`**，`git status` 清晰反映工作树相对于当前分支的变动 | 连同 `.git/` 目录回退至旧纪元；**极易导致用户近期手动执行的 `git commit` 或新切分支指针“看似消失”** |
| **异常 Git 操作挽救**（如误执行 `git reset --hard` 或失败的 `git rebase`） | 显式执行 `epoch restore <ckpt> --include-git`，将工作树与 `.git/` 对象、索引、引用指针一并精确复原至变基前健康状态 | 默认直接支持，但缺乏安全防护栏易造成误操作 |
| **与 `git` 工具状态一致性风险** | **低且可预期**：开发者可继续审阅 `git diff` 并提交或丢弃改动；若在执行时存在 `.git/*.lock` 一样拒绝并发冲突 | **高**：若用户终端同时开启 IDE Git 状态刷新插件，后台高频 `git status` 读取会瞬间观测到 `HEAD` 跳变并产生界面抖动甚至冲突 |
| **敏感文件与规则交互** | 两种模式均严格遵守“敏感文件默认保留本地现有文件不清空覆盖”的红线 | 同左 |

- **选型结论 `[D]`**：选定 **方案 A（默认仅恢复工作树 + 显式 `--include-git` 整仓恢复）** 作为 `epoch restore` 的统一契约语义。同时在 `epoch diff <from> [<to>]` 中对齐支持 `--include-git` 开关以按需检视 `.git/` 元数据差异。
- **回退触发与补充约束**：无论采用哪种模式，恢复前必须执行“对象完整性检验 + 空间余量检查 + `.git/*.lock` 与活跃写句柄预检”，预检失败则工作树保持原状；恢复生效时**递增 `min_valid_write_epoch`**，令未关闭的旧写句柄在后续写入时返回 `-ESTALE`；物化写入中断恢复机制与 `locks/restore_intent.json` 协议详见分册二。

### 5.4 Git 高频操作交互与场景 `S4` 时序验证 `[R]`

图 5-1 展示了在场景 `S4` 条件下，`User` 执行 `git rebase`、`Agent` 尝试并发 `epoch restore` 被锁拒绝、以及后续校验 `git fsck` 与按 `--include-git` 恢复的完整交互时序：

```mermaid
sequenceDiagram
    participant U as User Git CLI
    participant VFS as Loopback FUSE
    participant Mon as GitLockMonitor
    participant Store as CAS and SQLite WAL
    participant CLI as epoch restore CLI

    Note over U,Store: 场景 S4 Git 变基活动与并发保护
    U->>VFS: create .git/index.lock
    VFS->>Mon: 注册活跃锁 .git/index.lock
    VFS-->>U: 返回打开文件句柄 fd
    U->>VFS: 写入新索引与对象文件
    VFS->>Store: 记录 Git 元数据变更归因事件

    CLI->>Mon: 并发请求 epoch restore C1 预检
    Mon-->>CLI: 检测到活跃 .git/index.lock
    CLI-->>CLI: 拒绝执行并返回 E_GIT_LOCK_ACTIVE

    U->>VFS: rename .git/index.lock to .git/index
    VFS->>Mon: 移除 .git/index.lock 活跃锁
    VFS->>Store: 提交重命名归因事件 主体 User 工具 git
    U->>VFS: 运行 git fsck --full
    VFS-->>U: 对象与索引校验通过

    Note over CLI,Store: 变基完成后按需整仓恢复
    CLI->>Mon: 请求 epoch restore C1 --include-git 预检
    Mon-->>CLI: 无活跃锁且预检通过
    CLI->>VFS: 递增 min_valid_write_epoch 失效旧写句柄
    CLI->>Store: 物化恢复工作树与 .git 目录
```

图 5-1：Git 事务锁感知、并发 `restore` 拒绝与 `--include-git` 恢复交互时序图

针对场景 `S4` 要求的四大 Git 命令覆盖验证：
- **`git commit`**：创建/写入 `.git/objects/??/*`、`.git/COMMIT_EDITMSG` 与 `.git/index.lock -> .git/index` 及 `refs/heads/<branch>.lock -> refs/heads/<branch>`。所有中间 `.lock` 透传原 `ext4` 锁与原子替换语义，FUSE 层不干扰其原子性。
- **`git switch` / `git checkout`**：批量更新工作树源码与 `.git/HEAD`；每个被切换修改的工作树文件均会以主体 `User`（或执行切换的 `Agent`）及工具 `git` 生成清晰 `AttributionEvent`（若工作树文件因切换变更了内容哈希，分册三自动将绑定旧版本哈希的知识条目标记为 `STALE`）。
- **`git reset --hard`**：直接重置 `.git/HEAD`、索引与工作树；此前 `EpochFS` 已保存重置前工作树及 `.git/` 历史对象，若误重置，可通过 `epoch restore <pre_reset_ref> --include-git` 恢复整仓。
- **`git rebase`**：产生 `.git/rebase-merge/` 多步态目录及多轮工作树覆写。全流程中 `.git` 底层结构与 `backing/main/.git` 始终严格一致，保证 `git fsck --full` 全程通过。

---

## 6. 跨平台抽象接口预留与模块契约（`[P2]` 架构预留）

### 6.1 `crates/epoch-core` 与平台层解耦边界 `[C][P2]`

**范围重申**：遵循总体范围裁剪原则，**Windows (`WinFsp + ETW + Job Object`) 适配工作属于 `[P2]` 纯架构扩展设计预留，明确不纳入 2026-12-11 截止日前的编码与实测承诺**。在 P0 开发阶段，通过在 `crates/epoch-core` 中提炼两项核心 Trait 接口隔离 Linux 特定依赖（`/dev/fuse`、`/proc`、`cgroup v2`、`aya`），从而在不增加 P0 工期风险的前提下，控制未来横向扩展 Windows 宿主机的重构与适配成本。

### 6.2 核心 Trait 抽象定义（`crates/epoch-core`）

```rust
use std::path::Path;
use std::time::Duration;

/// 检查点非破坏性栅栏守卫：释放后保持活动进程现有写句柄继续可用
pub struct CheckpointFenceGuard {
    pub fence_seq: u64,
    pub cut_mono_ts_ns: u64,
}

#[derive(Debug, Clone)]
pub struct CollectorCapabilities {
    pub has_kernel_lineage_trace: bool, // Linux: aya eBPF; Windows: ETW
    pub has_container_isolation: bool,  // Linux: cgroup v2; Windows: Job Object
    pub has_proc_stat_anchor: bool,     // Linux: /proc/<p>/stat + SessionRegistry
}

#[derive(Debug, Clone)]
pub struct ProcessQueryCtx {
    pub pid: u32,
    pub tid: u32,
}

/// 平台无关 VFS 拦截与栅栏控制接口（P0 由 crates/epoch-fuse 实现；P2 预留 crates/epoch-winfsp）
pub trait WorkspaceVfsBackend: Send + Sync {
    /// 建立非破坏性检查点栅栏并等待在途修改回调排空至 T_cut；释放后原写句柄保持有效
    fn fence_checkpoint_drain(
        &self,
        drain_timeout: Duration,
    ) -> Result<CheckpointFenceGuard, String>;

    /// 仅由 epoch restore 调用：递增 min_valid_write_epoch 使旧写句柄返回 -ESTALE
    fn advance_restore_epoch(&self) -> Result<u64, String>;

    /// 检查底层工作树是否存在活跃外部事务锁（如 .git/*.lock）
    fn check_active_git_locks(&self) -> Result<Vec<String>, String>;

    /// 将指定相对路径物化写入受管工作树并同步更新 InodeTable 缓存状态
    fn materialize_restored_file(
        &self,
        rel_path: &Path,
        content_bytes: Option<&[u8]>,
        mode: u32,
    ) -> Result<(), String>;
}

/// 平台无关多主体与工具链归因采集接口（P0 由 procfs/cgroup/ebpf 实现；P2 预留 crates/epoch-etw）
pub trait LineageCollector: Send + Sync {
    fn capabilities(&self) -> CollectorCapabilities;

    /// 注册会话启动根进程实例锚点（P0 用于在 yama.ptrace_scope=1 下通过世界可读信息锚定会话）
    fn register_session_root(
        &self,
        principal: &super::PrincipalRef,
        root_pid: u32,
        root_starttime_ticks: u64,
        cgroup_or_job_id: Option<&str>,
    ) -> Result<(), String>;

    /// 根据内核请求线程上下文解析主体与工具链证据；无法确认时严格返回 UNKNOWN_SESSION
    fn resolve_attribution(
        &self,
        ctx: &ProcessQueryCtx,
    ) -> (super::PrincipalRef, super::ToolExecEvidence, String);
}
```

### 6.3 未来 Windows 宿主机扩展映射预留表 `[P2]`

| 核心抽象能力 | Linux `[P0]` 实现组件（`crates/epoch-fuse` / `epoch-ebpf`） | Windows `[P2]` 扩展映射设计（`crates/epoch-winfsp` / `epoch-etw`） |
| :--- | :--- | :--- |
| **用户态 VFS 代理层** | `fuser` (`/dev/fuse`) + 底层 `backing/` 目录代理 | `WinFsp` 用户态文件系统驱动（重解析点与目录代理） |
| **会话隔离分组** | `cgroup v2` 用户子树委派（`cgroup.procs`） | Windows `Job Object`（进程分配与子进程自动继承句柄） |
| **进程谱系实况追踪** | `aya` CO-RE eBPF (`sched_process_fork/exec/exit`) | `ETW` (`Microsoft-Windows-Kernel-Process` 会话事件流) |
| **防 PID 回绕进程实例键** | `/proc/<pid>/stat` 第 22 字段 `starttime_ticks` | `OpenProcess` + `GetProcessTimes` 提取进程 `lpCreationTime` |

---

## 7. 本分册待验证假设与门禁台账

表 7-1 汇总本分册涉及的全局待验证假设与早期可行性验证计划：

| 编号 | 对应验证节点 | 当前默认假设 | 影响范围 | 验证判定条件与量化方法 | 降级或应对策略 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`[HV-01]`** | **M1 首周门禁 1**（11 月 19 日—21 日） | `Antigravity` 在 WSL2 挂载目录内的操作文件句柄与子进程可进入 FUSE 与归因链，且基础 Git/`cargo`/`pytest` 正常 | 场景 `S1` 主被测对象连通性及基础环境可用性 | 挂载后成功跑通 Git/Rust/Python 基础流程，且主/次被测智能体操作均产生非空可信 `AttributionEvent` | 若遇跨会话宿主守护进程代理盲区，立即切换为 `epoch run` 拉起 WSL2 内独立 CLI 形态智能体会话作为受控验收主路径并如实披露边界 |
| **`[HV-02]`** | **M1 首周门禁 2**（11 月 19 日—22 日） | 普通用户无 `root`/`CAP_BPF` 下 `cgroup v2` 或 `Mode-Minimal` 根实例锚点可在 `yama.ptrace_scope = 1` 时稳定运行 | 归因模式选择（`Mode-Full`/`CgroupProc`/`Minimal`）与任务 2 达标 | 检查 `ptrace_scope`、`hidepid` 与 `cgroup` 写权限；在最保守 `Mode-Minimal` 下完成三方主体 + 双工具受控实验且无跨主体误归因 | 自动退化至 `Mode-Minimal`（`ProcStatRootAnchor`）；脱钩孤儿进程无法溯源时严格标 `UNKNOWN_SESSION` 并计入统计分母 |
| **`[HV-03]`** | **M4 基准评测期**（12 月 5 日—8 日） | Loopback-Backed FUSE 与 `ProcessCache` 在 WSL2 原生 `ext4` 上的运行耗时与存储放大处于可接受区间 | 任务 8 性能评测与 P1 过滤参数启用决策 | 与同环境无本系统裸 `ext4` 基线对比执行 >=3 次重复测试（`cargo`/`pytest`/`git rebase`） | 调优内核 `entry/attr_timeout` 失效策略，或在明确披露规则的前提下启用 P1 `--filter-profile build-bypass` |
| **`[HV-04]`** | **M2/M4 稳定性期**（11 月 23 日—12 月 8 日） | 活动子进程运行期间触发 `checkpoint` 栅栏排空时延短且不卡死构建流；`restore` 递增恢复代际后旧句柄稳定收到 `-ESTALE` | 场景 `S2` 恢复保护与场景 `S3` 检查点句柄延续性 | 故障与并发测试中：`C1` 前后持续写入的子进程全程正常退出；`restore` 后残留写句柄确定返回 `-ESTALE` | 针对超长阻塞写优化栅栏超时策略与单句柄细粒度同步 |
