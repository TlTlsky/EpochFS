# EpochFS v2 从零重启工程总指南（2026-11-28 ~ 2026-12-11）

> **文档定位**：本指南是在归档 EpochFS v1（`titi` @ `ef18519`、`origin/pr/4` @ `dd85b3c`）并彻底清理过度治理与工程包袱后，面向 **13 天单人高效冲刺完成、最终双人清晰提交与答辩** 的唯一实战蓝图。
> **核心原则**：以“赛题任务 1~8 与 6 维实测跑通”为唯一准绳；总代码量严格控制在 **2,500 ~ 3,500 行 Rust + ~800 行 Python 评测脚本**，绝不重蹈 v1 单阶段膨胀至 1.1 万行却未能合入 `main` 的覆辙。

---

## 目录

- [1. 赛题纯化硬要求与得分点](#1-赛题纯化硬要求与得分点)
- [2. 已实证的 WSL2 / FUSE / 归因 / Agent 底层事实](#2-已实证的-wsl2--fuse--归因--agent-底层事实)
- [3. EpochFS v1 踩坑复盘与“绝对不要再犯”黑名单](#3-epochfs-v1-踩坑复盘与绝对不要再犯黑名单)
- [4. 旧版可复用资产与精确提取索引](#4-旧版可复用资产与精确提取索引)
- [5. 13 天单人极简 v2 技术路线与逐日推进计划](#5-13-天单人极简-v2-技术路线与逐日推进计划)
- [6. 赛事 GitLab 双人提交切分与答辩分工蓝图](#6-赛事-gitlab-双人提交切分与答辩分工蓝图)

---

## 1. 赛题纯化硬要求与得分点

> 本章已剥离 v1 自设的 `AGENTS.md`、文件分区锁、`65:35` PR 门禁与 `M0~M5` 内部仪式，仅保留比赛评审与真实场景真正要求的硬指标。

### 1.1 任务 1~8 必达能力与核心场景（`S1~S4`）

| 任务 | 必达核心能力 | 关键技术与验收要求 |
| :--- | :--- | :--- |
| **任务 1：工作区文件透明拦截** | 在工作区挂载点内拦截文件/目录读写与元数据操作，对 `git`、`cargo`、`rustc`、`pytest` 及编码智能体完全透明，零修改工具链。 | 维持标准 POSIX 语义（`O_CREAT`、`O_TRUNC`、`O_APPEND`、`pread`/`pwrite`、`truncate`、跨目录 `rename` 覆盖、`unlink`、`symlink`、`chmod`）；支持已打开句柄在 `unlink` 后继续读写；如实披露 `mmap(MAP_SHARED)` 在 `flush`/`release` 边界的捕获行为。 |
| **任务 2：多主体与工具链归因** | 区分开发者终端（`User`）、至少两个独立编码智能体会话（`Agent-A`、`Agent-B`）及其派生的子进程工具链（`git`、`cargo`/`rustc`、`pytest` 等）。 | 每条变更/审计事件完整记录 **6 要素**；在无 `CAP_BPF`/`cgroup v2` 写权限时提供非特权降级方案（`Mode-Minimal`）；对确实无法归因的进程诚实标记为 `UNKNOWN_SESSION`，绝不伪造或丢弃。 |
| **任务 3：自动版本化与时间旅行** | 自动版本化文件变更，并支持时间线查询与工作区穿梭（`history`、`diff`、`checkpoint`、`restore`、`fork`）。 | 内容寻址存储（CAS）+ 事务化元数据；`checkpoint` 非破坏性落盘；可中断/安全的 `restore`（预检失败零变更；中断恢复不得静默留下混合残余状态）；支持隔离的写时派生 `fork` 工作区。 |
| **任务 4：共享访问与并发一致性** | 多主体并发读、写、重命名、删除，以及活跃写入期间执行 `checkpoint`/`restore` 时具备确定性语义。 | 覆盖并发场景 `C1~C5`：`C1` 单 inode 一致性读写视图；`C2` 过时基线并发写冲突处理（记录前像并执行冲突策略）；`C3` 无死锁 `rename`/`unlink`；`C4` 活跃写句柄 `checkpoint` 截断点 + `restore` 后旧句柄 `-ESTALE` 隔离；`C5` `fork` 空间隔离。 |
| **任务 5：崩溃恢复与数据完整性** | 在 CAS 暂存、WAL 提交或 `restore` 物化任意阶段遭遇 `SIGKILL` / `ENOSPC` / 崩溃时，不损坏历史且不误删用户文件。 | **数据先于元数据**（`staging -> fsync -> rename -> WAL COMMIT`）；已提交纪元 **`RPO = 0`**；**`DanglingRefCount = 0`**；恢复时**仅清理内部 `cas/staging/`**，100% 保留用户/工具链临时文件（`.tmp`、`.part`、`.swp`、`rustc_tmp*`）。 |
| **任务 6：读依赖追踪与知识失效** | 捕获智能体实际读取的文件版本（`ReadSet`），将派生知识产物（`KnowledgeArtifact`）绑定内容哈希（`BLAKE3`），并在底层内容变更时同步失效。 | 去噪捕获（`open` 仅登记意图，真正返回字节的 `read` 才按内容哈希入账）；底层真实内容哈希变化时同步将知识状态由 `VALID` 置为 `STALE`（仅 `mtime`/`chmod` 变化**不得**误触发失效）；失效后查询阻断放行（`trustworthy_for_current_head = false`）。 |
| **任务 7：与 Git 正交共存** | 在受控工作区内完整运行 Git 工作流（`init`、`add`、`commit`、`switch`、`reset --hard`、`rebase`）而不破坏 `.git/` 完整性。 | 全程通过 `git fsck --full --strict`；监测 `.git/*.lock` / 多步 Git 状态并拒绝并发 `epoch restore`（返回 `E_GIT_LOCK_ACTIVE`）；默认 `restore` 仅恢复工作树（不覆盖 `.git/`）。 |
| **任务 8：量化评测、安全与开源声明** | 围绕性能、存储、归因、故障恢复与规模梯度开展对比实验；落实敏感文件防护与开源依赖边界声明。 | 与同机裸 `ext4`（`bare_ext4`）至少 3 轮重复对比；`UNKNOWN_SESSION` 诚实计入 `FN`/`FNR`；运行故障注入测试；严格保护凭据文件不入库；完整披露复用开源 crate 与原创增量。 |

**4 个端到端必过核心场景（`S1~S4`）**：
- **`S1`（多主体并发归因）**：`User` + `Agent-A` + `Agent-B` 并发修改文件并触发 `git`/`pytest`/`cargo`/`rustc` -> 6 要素审计完整切分各主体与派生工具，未锚定进程诚实落入 `UNKNOWN_SESSION`。
- **`S2`（写冲突与时间旅行）**：`Agent-A` 与 `Agent-B` 基于同一基线 `V1` 并发修改同一文件 -> 按既定策略检测并记录冲突与前像 -> `epoch diff` 查看差异 -> `epoch restore V1` 回滚（含预检失败零副作用验证）。
- **`S3`（活跃句柄 + 崩溃恢复 + `fork`）**：子进程持有活跃写 FD 并产生用户临时文件（如 `agent_draft.tmp`、`rustc_tmp_99.o`）-> 执行 `epoch checkpoint C1`（旧 FD 继续可用）-> 持久化中途触发 `SIGKILL` -> 重启恢复仅清扫 `cas/staging/` 且 100% 保留用户临时文件 -> 基于 `C1` 执行 `epoch fork` 并干净通过 `cargo check`/`pytest`。
- **`S4`（Git 共存 + 读依赖因果失效）**：`Agent-A` 读取 `{f1@h1, f2@h2}` 并登记 `KnowledgeArtifact`（`VALID`）-> `User` 执行 `git commit/switch/reset/rebase` 变更 `f2` -> `git fsck` 校验通过 -> 知识产物同事务自动变为 `STALE` -> `Agent-B` 查询时被拦截（`trustworthy_for_current_head = false`）。

### 1.2 六要素强制归因结构（`AttributionEvent`）

每条被记录的文件系统变更/审计事件必须具备以下 6 项核心要素：

1. **主体（Subject）**：`principal_id`（如 `user:dev:s0`、`agent:codex:sess1` 或 `UNKNOWN_SESSION`）、`role`（`User` / `Agent` / `Unknown`）、`session_id`、`attr_source`，以及进程证据（`pid`、`tid`、`starttime_ticks`、`ppid`、`uid`、`gid`、`comm`、`exe_path`、`cmdline`、`ancestry_tools`）。
2. **操作（Operation）**：`op_kind`（`Create`、`WriteCommit`、`Truncate`、`Rename`、`Unlink`、`Chmod`、`Symlink`、`GitLockAcquire`、`Checkpoint`、`Restore`、`Fork`；以及用于审计/读集的 `Read`）。
3. **对象（Object）**：规范化工作区相对路径 `rel_path`（以及 `Rename`/`Symlink` 的 `target_rel_path`）、`inode`、`inode_gen`。
4. **前后状态（Pre/Post State）**：`pre_state` 与 `post_state`（`exists`、64 位十六进制 `BLAKE3` `blob_hash` [目录/敏感文件/旁路文件为 `None`]、`size`、`mode`、`mtime_ns`）。
5. **顺序（Order）**：工作区全局严格单调递增序列号 `lamport_seq`（及关联 `epoch_id`）。
6. **时间（Time）**：单调时钟 `mono_ts_ns` + 挂钟时间 `wall_ts_ns`。

### 1.3 评分特征 1~7 对照表

| 评分特征 | 优先级定位 | 核心评分点与交付落点 |
| :--- | :--- | :--- |
| **特征 1：工作区透明性与工具链零侵入** | 必达基线（`P0`） | 零修改 `git`/`cargo`/`rustc`/`pytest`/智能体；FUSE 挂载点下标准 POSIX 语义成立；明确声明 `MAP_SHARED` 与挂载点外路径边界。 |
| **特征 2：跨平台扩展架构** | 单平台落地（`P0`）+ 接口可拓展（`P2`） | 比赛要求在一套主平台（`Linux x86_64` / WSL2 原生 `ext4`）完整交付；保持 OS 采集层与核心存储/WAL 模块解耦，说明未来扩展 Windows（`WinFsp` + `ETW`）的可行性即可，**不写 Windows 代码**。 |
| **特征 3：并发协作与冲突处理** | 确定性语义（`P0`）+ 高级合并（`P2`） | 共享挂载与隔离 `fork`；基线冲突审计与保护策略；`C1~C5` 状态机。AST 三路语义合并属于 `P2` 明确不做。 |
| **特征 4：时间旅行、检查点与崩溃恢复** | 必达基线（`P0`）+ 冷数据 GC（`P1`） | 两阶段 CAS + SQLite `WAL`（`synchronous=FULL`）、`RPO = 0`、安全 `checkpoint`/`restore`/`fork`、严格仅清理 `cas/staging/`。`epoch gc` 作为 `P1` 轻量命令。 |
| **特征 5：低运行时开销与存储效率** | 必达对比（`P0`）+ 构建过滤（`P1`） | 写合并防抖（`W_quiet`）、缓存哈希、进程归因缓存、`zstd` 压缩；与 `bare_ext4` 同机多轮对比；若启用 `--filter-profile build-bypass`，必须双组并列披露。 |
| **特征 6：增量演进与多智能体可观测性** | 增量核心（`P0`）+ 扩展协议（`P2`） | 仅存变更路径增量条目 + 基于反向依赖索引的快速知识失效。`TaskHandoffBundle`、MCP server、UDS daemon 属于 `P2` 仅在报告保留设计、不写代码。 |
| **特征 7：安全隐私与开源原创声明** | 必达基线（`P0`） | 敏感文件 4 项硬规则、最小权限目录/文件模式（`0700` 目录、`0600` DB/锁、`0400` CAS 对象）、脱敏导出、诚实 `UNKNOWN_SESSION` 统计、清晰列出复用开源库与原创模块。 |

### 1.4 评测硬规则与合法 Out-of-Scope 边界声明

**评测与合规硬规则**：
1. **裸 `ext4` 同机基准（$N \ge 3$ 轮）**：所有性能对比必须在同一台机器、同一原生 `ext4` 分区、相同工具链版本与固定随机种子（`EPOCH_EVAL_SEED`）下，对比无 EpochFS 的 `bare_ext4`，执行 **1 次丢弃预热 + 至少 3 轮（推荐 5 轮）正式测试**，报告 Mean、Median、StdDev、Min–Max 与 IQR。
2. **`UNKNOWN_SESSION` 诚实入账**：未能锚定到具体会话的孤儿事件必须留在混淆矩阵分母与 `FN` 中（$FN = FN_{\text{missing}} + FN_{\text{unknown}} + FN_{\text{misattributed}}$，$UnknownRate = FN_{\text{unknown}} / |G|$），**严禁剔除出分母**；每类误报率严格采用 One-vs-Rest 公式 $FPR_c = FP_c / (FP_c + TN_c)$。
3. **敏感文件 4 条铁律**（覆盖 `.env`、`.env.*` [放行 `.env.example`/`.sample`/`.template`]、`*.pem`、`*.key`、`*.p12`、`*.pfx`、`*.jks`、`id_rsa*`、`id_ed25519*`、`id_ecdsa*`、`.git-credentials`、`.netrc`、`.pypirc`、`.npmrc`、`*credentials*.json`、`*secret*.{json,yaml,toml}` 及私钥 PEM 头）：
   - 仅记录加盐摘要元数据（`REDACTED_SENSITIVE:<keyed_digest>`，严禁无盐哈希）；
   - **绝不**将明文内容写入 `cas/blobs/`；
   - `epoch restore` **必须保留**本地已存在的敏感文件不被覆盖并打印提示；
   - `epoch fork` **必须跳过**复制明文敏感文件并打印警告。
4. **过滤档位双披露**：默认 `full` 全量归档为主基准；若评测 `build-bypass`（跳过 `target/`、`__pycache__/` 等），必须在报告中并列公开 `full` 与 `build-bypass` 两组数据及过滤规则。
5. **开源声明边界**：在文档与答辩中明确区分开源复用 crate（`fuser`、`rusqlite`、`blake3`、`zstd`、`clap`、`serde`/`serde_json`、`libc`、`thiserror`/`anyhow`/`ctrlc`）与团队自研核心逻辑。

**合法 Out-of-Scope 边界声明（答辩可直接公开，无需用复杂代码硬扛）**：
- **挂载点之外路径**（`/tmp`、`~/.cargo/registry`、系统头文件）：`DeclaredOutOfScope`，不拦截、不归档，在 `CompatPassRate` 分母中扣除并单独汇报 $N_{\text{out\_of\_scope}}$。
- **绕过挂载点直写 `backing/` 目录**：`Unsupported Usage`，不在线拦截，仅支持离线一致性校验。
- **IDE 长驻共享守护进程多路复用**：Antigravity / VS Code Remote-WSL 内置文件工具直接由共享 `language_server` / Extension Host 单一 PID 发起，OS 层面无法在无 IDE IPC 协议下拆分并发对话；采用 `epoch run` 包裹 CLI 智能体（如 `codex exec`）作为可控对照链路。
- **`MAP_SHARED` 异步脏页回写**：内核线程异步刷脏页时 PID 无法对应用户进程，仅在 `msync`/`flush`/`release` 边界同步捕获。
- **明确延后的 `P2` 项**：Windows (`WinFsp`/`ETW`)、AST 三路语义合并、`FastCDC` 分块（v2 统一使用整文件 CAS）、`TaskHandoffBundle` / MCP / UDS 守护进程，以及非核心 `viewer/`。

---

## 2. 已实证的 WSL2 / FUSE / 归因 / Agent 底层事实

> 本章全部数据均来自 `titi`（`docs/notes_a/m1_hv01.md`）与 `origin/pr/4`（`docs/notes_b/m1_hv02.md`、`scripts/check_env.sh`）在当前真实 WSL2 宿主上的实测日志，是 v2 选型可以直接信赖的物理底座。

### 2.1 内核、文件系统与无特权 FUSE 环境（HV-01 & HV-02 实测）

| 观测维度 | 实测真实数据与环境事实 | 对 v2 设计的直接结论 |
| :--- | :--- | :--- |
| **OS 与内核** | `Linux 6.18.33.2-microsoft-standard-WSL2`（`x86_64`），普通用户 `uid=1000` | 仅需针对此环境交付 100% 稳定实现 |
| **原生 `ext4` vs `/mnt/c` 9P 陷阱** | 原生 VHDX `ext4`（`rw,relatime,discard,errors=remount-ro,data=ordered`，`stat -f -c %t` 魔数 `0xef53`）POSIX 锁与原子重命名全通；`/mnt/[a-zA-Z]/` 为 DrvFs/9P（`v9fs`），stat 与小文件开销高出数量级且原子语义残缺 | 工作区、backing、CAS 与评测目录**必须落在原生 `ext4`**；直接复用 `check_env.sh` 硬拦截 `/mnt/<drive>/`（含软链穿透解析） |
| **`/dev/fuse` 与 `fusermount3`** | `/dev/fuse` 权限为 `crw-rw-rw- 1 root root 10, 229`；系统已装 `fusermount3 3.10.5` | 普通用户无需 `sudo` 即可挂载卸载 |
| **`fuser 0.15` 纯 Rust 挂载模式** | `fuser = { version = "0.15", default-features = false, features = ["abi-7-12"] }` 直接调用 `fusermount3`，**无需安装 `libfuse3-dev` 头文件与 `pkg-config`**；`/proc/mounts` 实测挂载为 `epochfs <mnt> fuse rw,nosuid,nodev,relatime,user_id=1000,group_id=1000,default_permissions 0 0` | 直接锁死此 `Cargo.toml` 依赖配置，零系统库构建折腾 |
| **工具链与内嵌 SQLite** | `rustc 1.100.0` / `cargo 1.100.0`、`git 2.34.1`、Python `3.10.12`、`pytest 9.2.0`（`uv` Python `3.13.15`）；`rusqlite 0.32` 开启 `bundled` 静态编译 SQLite，实测支持 `journal_mode=WAL`、`synchronous=FULL`、`foreign_keys=ON`、`busy_timeout=5000` | 不受宿主 `libsqlite3` 版本漂移影响 |

### 2.2 权限边界、`yama.ptrace_scope=1` 与非特权归因实测（HV-02）

- **`CAP_BPF` / `CAP_PERFMON` 不可用**：虽然 `/sys/kernel/btf/vmlinux` 可读（`btf_readable = true`），但普通 WSL2 终端的 `CapEff` **缺少 `CAP_BPF`（bit 39）与 `CAP_PERFMON`（bit 38）**。因此 eBPF（`aya`）在普通用户下不可运行，**`Mode-Minimal`（根锚点 + `/proc/<pid>/stat`）是唯一可靠的默认主力路径**。
- **`yama.ptrace_scope = 1` 下 `/proc/<pid>/stat` 免疫机制**：
  - 实测在 `yama.ptrace_scope = 1` 下，跨独立终端/同级会话读取 `/proc/<sibling>/environ` 与 `/proc/<sibling>/fd` 会触发 **`EACCES`**。
  - 但 **`/proc/<pid>/stat` 始终对同用户可读**。通过定位 `comm` 首个 `'('` 与最后一个 `')'`（兼容 `comm` 含空格或括号，如 `tokio-rt-worker`、`Relay(1511)`、`opt *`），可稳定提取其后的 `ppid` 与第 22 字段 **`starttime_ticks`**，从而以 `(pid, starttime_ticks)` 作为抗 PID 复用的进程实例主键。
  - 这证实了单靠 `environ` 在多会话并发时会失败，**必须使用 `epoch run` 在 `fork+exec` 时通过管道同步写入 `(wrapper_pid/child_pid, starttime_ticks)` 根锚点后再放行子进程 `exec`**。
- **`cgroup v2` 行为**：普通终端直接向 `/sys/fs/cgroup/` 创建子组报 **`EACCES`**；在支持用户态 systemd 时，通过 `systemd-run --user --scope --quiet -p Delegate=yes ...` 可成功创建委托子组并由子进程自动继承。
- **HV-02 原型实测数据**：
  - `probe_attribution.py verify --no-env-beacon` 在禁用环境变量信标的情况下，并发启动 3 个独立 `os.getsid` 会话（`user:dev`、`agent:a`、`agent:b`）及真实 `git`/`python3` 子进程：**`6/6`（100%）精准归因**，未注册观察进程准确落入 **`UNKNOWN_SESSION`**。
  - `attribution_ground_truth.py generate --seed 19 --rounds 3`：成功生成并执行 **12/12** 跨主体（`write`/`read`/`rename`/`unlink`）真值样本。
  - `bare_ext4.py --toolchain`：跑通 5 类负载（`MB-SEQ-IO`、`MB-META-SMALL`、`MB-MACRO-GIT`、`MB-MACRO-CARGO`、`MB-MACRO-PYTEST`）x（1 预热 + 3 正式）= **20/20** 条通过记录。
  - `origin/pr/4` 评测套件全部单元测试（最终扩展至 **33** 个 `def test_*`：`test_m1.py` 21 个、`test_m1_bare.py` 4 个、`test_m1_env.py` 8 个）全部通过。

### 2.3 FUSE 真实工具链与 `codex-cli` 实测数据（HV-01）

- **`epoch mount` 与工具链端到端实测**：
  - 挂载就绪延迟（`--ready-file`）：**`50.45 ms`**。
  - POSIX 基础 + `H-01` 验证（创建、追加、双句柄 `pwrite`->`seek(0)`->`read` 返回 `BBBB`、嵌套目录重命名、软链接、`.epoch` 隐藏返回 `ENOENT`）：**`11.97 ms`**，退出码 `0`。
  - 完整 Git 工作流（`init` -> `config` -> `add` -> `status` -> `commit` -> 修改 -> `diff` -> `add` -> `commit` -> `git fsck --full --strict`，覆盖 `.git/index.lock -> .git/index` 原子重命名）：**`324.47 ms`**，退出码 `0`。
  - Cargo 编译测试（`CARGO_TARGET_DIR` 位于挂载点内，含 `.cargo-lock`、`.rmeta`/`.rcgu.o`、`rust-lld`）：总耗时 **`728.64 ms`**（`cargo check` `104.29 ms`，`cargo test` `622.01 ms`），退出码 `0`。
  - Pytest 套件（3 断言 + `tmp_path` + `.pyc` 字节码生成）：**`144.53 ms`**，退出码 `0`。
  - 进程归因统计：共采集 **`1,077`** 条 VFS 事件，其中 **`1,021`** 条归属 `hv01-agent-session-01`（`git`: 424、`rustc`: 227、`rust-lld`: 148、`cargo`: 86、`python3`: 31、`pytest`: 14 及 LLVM `opt *`），另有 **`56`** 条内核 `pid=0` 回调诚实记为 `UNKNOWN_SESSION`（`unknown:0`）；对照未注入会话运行记录 `1,084` 条事件并全部正确落入 `UNKNOWN_SESSION`。
  - 优雅卸载（`SIGTERM`）：退出码 `0`，`/proc/mounts` **0 残留**；`--store <dir>` 可将元数据库与 CAS 仓库完全隔离在工作树之外。
- **真实编码智能体（`codex-cli 0.169.0`）穿透沙盒实测**：
  - 在挂载点内 `bugfix_crate` 上执行 `codex exec --ephemeral -s workspace-write -C <mnt>/bugfix_crate` 修复预埋 bug（修复前 `cargo test` 退出码 `101`）：
    - 智能体执行总耗时 **`29,382 ms`**，退出码 `0`；独立 `cargo test -q` 退出码 `0`（`1 passed`）；`git fsck --full --strict` 退出码 `0`（256/256 对象目录完整）；卸载零残留。
    - 共记录 **`1,510`** 条 VFS 事件，其中 **`685`** 条稳定归因至 `agent:codex-cli:hv01-codex-live-01`（`read`: 242、`write`: 205、`open`: 142、`unlink`: 66、`create`: 23、`rename`: 7；涵盖 `rustc`: 255、`rust-lld`: 220、`git`: 112、`cargo`: 75、`opt *`/`coordinator`: 13、`tokio-rt-worker`: 6、`rg`: 2、`cat`: 2）。
    - 实证穿透 **`codex-linux-sandbox`** 的真实进程血缘链：
      `["rustc", "cargo", "codex", "3", "codex-linux-san", "codex", "bash", "language_server", "Relay(1511)"]`
  - **关键技术发现**：对 `O_RDONLY`/`O_WRONLY` 开启 `FOPEN_DIRECT_IO` 可绕过陈旧内核页缓存，确保跨进程覆写后立即在用户态触发 `FUSE_READ` 并读到最新内容。

---

## 3. EpochFS v1 踩坑复盘与“绝对不要再犯”黑名单

### 3.1 量化规模对照与失控现状（`titi` vs `origin/pr/4`）

从 Git 对象统计可见，v1 仅推进到 M1（基础挂载与原型探测）尚未跑通任何 `S1~S4` 闭环，代码与治理资产却已严重失衡：

| 对比维度 | `titi` 分支（成员 A，`ef18519`） | `origin/pr/4`（成员 B，`dd85b3c`） | 失衡结论 |
| :--- | :--- | :--- | :--- |
| **代码总行数**（`.rs/.py/.sh/.sql`） | **`11,207` 行**（Rust 核心+测试约 `10,111` 行） | **`2,629` 行**（含 `ci_guard.py` `1,064` 行，Python 评测+单测 `1,533` 行） | M1 尚未完成全部核心业务已突破 **1.1 万行** |
| **治理与文档行数** | `docs/00`~`05` + `notes_a` **`3,561` 行**；`AGENTS.md` `102` 行；`ci_guard.py` **`1,064` 行** | 同套文档 + `notes_b/m1_hv02.md` `28` 行 | 纯文档与门禁脚本接近 **5,000 行** |
| **核心单文件膨胀** | `fs.rs` (`1,767` 行)、`loopback_fuse.rs` (`1,492` 行)、`wal_store.rs` (`961` 行)、`inode.rs` (`763` 行)、`recovery.rs` (`624` 行)、`cmd_mount.rs` (`607` 行)、`traits.rs` (`507` 行)、`types.rs` (`492` 行) | `probe_attribution.py` (`328` 行)、`test_m1.py` (`326` 行)、`attribution_ground_truth.py` (`227` 行) | 大量代码被消耗在非赛题硬性边界与跨区 Stub |
| **合入主干状态** | `5c8eb5b` -> `1b81dcf` -> `964d4d8` -> `edf78b6` -> `d577ba2` -> `ef18519`（连续 4 轮修补未合入） | `bb200a1` -> `90a6f94` -> `e6200c9` -> `dd85b3c`（连续 3 轮修补未合入） | **`main` 仍停留在 `8db7467`（零业务代码）** |

### 3.2 三大失控根因剖析

1. **双端 AI 互审对抗循环（Mutual AI Review Loops）**：`titi` 在核心提交 `1b81dcf`（5,966 行）后接连出现 4 个修补提交（每轮膨胀 `+501` 到 `+1,034` 行），`origin/pr/4` 也经历 3 轮修补。把另一端 AI 当作“无上限挑刺审查官”，每轮都会挖出 5~10 个理论级 POSIX/并发边界（如 `O_RDWR`+`MAP_SHARED` 页缓存驱逐、多硬链接别名集合、40 跳符号链接预解析），开发端随即堆叠防御补丁，导致代码按“修 1 个 corner case 膨胀 500 行”的速度恶化。
2. **`AGENTS.md` + `ci_guard.py` 分区锁与契约官僚主义**：`zone_ownership.json` 与 `1,064` 行 `ci_guard.py` 将核心目录切分为 `contract_zone` / `zone_a` / `zone_b`，叠加本地 `pre-push` 钩子与异人 PR 强校验。为避免后期改契约，团队第一天就写死 492 行 `types.rs`、507 行 `traits.rs` 与 320 行 `cli_args.rs`，彻底拖死迭代效率。
3. **把“通用内核级 POSIX 文件系统”当成赛题目标**：在 M1 就引入 `epoch-fuse-inval` 异步反向失效线程池与 `ArmedInvalGuard` 自旋等待（数百行高风险异步锁）、每次 `read()` 重算整文件 BLAKE3 哈希的 `H-01` 状态机、`recovery.rs` 624 行手写 40 跳不落盘路径解析、以及 5 阶段 `restore_intent.json` / 3 种并行冲突模式 / `VfsOpGate` 等超前基础设施。

### 3.3 v2 “绝对不要再犯”黑名单（Do-Not-Repeat Blacklist）

| 编号 | v1 踩坑黑名单项（v2 严禁出现） | 陷阱本质 | v2 正确替代方案 |
| :--- | :--- | :--- | :--- |
| **BL-01** | **禁止多轮 AI 无限挑刺互审循环** | 每轮新增 500+ 行理论边界补丁，拖死 2 周赛程 | 以**赛题任务 1~8 与 `S1~S4` 端到端通过**为唯一验收准绳；非赛题触发的理论边界不写补丁 |
| **BL-02** | **禁止 `AGENTS.md` / `ci_guard.py` / 分区 PR 锁** | 单人主写期维护多分支与 PR 门禁纯属自我内耗 | 单主干快速推进，仅在最终向赛事 GitLab 提交时按第 6 章蓝图切分提交 |
| **BL-03** | **禁止 `O_RDWR` + `MAP_SHARED` 异步 `inval_inode` 线程池与 `ArmedInvalGuard` 自旋** | 与内核 `i_rwsem` 极易产生隐蔽竞态及巨额调试成本 | `O_RDONLY`/`O_WRONLY` 走 `FOPEN_DIRECT_IO`，`O_RDWR` 走常规页缓存并在 `release()` 刷盘快照，零异步内核失效线程 |
| **BL-04** | **禁止每次 `read()` 流式重算整文件哈希与 `Option<EpochId>` Dirty-Burst 状态机** | 每次 4KB 读取重算整文件造成严重读放大与复杂度 | `InodeTable` 缓存 `(ino, size, mtime_ns) -> blob_hash`（写操作即失活缓存）；`read_at_epoch` 直接记当前 `head_epoch_id`（有未提交脏句柄时标注 `dirty=true`） |
| **BL-05** | **禁止手写 40 跳符号链接预解析、多硬链接别名集合与自定义 `VfsOpGate`** | 编码工作区无复杂跨目录共享硬链接语义，手写解析极易出错 | `InodeTable` 仅维护 `ino <-> rel_path` 一对一映射；排空栅栏直接使用 `std::sync::RwLock<()>` |
| **BL-06** | **禁止 5 阶段 `restore_intent.json` 与 3 种并行冲突策略全量编码** | 组合状态机使测试矩阵膨胀 6 倍 | SQLite `meta_kv` 单一 `restore_in_progress` 标记 + 幂等覆写恢复；并发策略聚焦 **`audited-lww`（默认记录冲突）+ `strict-cas`（或 `shadow-diverge` 二选一）** |
| **BL-07** | **禁止在无 `CAP_BPF` 下折腾 `epoch-ebpf` (`aya`) 与强制 `cgroup` 创建** | HV-02 已实证 WSL2 普通用户无 `CAP_BPF`/`CAP_PERFMON` 且建 cgroup `EACCES` | 坚定以 **`epoch run` 管道同步根锚点 + `/proc/<pid>/stat` 祖先链回溯 + 环境变量信标** 为核心归因路径 |
| **BL-08** | **禁止 500 行 Trait 抽象层与 `[P2]` 跨平台占位代码** | 无第二平台实现时写巨型 Trait 纯属样板代码税 | 直接使用具体 struct（`CasStore`、`WalStore`、`AttrResolver`），仅通过第 6 章“薄接缝”保持模块边界清晰 |

---

## 4. 旧版可复用资产与精确提取索引

### 4.1 归档仓库与校验信息（`archive/epochfs_v1_20261128/`）

全部 v1 代码、文档、Git 历史及未合入的 Member B PR #4 已完整封存至 `archive/epochfs_v1_20261128/`，本地原始分支 `main`（`8db7467`）与 `titi`（`ef18519`）保持零改动：

| 归档文件 / Ref | 大小 / Commit SHA | SHA-256 / 说明 |
| :--- | :--- | :--- |
| `archive/epochfs_v1_20261128/epochfs_v1_all_refs.bundle` | `381,739` bytes (`373K`) | `21818e5d9c4c4bb6d97faea51c85e8c6a8463ce072fe8da4216fac4e50eeb08d`（含全部分支 Git bundle） |
| `archive/epochfs_v1_20261128/epochfs_v1_sources_and_docs.tar.gz` | `457,336` bytes (`447K`) | `8cdecb6d55ae81075c0cff44204504c7e369e7d693b3aae5a8afa3efd31c838f`（含 `titi` 与 `member_b_pr4/`） |
| `main` / `titi` / `origin/pr/4` / `origin/Joker.Li-branch` | `8db7467` / `ef18519` / `dd85b3c` / `7b56fcc` | 完整索引见 [ARCHIVE_MANIFEST.md](file:///home/titi/competition_operatingsystem/archive/epochfs_v1_20261128/ARCHIVE_MANIFEST.md) |

常用一行提取命令（建议提取至 `/tmp` 后按需精选复制，切勿整目录拷回）：

```bash
# 提取特定文件或 Member B 的评测基线到 /tmp
tar -xzf archive/epochfs_v1_20261128/epochfs_v1_sources_and_docs.tar.gz -C /tmp \
  epochfs_v1_snapshot/crates/epoch-core/src/cas.rs \
  epochfs_v1_snapshot/member_b_pr4
```

### 4.2 可直接抢救复用的 Rust 资产（来自 `titi`）

| 归档内路径（`epochfs_v1_snapshot/...`） | 精确可复用函数 / 结构 / 依赖 | v2 复用方式与裁剪动作 |
| :--- | :--- | :--- |
| `Cargo.toml` | `fuser` (`0.15`, `abi-7-12`)、`rusqlite` (`0.32`, `bundled`)、`blake3` (`1.5`)、`zstd` (`0.13`)、`clap` (`4.5`)、`serde`/`serde_json`/`thiserror`/`anyhow`/`libc`/`ctrlc` | **直接复用**，已实测零系统头文件依赖编译通过 |
| `crates/epoch-core/src/cas.rs` | `FsCasStore`、`hash_bytes`、`put_bytes`、`put_file`、`get_bytes`、`verify_blob`、`sync_dir` 及 3 个单测 | **直接复用**（约 370 行），两阶段 `staging -> sync -> rename` 完整可用 |
| `crates/epoch-core/src/fault_point.rs` | `fault_point::check`、`ScopedFaultPoint`、`EPOCH_FAULT_POINT` 解析（151 行） | **直接复用**，轻量支撑 `FI-01~05` 确定性故障注入 |
| `crates/epoch-core/src/epoch_dag.rs` | `EpochDag::ancestors`、`find_lca`、`children`（132 行） | **直接复用**，支撑 `history` 与 `diff` 父链检索 |
| `crates/epoch-core/src/traits.rs` | `BasicPathSensitiveFilter`（路径正则 + PEM 头检测）与 `SqlKnowledgeInvalidator` 同事务 SQL 失效片段（约 200~350 行区间） | **局部摘抄约 80 行**，剥离全部 500 行 Trait 壳 |
| `crates/epoch-fuse/src/attribution.rs` | `parse_proc_stat_str`（兼容 `comm` 空格与括号）、`read_proc_env_beacon`、`ProcessAttributionCache`（约 1~240 行） | **局部复用前 240 行**，将日志落盘简化为直接入库/轻量 JSONL |
| `crates/epoch-fuse/src/inode.rs` | `metadata_to_file_attr`、`is_hidden_internal_name`、`is_hidden_rel_path`、`validate_entry_name`（前 90 行） | **仅摘抄工具函数**，丢弃 `aliases: BTreeSet<PathBuf>` 复杂追踪 |
| `crates/epoch-fuse/src/lib.rs` | `write_ready_marker`、`validate_mount_config`、`epoch_error_to_errno`、`MountOption` 挂载参数配置 | **摘抄挂载模板**，删除 `epoch-fuse-inval` 线程创建 |
| `crates/epoch-fuse/tests/loopback_fuse.rs` | `git init/commit/fsck`、`cargo check/test`、`pytest` 夹具构造片段 | **按需参考夹具**，禁止照搬 1,492 行全文件 |

### 4.3 可直接复用的脚本与评测框架（来自 `member_b_pr4/`）

| 归档内路径（`epochfs_v1_snapshot/member_b_pr4/...`） | 核心能力与文件规模 | v2 复用方式 |
| :--- | :--- | :--- |
| `scripts/check_env.sh` | WSL2 原生 `ext4`（`0xef53`）检验、硬拦截 `/mnt/[a-zA-Z]`（含软链）、探测 `/dev/fuse`/`fusermount3`/`CapEff`/`ptrace_scope`/`cgroup_v2` 并输出 `env_manifest.toml`（154 行） | **直接复用**为 v2 一键环境预检门禁 |
| `scripts/probe_attribution.py` | 管道同步 `fork+exec` 的 `command_wrapper`、`ProcStatRootAnchor` 祖先链解析器、`UNKNOWN_SESSION` 降级与 `systemd-run --user --scope` 探针（328 行） | **核心参考与逻辑移植**（将同步写锚点后放行 `exec` 的模式直接移植为 Rust `epoch run`） |
| `benches/bare_ext4.py` | 同机裸 `ext4` 基准 runner（1 预热 + `--repeats` 正式，`MB-SEQ-IO`/`MB-META-SMALL`/`MB-MACRO-GIT`/`CARGO`/`PYTEST` + `GIT_*` 隔离，179 行） | **直接复用**并挂载 EpochFS 组形成双组对比 |
| `benches/attribution_ground_truth.py` | 跨主体写/读/重命名/删除真值生成器 `generate` 与盲测窗口 1-to-1 配对评分器 `score`（输出 `accuracy`、`joint_accuracy`、`unknown_rate`、`macro_fpr`、`fpr_micro`、`precision_named`、`spurious_rate`，227 行） | **直接复用**为维度二自动打分脚本 |
| `scripts/m1_tools.py` & `scripts/tests/test_m1*.py` | `tool_matches`、`pytest_environment` 及 **33** 个环境/打分回归单测（约 645 行） | **直接复用**，保障评测脚手架自身零回归 |

### 4.4 可复用的 6 维（6D）量化评测矩阵与核心指标公式

| 评测维度 | 核心工作负载与基线 | 核心量化公式与通过断言 |
| :--- | :--- | :--- |
| **D1：兼容性与安全** | `CMP-POSIX-BASIC`、`CMP-GIT-WORKFLOW`、`CMP-TOOLCHAIN-BUILD`、`CMP-AGENT-REAL`（`codex-cli`）、`CMP-SEC-*`（canary 入库/恢复保留/派生跳过）、`CMP-OOS-BOUNDARY` | $\text{CompatPassRate} = \frac{N_{\text{pass}}}{N_{\text{total}} - N_{\text{out\_of\_scope}}} \times 100\% = 100\%$；`SensitiveLeakCount = 0`；`SensitiveLocalPreservationRate = 100%` |
| **D2：多主体归因精度** | `attribution_ground_truth.py`（`User` + `Agent-A` + `Agent-B` + `git`/`cargo`/`pytest`）；覆盖 `Mode-Minimal` 默认路径与 `systemd-run` 委托对照组 | $\text{Accuracy}_{\text{global}} = \frac{TP}{|G| + |S_{\text{spurious}}|}$；$FN = FN_{\text{missing}} + FN_{\text{unknown}} + FN_{\text{misattributed}}$；$\text{UnknownRate} = \frac{FN_{\text{unknown}}}{|G|}$；One-vs-Rest $\text{FPR}_c = \frac{FP_c}{FP_c + TN_c}$ |
| **D3：I/O 与工具链性能** | 同机 `bare_ext4`（1 预热 + $N \ge 3$ 轮）：`MB-SEQ-IO` (128 MiB)、`MB-RAND-4K` (4000 ops)、`MB-META-SMALL` (1000 文件)、`MB-STAT-MIX` (5000 文件)、`MB-MACRO-GIT` / `CARGO` / `PYTEST`（`full` 与 `build-bypass` 并列） | $\text{Overhead}_{\text{mean}} = \frac{\bar{T}_{\text{EpochFS}} - \bar{T}_{\text{ext4}}}{\bar{T}_{\text{ext4}}} \times 100\%$（同步报告 Median、StdDev、Min–Max、IQR） |
| **D4：存储放大与去重** | `sync` 后物理块统计：`ST-MICRO-EDIT`（小改写突发合并 vs WAF）、`ST-DEDUP-REVERT`（循环版本+副本）、`ST-DEDUP-FORK`（5 分支增量）、`ST-CARGO-PROFILE`（`full` vs `build-bypass`） | $\text{SAF}_{\text{worktree}} = \frac{S_{\text{cas}} + S_{\text{meta}}}{S_{\text{worktree}}}$；$\text{WAF} = \frac{S_{\text{cas}} + S_{\text{meta}}}{W_{\text{raw\_bytes}}}$；$\text{DedupRatio} = \frac{L_{\text{archived}}}{S_{\text{cas}}}$ |
| **D5：故障注入与恢复** | `EPOCH_FAULT_POINT` + Release 二进制随机 `SIGKILL`：`FI-01`（用户 `.swp`/`rustc_tmp_99.o` 存活）、`FI-02`（CAS staging 中断）、`FI-03`（WAL COMMIT 前中断）、`FI-04`（活跃 FD + `-ESTALE`）、`FI-05`（`restore` 中途中断）、`FI-06`（`ENOSPC`）、`FI-07`（`.git/index.lock`） | `RPO = 0`；`DanglingRefCount = 0`；`StagingCleanupRate = 100%`；`UserTempFileSurvivalRate = 100%`；`sensitive_files_preserved = true` |
| **D6：规模与并发梯度** | 控制变量测 P50/P95/P99：`1k -> 10k -> 50k` 文件数、`1 -> 2 -> 4` 并发会话、`100 -> 1k -> 10k` 纪元深度 | 输出 `mount`、`checkpoint`、`stat`、`fork`、`history`、`diff`、`restore`、`knowledge query` 延迟斜率曲线 |

---

## 5. 13 天单人极简 v2 技术路线与逐日推进计划

### 5.1 技术路线选型对比

| 候选路线 | 核心机制 | 任务 1~8（含 `ReadSet` 与并发仲裁）覆盖度 | WSL2 普通用户可行性与风险 | 预期工程规模 |
| :--- | :--- | :--- | :--- | :--- |
| **路线 A（唯一推荐）：极简 Close-to-Open Pass-Through FUSE + SQLite WAL + 整文件 CAS** | `fuser 0.15` + `fusermount3` 透传读写至 `backing/`；写句柄 `release`/`unlink`/`rename` 防抖合并提交快照；`read()` 记录 `ReadSet` | **100% 原生覆盖**：天然拦截 `read()`/`write()`/`rename()`/`unlink()`；`.epoch` 对工具链不可见；可在写入口做冲突拦截与并发栅栏 | **最低风险**：HV-01 已实证普通用户 50ms 挂载、`git`/`cargo`/`pytest`/`codex` 全通 | **2,500 ~ 3,500 行 Rust** + ~800 行评测 |
| 路线 B：OverlayFS + `fanotify` | 内核 OverlayFS + `fanotify` 监听 | **残缺**：无法精细拦截 `read()` 构造 `ReadSet`，无法在冲突写前重命名/拦截 | **高风险**：WSL2 普通用户挂载受限，全局 `fanotify` 需特权 | — |
| 路线 C：`LD_PRELOAD` / `ptrace` | libc 拦截或系统调用追踪 | **易漏且破坏工具链**：静态二进制（`rust-lld`）绕过 `LD_PRELOAD`；`ptrace` 与 `codex-linux-sandbox` 冲突严重且拖垮 `cargo` | **极高风险**：实测沙盒嵌套极易卡死 | — |
| 路线 D：纯 `inotify` + `git` plumbing | 目录监听 + `git write-tree` | **无法满足核心任务**：无 `pid` 归因、无 `read()` 读集、无 `.git/index.lock` 并发保护 | **得分上限极低**：难以通过 OS 系统级答辩 | — |

### 5.2 v2 极简核心架构与内核页缓存策略

```mermaid
flowchart LR
    TOOLS["工具链与智能体 (git / cargo / pytest / codex)"] -->|"epoch run 注入根锚点"| SESS["sessions 表 (pid, starttime_ticks)"]
    TOOLS -->|"POSIX VFS 调用"| FUSE["EpochFuseFs (O_RDONLY/O_WRONLY DIRECT_IO, O_RDWR Cache)"]
    FUSE -->|"穿透读写"| BACK["backing/ 工作树原生 ext4"]
    FUSE -->|"RwLock 读锁 + dirty 标记"| WORKER["SnapshotWorker (150ms 防抖合并 + .git/*.lock 避让)"]
    FUSE -->|"缓存哈希查询 + read()"| READSET["ReadSet & Attribution (/proc 回溯)"]
    WORKER -->|"两阶段 staging -> fsync -> rename"| CAS["cas/blobs (BLAKE3 + zstd)"]
    WORKER -->|"同一 BEGIN IMMEDIATE 事务"| WAL["meta.sqlite WAL (5张核心表 + Knowledge 同步失效)"]
    READSET --> WAL
```

**FUSE 缓存与任务 1~8 极简落地铁律**：
1. **页缓存三分流（零 `inval_inode` 异步线程）**：挂载参数设 `attr_ttl = 0`、`entry_ttl = 0`。对 **`O_RDONLY` 与 `O_WRONLY` 开启 `FOPEN_DIRECT_IO`**，保证每次写入立即直达用户态且每次读取必进 `FUSE_READ`（既消除跨进程缓存陈旧，又自然完成 `ReadSet` 捕获）；对 **`O_RDWR` 保持 `open_out_flags = 0`**，放行 `cargo`/`git`/`sqlite` 的 `MAP_SHARED` 页缓存，仅在 `release()` 时触发落盘快照。
2. **后台防抖快照（T1/T4）**：写操作仅标记 `dirty` 并把审计事件入内存队列，**不在 `write()` 同步路径算 BLAKE3 或写 SQLite**；单个后台 `SnapshotWorker` 按 `150ms` 静默防抖合并微纪元，遇 `.git/*.lock` 存在时退避延迟提交（上限 500ms）。
3. **归因与读集去噪（T2/T6）**：`epoch run --principal <id> -- <cmd>` 使用 `pipe` 同步写完根锚点再放行子进程 `exec`；`InodeTable` 按 `(ino, size, mtime_ns)` 缓存整文件 BLAKE3（写入/截断/重命名即失活），`epoch knowledge record` 先刷出挂起脏文件再绑定版本；提交新纪元时在**同一 SQLite `BEGIN IMMEDIATE` 事务 `COMMIT` 前**执行 `UPDATE knowledge_artifacts SET status='STALE'`。
4. **排空、恢复与敏感保护（T3/T5/T7/T8）**：全局 `std::sync::RwLock<()>` 作排空栅栏（普通 I/O 持读锁，`checkpoint`/`restore` 持写锁）；写句柄携带 `mount_gen`，`restore` 递增 `mount_gen` 使旧句柄返回 `-ESTALE`；单一 `security.rs`（~80 行）统一守卫 CAS 入库、`restore` 保留与 `fork` 跳过；支持 `--filter-profile build-bypass` 与轻量 `epoch gc`。

### 5.3 13 天单人逐日推进排期（`2026-11-28` ~ `2026-12-11`）

| 日期 | 阶段 | 核心交付目标与当日必跑验证 | 预计累计 Rust LOC |
| :--- | :--- | :--- | :--- |
| **Day 1 (`11-28`)** | 重启收口 | 完成 v1 归档与本指南（已完成）；搭建 v2 最小 Cargo Workspace（`epoch-core`/`epoch-fuse`/`epoch-cli` 骨架 + 5 张核心 SQLite 表 + `cas.rs` 移植） | ~450 |
| **Day 2 (`11-29`)** | 极简 FUSE | 实现最小 Pass-Through `EpochFuseFs`（`FOPEN_DIRECT_IO` 分流、`InodeTable`、`RwLock` 栅栏、`mount_gen`、标脏防抖）并跑通 `git`/`cargo`/`pytest` 冒烟 | ~1,100 |
| **Day 3 (`11-30`)** | 版本快照闭环 | 完成 `SnapshotWorker`（150ms 防抖微纪元 + `.git/*.lock` 避让）+ `epoch checkpoint` / `history` / `diff` | ~1,600 |
| **Day 4 (`12-01`)** | 恢复与派生 | 完成 `epoch restore`（`mount_gen` `-ESTALE` 隔离 + 敏感文件保留）、`epoch fork`（多分支独立挂载）与基础恢复单测 | ~2,050 |
| **Day 5 (`12-02`)** | 归因与并发 | 移植 `epoch run` 管道同步根锚点 + `/proc` 缓存回溯（6 要素入库 `audit_events` + `epoch audit --export`）；完成并发冲突策略（`audited-lww` + `strict-cas`/`shadow-diverge`） | ~2,550 |
| **Day 6 (`12-03`)** | 读集/知识/安全 | 实现 `ReadSet`（缓存整文件哈希）、`KnowledgeArtifact`（同事务 `VALID->STALE` 失效）与 `security.rs` 敏感策略全链路打通 | ~2,950 |
| **Day 7 (`12-04`)** | P1 与联调 | 实现 `--filter-profile build-bypass` 与 `epoch gc`；编写并跑通 **`S1~S4` 端到端集成测试**（含真实 `codex-cli` 会话） | ~3,250 |
| **Day 8 (`12-05`)** | 故障与并发压测 | 全量验证 `FI-01~07`（`EPOCH_FAULT_POINT` + `SIGKILL` 崩溃恢复 + 用户临时文件 100% 存活）与 `C1~C5` 并发测试；修复全部稳定性缺陷 | ~3,350 |
| **Day 9 (`12-06`)** | **核心代码冻结** | **冻结全部 Rust 代码与 CLI 参数签名**；在真实负载上试跑 6 维评测脚本并校准数据导出格式 | ~3,400（冻结） |
| **Day 10 (`12-07`)** | 正式评测 1 | 正式运行 **D1**（兼容性与安全）、**D2**（`attribution_ground_truth.py` 双组打分）、**D3**（对比 `bare_ext4.py` $\ge 3$ 轮性能基准） | — |
| **Day 11 (`12-08`)** | 正式评测 2 | 正式运行 **D4**（存储写放大/去重/`build-bypass`）、**D5**（故障恢复耗时）、**D6**（规模梯度 `1k/10k/50k`）；生成全部对比图表与汇总表 | — |
| **Day 12 (`12-09`)** | GitLab 切分与报告 | 按第 6 章蓝图在赛事官方 GitLab 完成双人分模块提交梳理；撰写技术设计与量化评测总报告（`docs/DESIGN_AND_EVAL.md`） | — |
| **Day 13 (`12-10 ~ 11`)** | 演练与封板提交 | 录制高清演示视频（`S1~S4` + 崩溃恢复 + 知识失效）；核对双人答辩分工表；验证一键复现脚本并完成最终提交 | — |

> **硬止损开关（`12-05` 晚生效）**：若 Day 8 结束时并发或崩溃恢复仍有尾部缺陷，**立即砍掉 `epoch gc` 与任何可视化 `viewer/`**，确保 Day 9（`12-06`）准时冻结 `P0` 主链路，绝不挤占 `12-07 ~ 12-08` 两天实测窗口。

---

## 6. 赛事 GitLab 双人提交切分与答辩分工蓝图

> **运作原则**：开发期由单人一气呵成写完并跑通全部验证（彻底消除并行协作扯皮），再借助**极薄共享接缝（~180 行）**，在最终向赛事 GitLab 推送时切分为模块归属清晰、互不耦合的双人提交历史，确保答辩时两位成员各自都能讲透所负责的子系统。

### 6.1 双人子系统解耦与极薄接缝（Thin Seam）

```mermaid
flowchart LR
    subgraph PartA["成员 A 子系统: VFS 拦截与版本存储引擎 (~62%)"]
        FUSE["crates/epoch-fuse: 极简透传 VFS 与防抖快照"]
        CAS["crates/epoch-core/cas.rs: BLAKE3 + Zstd 原子 CAS"]
        WAL["crates/epoch-core/wal_store.rs: 纪元树与事务边界"]
        RF["crates/epoch-core/restore_fork.rs + recovery.rs + fault_point.rs"]
        CLIA["crates/epoch-cli: mount / checkpoint / restore / fork / gc"]
    end

    subgraph Seam["极薄共享接缝 (~180 行)"]
        DB["meta.sqlite (5张核心表) + types.rs"]
        HOOK["VfsEventSink / TxInvalidator 两处轻量回调"]
    end

    subgraph PartB["成员 B 子系统: 归因溯源、知识绑定与评测体系 (~38%)"]
        ATTR["crates/epoch-core/attribution.rs: /proc 祖先链与 6 要素"]
        RK["crates/epoch-core/readset.rs + knowledge.rs: 读集与同事务失效"]
        SEC["crates/epoch-core/security.rs: 敏感文件拦截规则"]
        CLIB["crates/epoch-cli: run / history / diff / audit / knowledge"]
        EVAL["scripts/ 与 benches/: 6 维评测、真值打分与绘图"]
    end

    FUSE -->|"回调写入读/写事件"| HOOK
    WAL -->|"COMMIT 前同步调用失效"| HOOK
    HOOK --> DB
    PartA --> Seam
    PartB --> Seam
```

**极薄接缝构成（共约 180 行，零 Trait 税）**：
1. **`schema.sql`（5 张表，约 75 行）**：`meta_kv`、`epochs`、`tree_entries`、`audit_events`、`read_set_entries` + `knowledge_artifacts`/`knowledge_deps`。
2. **`types.rs`（约 100 行）**：`EpochId`、`BlobHash`、`PrincipalCtx`、`AuditEvent`、`ReadEvent`、`SensitiveVerdict`、`EpochError`。
3. **两处轻量函数指针/闭包边界**：
   - `WalStore::commit_epoch(..., on_before_commit)` 在 SQLite `COMMIT` 前同步调用 Part B 的 `knowledge::invalidate_in_tx(&tx, epoch_id, &changed_paths)`；
   - `EpochFuseFs` 在 `open/read/write/rename/unlink` 回调 Part B 的 `attribution::resolve(pid, uid)` 与 `readset::record_read(...)`。

### 6.2 赛事 GitLab 分波次提交规划（Commit Ownership Plan）

在 `12-09` 向赛事官方 GitLab 仓库推送时，按以下 4 个波次切分提交，使 GitLab 贡献统计与模块归属一目了然：

| 提交波次 | 提交账号归属 | 涵盖文件清单 | 标准 Commit Message 示例 |
| :--- | :--- | :--- | :--- |
| **Wave 1：骨架与接缝** | 成员 A 主建，成员 B 合入 | `Cargo.toml`、`crates/epoch-core/src/{lib.rs, schema.sql, types.rs}`、`crates/epoch-cli/src/{main.rs, cli_args.rs}` | `chore: bootstrap v2 workspace and SQLite/types seam` |
| **Wave 2A：存储与 VFS 引擎** | **成员 A (`@TlTlsky`)** | `crates/epoch-core/src/{cas.rs, wal_store.rs, snapshot.rs, recovery.rs, restore_fork.rs, fault_point.rs}`、`crates/epoch-fuse/src/*`、`crates/epoch-cli/src/cmd_{mount,checkpoint,restore,fork,gc}.rs` | `feat(vfs-storage): implement passthrough FUSE, BLAKE3 CAS, WAL snapshots, restore/fork & crash recovery` |
| **Wave 2B：归因、知识、安全与评测** | **成员 B (`@lmz-666-lmz`)** | `crates/epoch-core/src/{attribution.rs, readset.rs, knowledge.rs, security.rs}`、`crates/epoch-cli/src/cmd_{run,history,diff,audit,knowledge}.rs`、`scripts/*`、`benches/*` | `feat(attribution-eval): implement epoch run /proc lineage, ReadSet/Knowledge invalidation, security filter & 6D benchmarks` |
| **Wave 3：联调测试与总报告** | 双方各提交对应测试与报告章节 | `tests/e2e_s1_s4.rs`、`docs/DESIGN_AND_EVAL.md`、`README.md` | `docs(eval): add S1-S4 end-to-end verification and 6D benchmark report` |

### 6.3 答辩分工与现场问答自检清单（Defense Ownership Checklist）

| 答辩角色 | 主责讲透的技术模块 | 现场高频必答问题自检清单 |
| :--- | :--- | :--- |
| **成员 A（`@TlTlsky`）** | 系统底座、FUSE 透传、版本存储与崩溃恢复 | 1. **为何选 `fuser` Close-to-Open Pass-Through 而非 OverlayFS / `inotify`？**（答出 WSL2 普通用户 `/dev/fuse` 实测可达性、`O_RDONLY`/`O_WRONLY` `FOPEN_DIRECT_IO` 与 `O_RDWR` 页缓存分流取舍，以及消除异步 `inval_inode` 竞态的工程原因）<br>2. **如何与 Git 原子工作流安全共存？**（答出 `150ms` 防抖后台 `SnapshotWorker` + `.git/*.lock` 避让延迟提交 + `restore` 默认不碰 `.git/` + `git fsck --full --strict` 全绿实测）<br>3. **并发 `C1~C5` 与崩溃恢复 `RPO=0` 如何保证？**（答出全局 `RwLock` 排空栅栏、`mount_gen` `-ESTALE` 旧句柄隔离、两阶段 `cas/staging` 原子重命名、SQLite `WAL + synchronous=FULL`、`EPOCH_FAULT_POINT` 实测结果）<br>4. **`restore`、`fork` 与 `--filter-profile build-bypass` 收益**（说明存储放大对比数据） |
| **成员 B（`@lmz-666-lmz`）** | 进程归因、读集知识失效、安全防护与 6 维评测 | 1. **无 `root`/`CAP_BPF` 下如何实现高精度跨工具链归因？**（答出 `epoch run` 管道同步父子进程消除竞态获取 `(pid, starttime_ticks)` 根锚点 + `/proc/<pid>/stat` 祖先链回溯抗 PID 复用 + 诚实将短命未锚定窗口计入 `UNKNOWN_SESSION`）<br>2. **6 要素审计结构与盲测打分逻辑**（解释 `attribution_ground_truth.py` 的 1-to-1 窗口配对、One-vs-Rest `Macro-FPR` 与不剔除 `UNKNOWN_SESSION` 的 `FNR` 计算口径）<br>3. **`ReadSet` 与 `KnowledgeArtifact` 因果失效机制**（答出 `open` 不锁死哈希、`read` 按实返版本入账、`COMMIT` 前同事务同步更新 `VALID -> STALE`、事务回滚保持 `VALID` 的精确性）<br>4. **敏感文件 4 项硬规则与 6 维对比评测结论**（结合对比 `bare_ext4` 的性能开销、写放大与去重比真实曲线汇报） |
