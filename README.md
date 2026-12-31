# EpochFS（proj62：面向智能体的版本化工作区）

- **竞赛赛道**：2026 年全国大学生计算机系统能力大赛 · 操作系统设计赛（华北区域赛 / 功能挑战赛道）
- **选题编号与名称**：`proj62` — 面向智能体的版本化工作区
- **参赛单位与队伍**：燕山大学 ｜ 队伍 ID：`T2026102169913319` ｜ 队名：`Agent不许下班` ｜ 成员：吴昊天、李明哲

> **赛题背景与题目内容**：编码智能体在工作区中会在短时间内执行大量文件读取、创建、覆盖、删除以及 Shell、Git、编译器、包管理器和子智能体调用。当开发者与多个智能体共享同一工作区时，现有文件系统与 Git 难以回答“某次修改来自谁、通过什么工具完成、智能体读取并依赖了哪个文件版本、自动修改失败后如何恢复、并发写冲突如何处理并保留过程”。本项目围绕 `proj62` 要求的 **8 项核心任务**（真实工作区工具链透明兼容、多主体与工具链操作归因、自动版本与时间旅行、共享访问与并发一致性、崩溃恢复与数据完整性、ReadSet 读取依赖追踪与派生知识失效、与 Git 正交共存、量化评测与安全隐私合规）设计与实现用户态版本化文件系统 **EpochFS**。

---

## 项目文档与成果演示视频

### 1. 成果演示视频（百度网盘）

- **分享文件**：`Agent不许下班 视频-面向智能体的版本化工作区`
- **百度网盘链接**：[https://pan.baidu.com/s/1m3gvCYfeCDrQ_6Ac11gQlg?pwd=mvd7](https://pan.baidu.com/s/1m3gvCYfeCDrQ_6Ac11gQlg?pwd=mvd7)
- **提取码**：`mvd7`
- **演示内容**：系统讲解并实机演示赛题背景与内核拦截选型、纯 Rust FUSE 免特权挂载与多视图破解共享守护进程 PID 归因、静态编译程序穿透、双智能体会话 ReadSet 依赖绑定与过期交接包拒收、写句柄暂存折叠与时间旅行分支派生、五类共享并发一致性与 `SIGKILL` 强杀崩溃恢复、Git 正交共存与敏感凭据脱敏、16 项 MCP 协作工具接入、Windows 11 NTFS 跨平台验证及三组基线量化评测复现。

### 2. 项目文档导航

| 文档路径 | 内容说明 |
| :--- | :--- |
| **[EpochFS-比赛文档.pdf](EpochFS-比赛文档.pdf)** | **正式比赛技术文档（主文档，23 页）**：包含目标描述、赛题分析与相关资料调研、系统框架设计、开发计划、比赛重要进展、系统测试情况、主要问题与解决方法、分工和协作、仓库目录与文件描述、比赛收获及开源合规声明 |
| **[docs/方案规划书.md](docs/方案规划书.md)** | 系统架构设计方案与 E1–E6 量化评测规划书 |
| **[docs/ENVIRONMENT.md](docs/ENVIRONMENT.md)** | Linux / WSL2 运行环境约束、零特权依赖基线与构建预检说明 |
| **[docs/WINDOWS.md](docs/WINDOWS.md)** | Windows 11 平台适配层（`epochfs-win`）、NTFS 语义映射与 Job Object 归因说明 |
| **[docs/mcp_config.example.json](docs/mcp_config.example.json)** | 主流编码智能体客户端 MCP 服务接入配置样例 |
| **[eval/reports/full_eval_run/summary.md](eval/reports/full_eval_run/summary.md)** | 六维自动化评测统计汇总报告（含归因准确率、性能 95% 置信区间、存储去重与规模扩展性） |

---

## 核心特性概览

当开发者终端、多个编码智能体会话以及 `git`、`cargo`、`rustc`、`pytest` 等工具同时读写同一目录时，EpochFS 通过纯 Rust 用户态 FUSE 拦截层与内容寻址存储（BLAKE3 CAS + CRC32C WAL/SQLite），在不修改开发工具链的前提下提供以下能力：

- **工作区透明拦截与多视图强归因**：普通用户零 `sudo` 挂载，覆盖动态/静态编译程序及 Shell 嵌套子进程；针对共享同一后台守护进程 PID 的多会话（如 Antigravity `language_server`、Cursor、Windsurf、VS Code 等），支持 `epochfs view create` 独立挂载视图实现内核级 L3 会话区分，同时支持 `epochfs run` 结合 `cgroup v2 scope` / `subreaper` 自动识别主流编码智能体与子进程工具链。
- **零配置自动发现与会话筛选**：在挂载目录（含独立视图子目录）或受控 `lower` 目录内执行 `status`/`history`/`diff`/`checkpoint`/`restore`/`fsck`/`mcp` 等命令时，自动定位对应工作区（挂载目录内同时定位活跃分支；支持 `EPOCHFS_MOUNT`、`EPOCHFS_STATE_DIR`、`EPOCHFS_WORKSPACE`、`EPOCHFS_LOWER` 或显式参数覆盖），但当前目录不会将记录隐式筛选为该视图的会话。`ReadSet` 与 `Claim` 可显式指定 `--session`/`session` 或使用 `EPOCHFS_SESSION`（两者都没有时 `ReadSet` 会列出所有会话，登记 `Claim` 则需补充会话；`EPOCHFS_ACTOR` 可补充默认主体），按会话查询 `History` 请显式传入 `--session`/`session`。
- **崩溃恢复与损坏修复**：挂载时先对齐受控目录与已提交历史；没有挂载期间的改动会在下次挂载、离线恢复或离线建检查点前以 `unknown:offline` 记入历史，不会被后续恢复悄悄撤销。干净卸载后的首次挂载会校验整份 `wal.log`，发现中段损坏即拒绝挂载并指出偏移；`epochfs fsck` 在 `meta.db` 完整时用它重建日志（原文件先备份），不完整时拒绝并列出缺口。
- **日志回收（磁盘格式 v3，需手动启用）**：默认格式的 `wal.log` 只增不减。卸载后运行 `epochfs migrate` 转为 v3：日志分段，配合含全部历史的压缩快照自动截断，崩溃后重开的耗时不随历史增长，大于 64 MiB 的文件也能恢复。迁移不改工作文件，并保留备份；`epochfs migrate --to-v2` 无损转回（已有合并、分块大文件或超过 16 MiB 的记录时不能），`--restore-backup --yes` 退回备份但丢失迁移后的历史。旧版程序不能写入 v3 工作区。详见 `docs/format-v3.md`。
- **高频自动版本与时间旅行**：句柄生命周期 `staging` 隔离暂存、默认 200ms 突发写折叠、同会话 `O_APPEND` 追加保留、命名检查点（`checkpoint`）、差异对比（`diff`）、可审计回滚（`restore`/`rollback`）及写时派生隔离分支（`fork`）。
- **并发控制与只读安全自检**：支持 `sidecar`（保留 `.epochfs-conflict.<session>.<ts>` 旁路副本）与 `reject`（`EAGAIN`）两种冲突策略；通过 `EPOCHFS_FAILPOINT` 与 `SIGKILL` 验证 `RPO = 0`，`epochfs fsck --check-only` 通过临时内存/只读 `MetaDb` 视图检查未重放的已提交 WAL 事务，保证检测过程对磁盘 `meta.db` 零副作用。
- **ReadSet 因果绑定与通用 MCP 协作**：精确记录文件读取版本并在保留的 `O_RDONLY` FD 发生 `A -> B -> A` 跨会话变更后支持重绑定，底层文件内容变更时在同事务将关联 `Claim` 标记为 `Stale` 并拒绝过期交接包（`handoff verify` 返回码 `3`）；内建兼容 `2024-11-05` 至 `2025-11-25` 的 Stdio MCP Server（16 项协作工具）与 `epochfs agent config` 一键配置生成器（支持 13 类客户端）。
- **Git 共存与隐私脱敏**：`.git/**` 划为保护透传域（豁免旁路冲突文件与 `restore` 覆写），内建 6 类线性密钥扫描脱敏规则（`openai`、`github`、`aws`、`google`、`bearer`、`private_key`）与默认敏感路径拦截规则。

---

## 环境要求与编译构建

### 1. 运行环境

- **主平台**：Linux x86_64 / WSL2 Ubuntu 22.04+（受控工作区与状态目录 `$XDG_STATE_HOME/epochfs` **必须位于 Linux 原生 `ext4` 文件系统**，严禁放在 `/mnt/<drive>` 等 `9p`/`drvfs` 跨界目录上，脚本会在启动前自动检测拦截）。
- **免特权运行**：基于 `fuser` 纯 Rust 协议栈直接调用 `/dev/fuse` 与系统 `fusermount3`，**无需 `sudo` 权限，也无需安装 `libfuse3-dev` 或 `pkg-config`**。
- **工具链**：Rust 工具链位于 `~/.cargo/bin`（编译前确保已加入 `PATH`）、`gcc`（用于静态二进制测试夹具）、`python3`（3.10+）、`git`。

### 2. 编译步骤

```bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"

# 检查环境并执行 Release 编译（生成 target/release/epochfs、epochfs-mcp 与静态测试工具）
bash scripts/build.sh --release

# 仅执行环境预检
bash scripts/build.sh --check-only
```

---

## 快速上手与常用命令

### 1. 初始化、挂载与主体归因

```bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"

# 初始化受控工作区并挂载主视图（默认开启 200ms 突发写折叠与 sidecar 冲突保护）
epochfs init --lower ~/ws_lower --name demo
epochfs mount --lower ~/ws_lower --mountpoint ~/ws --coalesce-ms 200 --branch main --conflict-mode sidecar &

# 为共享守护进程的多个智能体会话创建独立 L3 挂载视图
epochfs view create --workspace demo --actor agent:antigravity --session agy-s1 --dir ~/ws_agy_a
epochfs view create --workspace demo --actor agent:antigravity --session agy-s2 --dir ~/ws_agy_b
epochfs view list --workspace demo --json

# 启动独立命令行智能体或工具链（省略 --actor/--session 时自动从命令推断主体并生成会话 ID）
epochfs run -- claude -p "fix unit tests"
epochfs run --actor agent:codex --session task-1 -- cargo test --manifest-path ~/ws/Cargo.toml
```

### 2. 版本历史、检查点恢复与分支派生

在已挂载工作区目录内运行以下命令时可省略定位参数（也可显式指定 `--mount` / `--workspace` / `--lower` / `--state-dir`）：

```bash
# 查看 6 要素审计历史、工作区状态与统计信息
epochfs history --limit 20
epochfs stats --json
epochfs status --json

# 创建检查点、对比差异、安全回滚或派生隔离分支
epochfs checkpoint create cp-init --note "baseline"
epochfs diff @cp:cp-init
epochfs restore cp-init            # 若存在活跃写句柄可按需加 --force；内容缺失或中途失败时整次回滚，不留半成品
epochfs fork cp-init --name branch-a
epochfs mount --workspace demo --branch branch-a --mountpoint ~/ws_branch_a &
epochfs diff --workspace demo main@head branch-a@head
```

合并分支需要 v3 工作区。目标分支要么完全不变，要么完整合并：

```bash
epochfs migrate --workspace demo                       # 需先卸载；v3 与迁移的说明见 docs/format-v3.md
epochfs merge branch-a --into main --dry-run           # 只检查，列出冲突和提醒
epochfs merge branch-a --into main --test "cargo test" # 在合并结果的私有副本里测试，通过才提交
```

退出码：0 完成，1 运行出错，2 用法错误，3 冲突，4 测试失败，5 拒绝，6 目标繁忙。冲突用 `--resolve <路径>=source|target|base|file:<本地文件>` 处理，详见 `docs/merge.md`。

### 3. 并发冲突处理与崩溃恢复 (`fsck`)

```bash
# 查看或解决并发写冲突（支持 prev / curr / base 等保留策略）
epochfs conflicts list --status open --json
epochfs conflicts resolve @seq:42 --keep prev --json

# 校验 WAL / SQLite / CAS 一致性（--check-only 严格只读，卸载态默认清理 staging 并自愈）
# 卸载态下受控目录与历史不一致时 ok=false、退出码非 0；挂载中只给 warning
epochfs fsck --workspace demo --check-only --verify-content --json
epochfs fsck --workspace demo --json
```

### 4. ReadSet 绑定、派生结论失效与任务交接 (`handoff`)

```bash
epochfs readset show --mount ~/ws_agy_a --session agy-s1 --json
epochfs claim add --mount ~/ws_agy_a --session agy-s1 --actor agent:antigravity \
  --kind TestResult --summary "unit tests pass" --json
epochfs claim verify --workspace demo --session agy-s1 --json

epochfs handoff export --workspace demo --session agy-s1 --out /tmp/handoff.json --json
epochfs handoff verify --workspace demo /tmp/handoff.json --json
```

- `handoff verify` 默认按当前挂载的分支校验；定位不到挂载点时才用交接包自带的分支，也可用 `--branch` 指定。写错分支名会报错。
- 依赖文件被改动后又改回原内容（A→B→A），结论和旧交接包仍判为过期，并注明内容已改回；重新登记后才有效。

### 5. 全主流智能体配置生成与 16 项 MCP 协作工具

- **一键生成客户端配置与项目工作流说明**：支持 `claude-code`、`cursor`、`windsurf`、`antigravity`、`gemini-cli`、`cline`、`roo`、`codex`、`opencode`、`vscode`、`zed`、`continue`、`agents-md` 共 13 种目标（完整示例见 [mcp_config.example.json](docs/mcp_config.example.json)）：

```bash
epochfs agent list
epochfs agent config claude-code --out .mcp.json
epochfs agent config codex --out .codex/config.toml
epochfs agent config antigravity --out ~/.gemini/antigravity/mcp_config.json
epochfs agent config agents-md --out AGENTS.md
```

- **Stdio MCP Server (`epochfs mcp` / `epochfs-mcp`)**：支持无参自动发现启动或按 `--workspace`/`--mount` 绑定启动，暴露 **16 个带权限注解的协作工具**：
  - 只读状态与历史：`workspace_status`、`workspace_history`、`workspace_stats`、`workspace_branches`、`workspace_diff`
  - 检查点与并发冲突：`workspace_checkpoint`、`conflicts_list`、`conflicts_resolve`
  - 分支合并（仅 v3 工作区）：`merge_preview`、`merge_apply`；后者必须带前者给出的 `plan_token`，预览后任一分支有变化就拒绝。测试命令只能在启动时用 `epochfs mcp --merge-test "<命令>"` 指定，设置后合并前必定运行
  - 读依赖、结论与交接：`workspace_readset`、`claim_register`、`claim_list`、`claim_check`、`handoff_export`、`handoff_verify`
  - 会话绑定与筛选：无参启动仅定位工作区（及挂载分支），不隐式筛选当前视图会话；`workspace_readset`、`claim_register`、`handoff_export` 支持显式 `session` 或 `EPOCHFS_SESSION`（均未提供时 `workspace_readset` 列出所有会话，后两者返回 `-32602`），按会话筛选 `workspace_history` 与 `claim_list` 需显式传入 `session`
  - 协议兼容：按握手协商的 `protocolVersion`（`2024-11-05` / `2025-03-26` / `2025-06-18` / `2025-11-25`）处理；JSON-RPC 批量请求（数组）仅在协商到 `2025-03-26` 时接受并按序返回响应数组（纯通知批次不应答、空数组返回 `-32600`），其余版本遵循各自规范拒绝批处理；`2025-06-18` 起附带 `structuredContent`

---

## 仓库目录结构

```text
.
├── EpochFS-比赛文档.pdf        # 比赛正式技术文档（赛题分析、架构设计、测试数据、问题排查与分工总结）
├── Cargo.toml                  # Cargo Workspace（core / linux / cli / mcp / win）
├── crates/
│   ├── epochfs-core/           # 平台无关核心：CAS、CRC32C WAL + SQLite、写折叠、并发、恢复、ReadSet、安全与 GC
│   ├── epochfs-linux/          # Linux 适配层：纯 Rust fuser 挂载、多视图管理、/proc 与 cgroup 归因探针
│   ├── epochfs-cli/            # epochfs 命令行入口、受控启动器与多智能体配置生成器 (`cmd_agent`)
│   ├── epochfs-mcp/            # 面向编码智能体的 Stdio MCP 服务端（16 项工具，兼容 2024-11-05 ~ 2025-11-25）
│   └── epochfs-win/            # Windows 平台适配原型（路径规范化、Job Object 归因、进程内 NTFS 调度器）
├── fixtures/
│   ├── static_patcher.c        # 静态链接 C 测试工具（验证无 LD_PRELOAD 盲区）
│   └── agent_bugfix_repo/      # 含 Rust/Python 预设缺陷的智能体端到端测试夹具
├── scripts/
│   ├── build.sh                # 环境预检与 Release 构建
│   ├── test_all.sh             # 全量单测、POSIX/Git 共存、5 类并发与 5 点故障注入回归
│   ├── demo_e2e.sh             # 端到端双智能体协作、ReadSet 失效与回滚演示（支持 replay / live / codex）
│   ├── eval_all.sh             # E2 归因 / E3 性能 / E4 存储 / E6 扩展性全流程评测入口
│   ├── bench_*.py              # 各类自动化基准采样脚本与 calc_stats.py 统计汇总
│   └── build_win.sh            # Windows 交叉编译与 WSL2 NTFS 互操作测试脚本
├── .github/workflows/ci.yml    # 自动测试：fmt、clippy、Rust（含真实 FUSE 挂载）、Python
├── AGENTS.md                   # 多 agent 协作规则与工程红线
├── docs/
│   ├── 方案规划书.md           # 详细系统设计与评测方案文档
│   ├── ENVIRONMENT.md          # 环境约束与基线工具链说明
│   ├── WINDOWS.md              # Windows 平台适配与实测边界说明
│   └── mcp_config.example.json # 主流编码智能体 MCP 配置样例
└── eval/                       # 自动化测试与基准原始数据及汇总报告
```

---

## 自动化测试与评测复现

在干净的 Linux / WSL2 原生 `ext4` 环境下可执行以下命令一键复现全套测试与评测：

```bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"

# 1. 全量回归测试（单测 + POSIX/静态二进制/Git 共存 + 5 场景并发 + FI-1~FI-5 故障注入）
bash scripts/test_all.sh --full --output-dir /tmp/epochfs-regression

# 2. 端到端双会话修复、ReadSet 失效与时间旅行演示
bash scripts/demo_e2e.sh --agent replay --evidence-out eval/raw_results/e2e_verification

# 3. 完整评测流水线（E2 归因 + E3 三组性能对比 + E4 存储去重 + E6 规模扩展性）
bash scripts/eval_all.sh --run-id full_eval_run

# 4. Windows 交叉编译与 NTFS 进程内调度测试（可选）
bash scripts/build_win.sh --check --test --demo
```

### 验证与基准数据摘要

> 本节的归因、性能与 Windows 数字，以及下面的 E3 表格，均来自比赛定稿时的归档评测（`eval/raw_results/`），**测的是旧提交，不代表当前代码，待重测**。

- **当前代码的测试**：Rust 测试 765 项、Python 单元测试 66 项全部通过，另有 3 项长时或手动运行的测试标为 `#[ignore]`（2026-12-30，Linux 容器、ext4、普通用户、真实 FUSE 挂载；其中 cgroup 归因 1 项因容器没有 `systemd --user` 未实际执行）。随机操作对照测试 `model_ops` 与崩溃矩阵 `scripts/crash_matrix.sh`（SIGKILL、模拟断电）的用法见各文件开头。
- **当前代码与 `6987b08` 的对比（云端 4 核容器、ext4，只能看同机倍率；正式数字待在 WSL2 重测）**：派生 2 万文件的分支 p50 548 → 约 280 ms（首次约 430 ms）；写 200 MB 文件时同视图 `stat` 的 p99 174 → 1.4 ms；两个分支同时挂载且日志较长时，`write`+`fsync` p50 6.8 → 2.2 ms；v3 在 1 万次和 10 万次编辑后被强杀，重新挂载 p50 都约 27 ms。变慢的部分见下文“请求线程数”。
- **基础测试与兼容性（归档，提交 `8b7c4e6`）**：当时全量回归实测 **Rust 测试 391 项 + Python 单元测试 25 项全部通过**，POSIX 语义、静态编译程序拦截、Git（`commit`/`switch`/`reset`/`rebase` + `git fsck --full --strict`）、5 场景并发矩阵与 5 项崩溃故障注入全部验证通过（详见 [compat_report.json](eval/raw_results/regression_full/compat_report.json)）。
- **多主体归因与 ReadSet（E2，`full_eval_run`）**：独立视图多主体混测 900 次读写零漏报（FNR 0.00%）、会话级（Session）归因准确率 100.00%（900/900），其中 720 次文件变更事件的主体、会话与工具级（Tool）归因准确率均达 100.00%（720/720；180 次纯读取按会话去重记入 `ReadSet`，两表无权合并全操作口径为 80.00%）；ReadSet 因果失效实验组检出 `15/15`，元数据对照组零误报 `15/15`。
- **跨平台扩展（Windows）**：已完成 `x86_64-pc-windows-gnu` 交叉编译，并在 Windows 11 真实 NTFS 目录通过了进程内调度器（`WinFsDispatcher`）与 Job Object 进程归因测试（25 项测试及演示校验通过，结果归档于 [eval/raw_results/windows_ntfs/](eval/raw_results/windows_ntfs/)）；注：因宿主机未安装管理员权限的 WinFsp 内核驱动，未执行盘符挂载实测。

**E3 性能对比摘要（vs `bare_ext4`，剔除预热轮次；归档数据，基于旧提交，待重测）**：

| 测试负载 | `bare_ext4` 均值 | 纯透传 FUSE 均值 | `EpochFS` 默认模式均值 | 相对 `bare_ext4` 倍率 |
| :--- | :--- | :--- | :--- | :--- |
| `E3 / MA-1 (git_commit_ms)` | 12.99 ms | 762.17 ms | 825.98 ms | 63.56x |
| `E3 / MA-1 (git_diff_ms)` | 3.56 ms | 205.91 ms | 269.85 ms | 75.88x |
| `E3 / MA-1 (git_status_ms)` | 11.73 ms | 1005.76 ms | 3203.25 ms | 273.10x |
| `E3 / MA-1 (total_ms)` | 28.28 ms | 1973.85 ms | 4299.08 ms | 152.02x |
| `E3 / MA-2 (cargo_cold_s)` | 0.41 s | 1.14 s | 1.40 s | 3.42x |
| `E3 / MA-2 (cargo_incremental_s)` | 0.26 s | 1.14 s | 1.26 s | 4.81x |
| `E3 / MA-2 (pytest_s)` | 0.13 s | 0.17 s | 0.19 s | 1.47x |
| `E3 / MA-2 (total_s)` | 0.81 s | 2.46 s | 2.86 s | 3.55x |
| `E3 / MA-3 (rounds_per_s)` | 1662.19 rounds/s | 378.65 rounds/s | 72.15 rounds/s | 0.04x |
| `E3 / MA-3 (total_s)` | 0.18 s | 0.79 s | 4.17 s | 22.86x |
| `E3 / MB-1 (read_latency_ms)` | 10.69 ms | 56.37 ms | 91.58 ms | 8.57x |
| `E3 / MB-1 (read_throughput)` | 11986.94 MB/s | 2284.65 MB/s | 1401.85 MB/s | 0.12x |
| `E3 / MB-1 (write_latency_ms)` | 49.58 ms | 103.79 ms | 248.24 ms | 5.01x |
| `E3 / MB-1 (write_throughput)` | 2592.32 MB/s | 1259.72 MB/s | 529.90 MB/s | 0.20x |
| `E3 / MB-2 (ops_per_sec)` | 15436.89 ops/s | 3668.67 ops/s | 499.37 ops/s | 0.03x |
| `E3 / MB-2 (p50_ms)` | 0.29 ms | 1.30 ms | 9.80 ms | 34.09x |
| `E3 / MB-2 (p95_ms)` | 0.50 ms | 1.73 ms | 12.05 ms | 23.91x |
| `E3 / MB-2 (total_ms)` | 327.11 ms | 1363.63 ms | 10016.40 ms | 30.62x |
| `E3 / MB-3 (total_ms)` | 9.04 ms | 853.25 ms | 2953.17 ms | 326.51x |

> E4 典型构建/改写负载下突发写折叠比 `1.17x`（其余工作负载详见 [eval/reports/full_eval_run/summary.md](eval/reports/full_eval_run/summary.md)）。完整原始 CSV/JSONL、统计置信区间及环境指纹清单保存在 [eval/raw_results/](eval/raw_results/) 与 [eval/reports/full_eval_run/summary.md](eval/reports/full_eval_run/summary.md)。

---

## 已知范围与限制说明

- **挂载点外路径**：`/tmp`、`~/.cargo/registry` 等受控目录外部路径不纳入拦截与版本追踪范围。
- **共享可写内存映射 (`mmap(MAP_SHARED)`)**：内核异步脏页回写阶段难以准确溯源写入 PID，系统在 `flush`/`release` 边界捕获落盘结果并回退使用打开句柄关联的身份上下文。
- **共享挂载点下的多会话复用进程**：当同一后台守护进程在完全相同的挂载目录上并发运行多个未加隔离的会话时，若未通过 `epochfs view create` 创建独立视图或显式使用 `epochfs run`，系统将诚实归因至进程/工具层级或标记为 `UNKNOWN_SESSION`，不伪造会话标识。
- **大于 64 MiB 的文件**：v3 工作区分块保存内容，可以恢复。默认的 v2 工作区只记录哈希，不保存内容：这类文件的内容被改动后不能恢复到旧内容，`restore` 会整次拒绝并点名（可用 `--paths` 恢复其余文件）；崩溃时若有未提交的写入，恢复会保留磁盘现状、记入历史并在挂载时提示。
- **提交失败后的停写**：日志提交失败（如磁盘写满）后，挂载转为只读：改动返回 `EROFS`，读取照常。卸载时进程以非零状态退出，下次挂载对齐到已提交历史，未提交的文件内容移入 `lost+found`。
- **挂载耗时随日志和文件数增长**：干净卸载后的挂载要校验整份日志并检查每个受管文件，云端 4 核容器热缓存实测约 0.42 ms/MB 日志加 1.2 ms/千文件。
- **请求线程数**：每个挂载视图默认有 4 个线程。平时只有一个线程接请求，所以单个进程连续操作小文件与单线程时一样快；多个程序同时访问，或某个请求处理较久而后面有请求在排队时，才启用其余线程，因此保存一个大文件不会卡住同视图的其他操作。同时保存 4 个以上大文件时仍会等待，可用环境变量 `EPOCHFS_FUSE_THREADS`（范围 1–64）调高后重新挂载。未设置该变量时，也兼容旧脚本的 `EPOCHFS_FUSE_WORKERS`（1–32）。
- **属性缓存默认关闭**：`mount --attr-ttl-ms 100` 能让 `git status` 快约 6 倍，但有程序正在读同一文件时，`stat` 偶尔短暂返回旧的文件大小（云端约 39 万次出现 8 次），直接改 `lower` 目录的结果也会晚到最多一个缓存时长。
- **一边改名保存一边读取**：另一个程序正用“写临时文件再改名”的方式反复保存时，`open`/`stat` 偶尔返回 `ESTALE`（云端极端压力下约 0.15%），重试即可。
- **v3 保存大文件时的小文件延迟**：反复保存 200 MB 文件期间，其他小文件写入的 p99 约 85 ms，v2 约 40 ms，原因没有查清。
- **网页工作台的访问限制**：`epochfs ui` 只接受 `localhost`、回环地址、本机实际地址和 `--host` 指定的名称。绑定 `0.0.0.0` 后若用机器名访问，需改用 IP 或以 `--host <机器名>` 启动。
- **网页合并的测试命令**：只能用 `epochfs ui --merge-test "<命令>"` 指定，不能在网页里填写，并且只允许在回环地址上使用。测试会以当前用户的权限运行源分支的代码，不是沙箱。
- **WSL2 虚拟磁盘边界**：崩溃恢复严格针对用户态进程 `SIGKILL` 与异常退出场景；物理整机掉电的持久化仍受限于宿主机 Hyper-V 虚拟块设备缓存语义。

## AI 辅助工具使用说明

本项目总体架构、核心状态机（CAS/WAL 持久化、多视图归因、并发控制、崩溃恢复与 ReadSet 核验）及评测方案设计均由参赛队员主导完成。开发过程中主要使用 Google Antigravity 与 Codex 作为辅助智能体，用于技术资料检索、部分样板代码补全、项目测试（单元测试与边缘回归用例构建）及文档文字校对，所有合入代码与测试结果均经队员人工审查与实机复核（同时二者亦作为本赛题被接入和评测的目标智能体客户端）。

## License

本项目代码采用 `MIT OR Apache-2.0` 双重开源许可证，详见 [LICENSE-MIT](LICENSE-MIT) 与 [LICENSE-APACHE](LICENSE-APACHE)。
