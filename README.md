# EpochFS

面向编码智能体共享工作区的用户态版本化与操作归因文件系统。

当开发者终端、多个编码智能体会话以及 `git`、`cargo`、`rustc`、`pytest` 等底层工具同时读写同一份代码目录时，传统 Git 只能记录人工提交节点，既无法分辨频繁自动修改的归属，也很难避免智能体复用已经过期的内容结论。EpochFS 通过纯 Rust 用户态 FUSE 拦截层与内容寻址存储（CAS + WAL），在不修改现有开发工具链的前提下，提供操作级主体归因、自动版本快照、检查点时间旅行、并发冲突控制、崩溃自愈及读依赖（ReadSet）因果失效能力。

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

## 快速上手与核心功能

### 1. 初始化、挂载与多视图归因

针对长驻智能体服务（例如共享同一后台语言服务进程的多会话），EpochFS 支持为不同会话创建隔离挂载视图（`view create`），从而在内核请求层面实现强可信（L3）会话区分；对于独立 CLI 工具或子智能体，也可通过 `epochfs run` 结合 `cgroup v2 scope` 与 `PR_SET_CHILD_SUBREAPER` 追踪完整子进程树：

```bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"

# 初始化受控工作区并挂载主视图（默认开启 200ms 突发写折叠与 sidecar 冲突保护）
epochfs init --lower ~/ws_lower --name demo
epochfs mount --lower ~/ws_lower --mountpoint ~/ws --coalesce-ms 200 --branch main --conflict-mode sidecar &

# 为不同智能体会话创建独立 L3 挂载视图
epochfs view create --workspace demo --actor agent:antigravity --session agy-s1 --dir ~/ws_agy_a
epochfs view create --workspace demo --actor agent:antigravity --session agy-s2 --dir ~/ws_agy_b
epochfs view list --workspace demo --json

# 使用受控启动器运行独立工具链（支持 cgroup L3 与 --no-cgroup subreaper L2 降级）
epochfs run --actor agent:codex --session task-1 -- cargo test --manifest-path ~/ws/Cargo.toml
```

### 2. 版本历史、检查点恢复与分支派生

```bash
# 查看 6 要素审计历史与实时统计
epochfs history --mount ~/ws --limit 20
epochfs stats --workspace demo --json
epochfs status --mount ~/ws --json

# 创建检查点、对比差异、安全回滚或派生隔离分支
epochfs checkpoint create --mount ~/ws cp-init --note "baseline"
epochfs diff --mount ~/ws @cp:cp-init
epochfs restore --mount ~/ws cp-init            # 若存在活跃写句柄可按需加 --force
epochfs fork --mount ~/ws cp-init --name branch-a
epochfs mount --workspace demo --branch branch-a --mountpoint ~/ws_branch_a &
epochfs diff --workspace demo main@head branch-a@head
```

### 3. 并发冲突处理与崩溃恢复 (`fsck`)

```bash
# 查看或解决并发写冲突（支持 prev / curr / base 等保留策略）
epochfs conflicts list --mount ~/ws --status open --json
epochfs conflicts resolve --mount ~/ws @seq:42 --keep prev --json

# 校验 WAL / SQLite / CAS 一致性（卸载态可离线修复并清理 cas/staging，保留用户临时文件）
epochfs fsck --workspace demo --json
epochfs fsck --lower ~/ws_lower --check-only --verify-content
```

### 4. ReadSet 绑定、派生结论失效与任务交接 (`handoff`)

当智能体读取文件后登记测试结论或风险分析（`claim add`），EpochFS 将其绑定至对应文件内容 BLAKE3 摘要；底层内容一旦被其他会话改写，同一 SQLite 事务内会立即将该结论置为 `STALE`，并拒绝过期的交接包（退出码 `3`）：

```bash
epochfs readset show --mount ~/ws_agy_a --session agy-s1 --json
epochfs claim add --mount ~/ws_agy_a --session agy-s1 --actor agent:antigravity \
  --kind TestResult --summary "unit tests pass" --json
epochfs claim verify --workspace demo --session agy-s1 --json

epochfs handoff export --workspace demo --session agy-s1 --out /tmp/handoff.json --json
epochfs handoff verify --workspace demo /tmp/handoff.json --json
```

### 5. Git 共存、安全脱敏、GC 与全主流智能体 MCP 接入

- `.git/**` 目录划入保护透传域，保留排他锁与只读权限，默认 `restore` 不覆盖 `.git/`；检测到 `.git/*.lock` 活动时主动退避并拦截并发恢复。
- 默认排除 `.env*`、`*.pem`、`*.key`、`*credentials*`、`id_rsa*` 等敏感路径明文进入 CAS 与 ReadSet，支持 `.epochfsignore` 中的 `secret:` 规则与 `purge` 物理擦除。
- **零配置发现与通用智能体兼容**：在挂载目录（含独立视图子目录）或受控仓库内执行 `epochfs status`/`history`/`diff`/`mcp`（或设置 `EPOCHFS_MOUNT`/`EPOCHFS_STATE_DIR`/`EPOCHFS_WORKSPACE`/`EPOCHFS_LOWER`）可自动定位工作区（挂载目录内同时定位活跃分支），但当前目录不会将记录隐式筛选为该视图的会话。`ReadSet` 与 `Claim` 可显式指定 `--session`/`session` 或使用 `EPOCHFS_SESSION`（两者都没有时 `ReadSet` 会列出所有会话，登记 `Claim` 则需补充会话；`EPOCHFS_ACTOR` 可补充默认主体），按会话查询 `History` 请显式传入 `--session`/`session`；`epochfs run -- <cmd>` 自动识别 Claude Code、Codex、Cursor、Windsurf、Gemini CLI、OpenCode、Aider、Copilot CLI、VS Code、Zed、Antigravity 等智能体身份。
- **全版本 Stdio MCP 服务与一键配置生成**：兼容 MCP `2024-11-05` 至 `2025-11-25` 协议（14 项状态/历史/统计/分支/检查点/ReadSet/Claim/Handoff/冲突协作工具与 `readOnlyHint` 权限注解），支持无参全局启动（`epochfs mcp` / `epochfs-mcp`）或按工作区绑定，并可通过 `epochfs agent list` 与 `epochfs agent config <claude-code|codex|cursor|windsurf|opencode|vscode|zed|gemini-cli|antigravity|continue|agents-md> [--out <file>]` 一键生成原生配置（示例见 [mcp_config.example.json](docs/mcp_config.example.json)）。
  - 协议兼容：按握手协商的 `protocolVersion`（`2024-11-05` / `2025-03-26` / `2025-06-18` / `2025-11-25`）处理；JSON-RPC 批量请求（数组）仅在协商到 `2025-03-26` 时接受并按序返回响应数组（纯通知批次不应答、空数组返回 `-32600`），其余版本遵循各自规范拒绝批处理；`2025-06-18` 起附带 `structuredContent`

---

## 仓库目录结构

```text
.
├── Cargo.toml                  # Cargo Workspace（core / linux / cli / mcp / win）
├── crates/
│   ├── epochfs-core/           # 平台无关核心：CAS、CRC32C WAL + SQLite、写折叠、并发、恢复、ReadSet、安全与 GC
│   ├── epochfs-linux/          # Linux 适配层：纯 Rust fuser 挂载、多视图管理、/proc 与 cgroup 归因探针
│   ├── epochfs-cli/            # epochfs 命令行入口与受控会话启动器
│   ├── epochfs-mcp/            # 面向编码智能体的 Stdio MCP 服务端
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
├── docs/
│   ├── 方案规划书.md           # 详细系统设计与评测方案文档
│   ├── ENVIRONMENT.md          # 环境约束与基线工具链说明
│   └── WINDOWS.md              # Windows 平台适配与实测边界说明
└── eval/                       # 自动化测试与基准原始数据及汇总报告
```

---

## 自动化测试与评测复现

在干净的 Linux / WSL2 原生 `ext4` 环境下可执行以下命令一键复现全套测试与评测：

```bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"

# 1. 全量回归测试（单测 + POSIX/静态二进制/Git 共存 + 5 场景并发 + FI-1~FI-5 故障注入）
bash scripts/test_all.sh --full

# 2. 端到端双会话修复、ReadSet 失效与时间旅行演示
bash scripts/demo_e2e.sh --agent replay --evidence-out eval/raw_results/e2e_verification

# 3. 完整评测流水线（E2 归因 + E3 三组性能对比 + E4 存储去重 + E6 规模扩展性）
bash scripts/eval_all.sh --run-id full_eval_run

# 4. Windows 交叉编译与 NTFS 进程内调度测试（可选）
bash scripts/build_win.sh --check --test --demo
```

### 最近一次全量验证摘要

- **基础测试与兼容性**：Rust 测试 332 项 + Python 单元测试 25 项全部通过；POSIX 语义、静态编译程序拦截、Git（`commit`/`switch`/`reset`/`rebase` + `git fsck --full --strict`）、5 场景并发矩阵与 5 项崩溃故障注入均已验证通过（详见 `eval/raw_results/regression_full/compat_report.json`）。
- **多主体归因与 ReadSet（E2）**：独立视图多主体混测下会话级（Session）准确率 100.00%、工具级（Tool）准确率 80.00%、漏报率 FNR 0.00%；ReadSet 因果失效实验组检出 `15/15`，元数据对照组零误报 `15/15`。
- **跨平台扩展（Windows）**：已完成 `x86_64-pc-windows-gnu` 交叉编译，并在 Windows 11 真实 NTFS 目录通过了进程内调度器（`WinFsDispatcher`）与 Job Object 进程归因测试（25 项测试及演示校验通过，结果归档于 `eval/raw_results/windows_ntfs/`）；注：因宿主机未安装管理员权限的 WinFsp 内核驱动，未执行盘符挂载实测。

**E3 性能对比摘要（vs `bare_ext4`，剔除预热轮次）**：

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

> E4 典型构建/改写负载下 突发写折叠比 `1.17x`（其余工作负载详见 `eval/reports/full_eval_run/summary.md`）。 完整原始 CSV/JSONL、统计置信区间及环境指纹清单保存在 `eval/raw_results/` 与 `eval/reports/full_eval_run/summary.md`。

---

## 已知范围与限制说明

- **挂载点外路径**：`/tmp`、`~/.cargo/registry` 等受控目录外部路径不纳入拦截与版本追踪范围。
- **共享可写内存映射 (`mmap(MAP_SHARED)`)**：内核异步脏页回写阶段难以准确溯源写入 PID，系统在 `flush`/`release` 边界捕获落盘结果并回退使用打开句柄关联的身份上下文。
- **共享挂载点下的多会话复用进程**：当同一后台守护进程在完全相同的挂载目录上并发运行多个未加隔离的会话时，若未通过 `epochfs view create` 创建独立视图或显式使用 `epochfs run`，系统将诚实归因至进程/工具层级或标记为 `UNKNOWN_SESSION`，不伪造会话标识。
- **WSL2 虚拟磁盘边界**：崩溃恢复严格针对用户态进程 `SIGKILL` 与异常退出场景；物理整机掉电的持久化仍受限于宿主机 Hyper-V 虚拟块设备缓存语义。

## License

本项目代码采用 `MIT OR Apache-2.0` 双重开源许可证，详见 [LICENSE-MIT](LICENSE-MIT) 与 [LICENSE-APACHE](LICENSE-APACHE)。
