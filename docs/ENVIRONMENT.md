# EpochFS 环境与依赖确认报告

> **确认日期**：2026-12-10（代码定稿复核）  
> **基准分支**：`feat/v2-restart`  
> **对应基线**：`Cargo.lock`（共锁定 81 个 package，含 5 个工作区 crate：`epochfs-core`、`epochfs-linux`、`epochfs-cli`、`epochfs-mcp`、`epochfs-win`，以及 76 个外部依赖）及 [方案规划书.md](方案规划书.md) §3.2、§6.1.2、§8.2、§8.3.1、§9.2

> **2026-12-30 补充**：第 1–5 节是上述日期在 WSL2 上的实测记录，没有在当前代码上重新采集。自动测试（`.github/workflows/ci.yml`）使用 `ubuntu-24.04` 与固定的 Rust `1.100.1`；从 Ubuntu 25.04 起 AppArmor 限制 `fusermount3` 的挂载位置，本项目未在其上验证。macOS 不能构建 `epochfs-core`（缺少 `O_NOATIME`）。

---

## 1. 宿主平台与底层存储边界

| 检查项 | 实测结果 | 约束与说明 |
| :--- | :--- | :--- |
| **操作系统与架构** | `Linux x86_64`（Ubuntu 22.04.5 LTS） | 必须为 Linux `x86_64` |
| **WSL2 内核** | `6.18.33.2-microsoft-standard-WSL2`（`wsl2=true`） | 信息采集项（`INFO`） |
| **仓库路径文件系统** | `stat -f -c %T` = `ext2/ext3`（Linux 原生 `ext4`） | 严禁位于 `/mnt/<letter>/`、`9p`、`v9fs`、`drvfs` |
| **外置状态目录** | `${XDG_STATE_HOME:-$HOME/.local/state}/epochfs`（`/home/titi/.local/state/epochfs`） | 原生 `ext4`；构建模式自动创建并设置权限 `0700`，`--check-only` 仅只读检查、不创建/修改目录 |
| **`kernel.yama.ptrace_scope`** | `1` | 信息采集项（`INFO`） |

---

## 2. 系统依赖确认表

以下结果由 [scripts/build.sh](../scripts/build.sh) 自动探测并输出至 `target/env_manifest.json`：

| 组件 | 是否必需 | 实测版本 / 状态 | 状态 | 用途与说明 |
| :--- | :--- | :--- | :--- | :--- |
| **`/dev/fuse`** | **必需** | `crw-rw-rw- root:root`（当前用户可读写） | `PASS` | 用户态 FUSE 内核设备节点 |
| **`fusermount3`** | **必需** | `fusermount3 version: 3.10.5`（`/usr/bin/fusermount3`） | `PASS` | 非特权挂载/卸载外部工具（`GPL-2.0`，仅子进程调用，不链接代码） |
| **`rustc` / `cargo`** | **必需**（`rustc >= 1.85`） | `rustc 1.100.0 (0ef1bc386 2026-11-09)` / `cargo 1.100.0 (3acc79c0c 2026-11-05)` | `PASS` | 支持 Rust `edition = "2024"` 与 Cargo `resolver = "3"`（位于 `~/.cargo/bin`） |
| **`cc` / `gcc`** | **必需** | `cc (Ubuntu 11.4.0-1ubuntu1~22.04.3) 11.4.0` | `PASS` | 编译 `rusqlite`（`bundled` / `libsqlite3-sys`）内置 SQLite3 C 源码必需 |
| **`git`** | **必需**（`>= 2.30`） | `git version 2.34.1` | `PASS` | 版本管理与 `git_bridge` / 共存测试 |
| **`python3`** | **必需**（`>= 3.10`） | `Python 3.10.12`（`/usr/bin/python3`） | `PASS` | 生成 `env_manifest.json` 及运行评测/统计脚本 |
| **`pytest`** | 可选（缺失仅 `WARN`） | `pytest 9.2.0`（位于 `~/.local/bin/pytest` 等） | `PASS` | 仅用于后续 Python 评测辅助测试 |
| **`systemd-run --user`** | 可选（缺失仅 `WARN`） | `usable`（`systemd-run --user --scope true` 成功） | `PASS` | 可选 L3 cgroup v2 scope 启动路径；不可用时退回独立视图 + `subreaper` |
| **`zig` / `cargo-zigbuild`** | 可选（仅 `epochfs-win` 交叉编译需要） | `zig 0.17.1` / `cargo-zigbuild 0.24.1`（`x86_64-pc-windows-gnu`） | `PASS` | 用户态无 `sudo` 交叉编译 Windows 11 适配层并经 WSL2 Interop 运行 NTFS 原生测试 |
| **`pkg-config` / `libfuse3-dev`** | **不需要** | `absent` / `absent` | `INFO` | 无需安装（见第 5 节说明） |

---

## 3. Rust Crate 依赖确认表（`Cargo.lock` 对照 §8.3.1）

下表依据 [Cargo.toml](../Cargo.toml)、[Cargo.lock](../Cargo.lock) 及 `cargo metadata --locked --offline` 实测提取，并与 [方案规划书.md](方案规划书.md) §8.3.1 逐项交叉核对：

| Crate 名称 | `Cargo.lock` 锁定版本 | SPDX 许可证 | §8.3.1 规划口径 | 漂移与核对说明 |
| :--- | :--- | :--- | :--- | :--- |
| **`fuser`** | `0.18.0` | `MIT` | `0.18.x`（`MIT`，禁用 `libfuse`） | **一致**；`default-features = false`。0.15 只能单线程处理请求，2026-12 升级到 0.18 |
| **`rusqlite`** | `0.43.0` | `MIT` | `0.43.x`（`MIT`，`bundled`） | **一致**；已从镜像源解析 `0.43.0`（非旧缓存 `0.32.1`），启用 `bundled` 特性 |
| **`libsqlite3-sys`** | `0.40.0` | `MIT` | （随 `rusqlite` 内置 SQLite Public Domain） | `rusqlite 0.43.0` 传递依赖，内置 SQLite C 源码由 `cc` 编译 |
| **`blake3`** | `1.8.8` | `CC0-1.0 OR Apache-2.0 OR Apache-2.0 WITH LLVM-exception` | `1.5.x` / `1.8.x`（`CC0-1.0 OR Apache-2.0`） | **版本一致，许可证字段补充**：`1.8.8` 元数据附带 `OR Apache-2.0 WITH LLVM-exception` 宽松选项 |
| **`crc32c`** | `0.6.9` | `MIT OR Apache-2.0` | §8.3.1 表格未单列（§5.6/§9.1 指定用于 `wal.log` 校验） | **增补记录**：用于 `wal_meta.rs` CRC32C 帧校验 |
| **`clap`** | `4.6.10` | `MIT OR Apache-2.0` | `4.6.x`（`MIT OR Apache-2.0`） | **一致**（`features = ["derive"]`） |
| **`tokio`** | 未引入（`0` 异步运行时开销） | — | `1.4x.x`（`MIT`，规划用于 `epochfs-mcp`） | **精简优化**：`epochfs-mcp` 采用标准库同步 `std::io` 实现完整 Stdio JSON-RPC 2.0 服务（14 项工具），省去异步运行时依赖 |
| **`serde`** | `1.0.229` | `MIT OR Apache-2.0` | `1.0.x`（`MIT OR Apache-2.0`） | **一致**（`features = ["derive"]`） |
| **`serde_json`** | `1.0.154` | `MIT OR Apache-2.0` | `1.0.x`（`MIT OR Apache-2.0`） | **一致** |
| **`nix`** | `0.29.0` | `MIT` | `0.29.x+`（`MIT`） | **一致**（`features = ["process", "fs", "signal", "mount"]`） |
| **`libc`** | `0.2.191` | `MIT OR Apache-2.0` | `0.2.x`（`MIT OR Apache-2.0`） | **一致** |
| **`windows-sys`** | `0.61.2` | `MIT OR Apache-2.0` | §8.3.1 可选 Windows 11 适配依赖 | **仅 `cfg(windows)` 启用**：隔离于 `epochfs-win`（Win32 Job Object / ToolHelp / FileSystem FFI），不影响 Linux 主编译 |
| **`thiserror`** | `2.0.21` | `MIT OR Apache-2.0` | §8.3.1 未单列（核心错误类型基础库） | **增补记录**：`epochfs-core` / `epochfs-win` 错误枚举定义 |
| **`anyhow`** | `1.0.105` | `MIT OR Apache-2.0` | §8.3.1 未单列（CLI 错误传播基础库） | **增补记录**：`epochfs-cli` / `epochfs-win` 入口错误处理 |
| **`tempfile`** | `3.27.0` | `MIT OR Apache-2.0` | §8.3.1 未单列（仅 `dev-dependencies` 测试） | **增补记录**：各 Crate 单元测试临时目录隔离 |

> 全部工作区 Rust 依赖均为宽松开源许可证（`MIT`、`Apache-2.0`、`CC0-1.0`、`Apache-2.0 WITH LLVM-exception`）与 Public Domain（内置 SQLite），无 GPL 传染冲突；外部工具 `fusermount3`（`GPL-2.0`）仅作为独立系统子进程调用，未进行静态或动态链接。
>
> **代码定稿编译状态说明**：全工作区 5 个 Crate（`epochfs-core`、`epochfs-linux`、`epochfs-cli`、`epochfs-mcp`、`epochfs-win`）在 Linux 宿主 `cargo clippy --workspace --all-targets --locked -- -D warnings` 下为 **0 warnings**，且 `x86_64-pc-windows-gnu` 交叉编译（`cargo zigbuild`）为 **0 compiler warnings**。`scripts/eval_lib.py` 的 `env_manifest.json` 采集通过 `git status --porcelain=v1 -z -uall` 仅过滤当前正在写入的 `eval/raw_results/<run_id>/` 目录本身，对任何其他受控/未跟踪改动如实标记 `git_dirty: true` 并输出 `git_dirty_paths`，同时累积跨阶段启动快照 `stage_snapshots` 与 `provenance_consistent` 校验标记。

---

## 4. Python 运行时依赖说明

- **核心约束**：评测与统计脚本（如 `scripts/calc_stats.py`、`scripts/bench_*.py`）**仅使用 Python 3 标准库**（`Python 3.10.12`，如 `json`、`csv`、`math`、`statistics`、`subprocess`、`pathlib` 等），**不需要 `pip` 或任何第三方 Python 包**（本机亦未安装 `python3 -m pip`）。
- **`pytest`**：仅用于评测套件相关的测试脚本执行（当前环境已就绪 `pytest 9.2.0`）；若在无 `pytest` 的机器上运行 `scripts/build.sh`，仅输出 `WARN`，不阻塞构建。

---

## 5. 明确不需要的组件与系统能力

| 排除项 | 当前环境状态 | 不需要的原因 |
| :--- | :--- | :--- |
| **`pkg-config`** | 未安装（`absent`） | `Cargo.toml` 中 `fuser` 配置为 `default-features = false`，不触发 `libfuse3` C 库 pkg-config 探测 |
| **`libfuse3-dev`** | 未安装（`absent`） | 纯 Rust `fuser`（`abi-7-31`）直接编解码 `/dev/fuse` 二进制帧并调用系统 `/usr/bin/fusermount3`，零 C 头文件或动态库依赖 |
| **`user_allow_other`**（`/etc/fuse.conf`） | 未修改系统配置 | 所有受控工作区及多智能体视图均在同一普通用户 UID 下挂载和访问，无需 `allow_other` 与 `sudo` |
| **`CAP_BPF` / eBPF** | 内核 `unprivileged_bpf_disabled=2`，无特权返回 `EPERM` | EpochFS 采用非特权 FUSE 同步拦截 + 独立挂载视图 / cgroup scope / `/proc` 归因，不依赖内核 eBPF |
| **内核 `FUSE_PASSTHROUGH`** | 无 `CAP_SYS_ADMIN` 调用 `FUSE_DEV_IOC_BACKING_OPEN` 返回 `EPERM` | 一方面非特权下不可用，另一方面透传会绕过用户态对受控文件的同步读写捕获与 ReadSet 绑定 |

---

## 6. 复现与构建命令

### 6.1 完整预检与 Release 构建（推荐标准入口）

```bash
export PATH="$HOME/.cargo/bin:$PATH"
bash scripts/build.sh
```

说明：
- `scripts/build.sh` 本身会在脚本内部将 `$HOME/.cargo/bin` 前置到 `PATH`；显式 `export` 方便后续直接运行 `cargo` 与 `target/release/epochfs`。
- 默认执行全量环境预检、生成 `target/env_manifest.json`，随后执行 `cargo build --workspace --release --locked` 并编译静态测试工具 `target/bin/static_patcher`（来自 `fixtures/static_patcher.c`），产出：
  - `target/release/epochfs`
  - `target/release/epochfs-mcp`
  - `target/bin/static_patcher`

### 6.2 常用子模式与负向验证

```bash
# 仅执行只读环境预检（不触发 cargo 编译、不创建/修改状态目录、默认不写 manifest）
bash scripts/build.sh --check-only

# 仅预检并显式输出 JSON manifest
bash scripts/build.sh --check-only --manifest target/env_manifest.json

# Debug 模式构建
bash scripts/build.sh --debug

# 校验额外目录（示例：验证 /mnt/c 被准确拒绝，退出码为 1）
bash scripts/build.sh --check-only --path /mnt/c
```

`--check-only` 语义说明：
- **状态目录无副作用**：不会创建或 `chmod` `${XDG_STATE_HOME:-$HOME/.local/state}/epochfs`。若目录已存在且权限为 `0700` 则为 `PASS`，权限非 `0700` 则为 `WARN`（提示构建模式会自动设为 `0700`）；若目录不存在，则检查最近已存在祖先目录是否为 `ext4` 上的可写目录，满足即 `PASS`（`creatable; not created in --check-only`），否则 `FAIL`。
- **Manifest 按需写入**：仅在显式传入 `--manifest <file>` 时写入 JSON manifest；未传时仅打印 `manifest not written (--check-only; pass --manifest to write)`。非 `--check-only` 的完整构建模式保持自动创建 `0700` 状态目录并写入 `target/env_manifest.json`。

### 6.3 mount / history / stats 基本用法（无特权初始化、拦截挂载、实时查询与卸载）

```bash
mkdir -p ~/ws_lower ~/ws
epochfs init --lower ~/ws_lower
epochfs mount --lower ~/ws_lower --mountpoint ~/ws --coalesce-ms 200 --ready-file /tmp/epochfs.ready &
./target/bin/static_patcher ~/ws/patched.txt "payload" --chunks 4 --fsync
epochfs history --lower ~/ws_lower --limit 20
epochfs stats --lower ~/ws_lower --json
epochfs status --lower ~/ws_lower --json
epochfs unmount --mountpoint ~/ws
```

说明：
- **状态目录互斥锁**：`epochfs mount` 在整个挂载生命周期内对 `<state_dir>/lock` 持有排他非阻塞 `flock`；同一工作区的第二次 `mount` 会在建立 FUSE 会话前立即返回冲突错误。在 Windows 端（`epochfs-win`），`epochfs-core::wal_meta::acquire_commit_lock` 通过标准库 `File::lock()`（Win32 `LockFileEx`）锁定 `<state_dir>/wal/commit.lock` 保障多线程与跨进程 WAL 提交互斥。
- **只读状态查询**：`epochfs status` 仅执行只读检查（`Journal::inspect`），不获取状态目录锁，不截断或重放 WAL，也不创建或修改目录/文件权限，并输出 `locked`、`unmaterialized_txs`、`tail` 与 `wal_file_len` 等字段。

- **离线命令会先对齐受控目录**：没有挂载时执行 `restore`、`rollback` 或 `conflicts resolve`，会先做一次与挂载相同的恢复，把未记录的改动写入历史，再替换文件。
- **离线 `checkpoint create` 也先对齐**：没有挂载时的改动先写入历史，再进检查点。如果守护进程曾被强杀，未提交的内容会按崩溃恢复规则回滚；这时命令会失败，不建检查点，并给出回滚的文件数和副本位置（`lost+found`）。核对文件后重新执行即可。
- **守护进程已退出的挂载点无法识别分支**：工作区有派生分支时，对这种挂载点执行以单个分支为目标的命令，要加 `--branch`，否则报错。
- **修复损坏的日志**：挂载报 `WAL corrupt at offset …` 时，先卸载所有分支，再运行 `epochfs fsck --lower ~/ws_lower`（不带 `--check-only`）。原日志备份在 `<state_dir>/recovery/wal-backup-<时间戳>/`，不会自动清理。

运行测试的要求：
- 使用普通用户，`umask 022`，`/dev/fuse` 可读写，已安装 `fuse3`；`known_defects` 中有 1 项需要 `node`。
- FUSE 不可用时，多数集成测试会直接返回并算作通过；用 `-- --show-output` 检查输出里有没有 `unavailable`。
- `scripts/test_all.sh` 请带 `--output-dir <目录>`，否则会覆盖仓库里归档的评测证据。

### 6.4 全量回归、评测复现与端到端验收一键命令

```bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
bash scripts/build.sh --release
bash scripts/test_all.sh --full --output-dir /tmp/epochfs-regression
bash scripts/demo_e2e.sh --agent replay
bash scripts/eval_all.sh --run-id full_eval_run
bash scripts/build_win.sh --check --test --demo
```
