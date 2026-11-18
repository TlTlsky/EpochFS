# EpochFS 分册三：读取依赖追踪、派生知识失效与安全合规详细设计

| 文档属性 | 规范取值 |
| :--- | :--- |
| **所属项目** | **EpochFS（纪元工作区）** — 面向编码智能体的版本化与可溯源工作区系统 |
| **运行标识 / 阶段** | `run-20261117-010700` / 方案规划与详细设计阶段（**纯文档交付 `eng_doc`**，本阶段不交付原型代码或实测数据） |
| **覆盖赛题范围** | 核心任务 6（读取依赖追踪与派生知识过期识别）、赛题特征 5/6/7（低额外成本、增量验证与安全合规）、端到端核心场景 `S4` |
| **范围分级定位** | `[P0]` 主体读取集与知识失效引擎、CLI 与敏感文件防泄漏保护；`[P2]` `TaskHandoffBundle`、MCP 工具契约与可观测 API 预留 |
| **主验收环境约束** | `[C-已确认约束]` 双人团队开发（2 名开发者，总周期 `2026-11-17 ~ 2026-12-11`）、Rust、Linux `x86_64`（WSL2 Ubuntu Kernel 6.18 原生 `ext4`） |
| **关联设计分册** | [README.md](../README.md)、[总体方案规划书](./00_PROPOSAL_MASTER.md)、[分册一](./01_VFS_AND_ATTRIBUTION.md)、[分册二](./02_STORAGE_VERSIONING_CONCURRENCY.md)、[分册四](./04_BENCHMARK_AND_DELIVERY_PLAN.md) |
| **关联台账条目** | `[OQ-01]`、`[HV-01]`、`[HV-02]`、`[HV-03]`、`[HV-04]` |

> **分类标签约定**：本文档严格区分 `[R-赛题硬要求]`（赛题任务与评价底线）、`[C-已确认约束]`（已锁定的平台与资源前提）、`[D-候选设计]`（需经对比论证且附带成立前提与回退条件的方案）及 `[H-待验证假设]`（需在后续编码或实测门禁中确认的假设）。

---

## 1. 读取依赖采集与 ReadSet 数据模型

### 1.1 问题定位与系统上下文 `[R][C]`

在多轮长程编码任务与多智能体协作（如 `Antigravity` 主会话与 `Codex CLI` 辅助会话共享工作区）场景中，智能体倾向于将此前阅读过的源码总结、架构风险分析或测试通过结论写入上下文记忆或外部知识缓存，并在后续轮次直接引用。一旦工作树文件被用户编辑器、另一并发智能体或 `git commit` / `git switch` / `git reset` / `git rebase` 改动，未绑定具体文件版本指纹的旧结论就会形成“过期知识幻觉”，误导后续代码修改与验证判断。

本节对应赛题任务 6，协同分册一（`crates/epoch-fuse` 挂载拦截与 `crates/epoch-ebpf` / `procfs` 主体归因通道）与分册二（`crates/epoch-core` 的 `EpochID` 纪元模型与 64 位十六进制 `BLAKE3` `BlobHash`），在**不侵入智能体模型内部提示词或推理黑盒**的前提下，从操作系统文件访问边界精确捕获每个工作主体/任务实际消费过的文件版本集合（`ReadSet`）。

### 1.2 读取捕获时机与两阶段确认机制 `[D-候选设计]`

在 Linux FUSE（`fuser`）层捕获读取事件时，单纯拦截系统调用容易遭遇“高频扫描工具打开文件但未读内容”引起的严重误捕，或“逐次 4KB `read()` 穿透用户态”导致的写库放大。以下对比两种捕获方案并给出设计选型。

#### 1.2.1 候选捕获策略横向对比

| 评估维度 | 方案 R-A：仅 `open(O_RDONLY / O_RDWR)` 即刻入库 | 方案 R-B：`open` 建立意图上下文 + 首次实际载荷 `read` 确认（**推荐方案**） |
| :--- | :--- | :--- |
| **捕获精度（抗误捕能力）** | 较低：`rg`/`git`/`cargo`/IDE 索引器常 `open` 后探测目录或只查元数据即关闭，造成大量伪依赖，放大后续知识误判 `STALE` 率 | **高**：仅当句柄产生有效字节读取（`bytes_read > 0`）才晋升为 `ReadEntry`，过滤仅打开未消费的探测行为 |
| **内核页缓存交互风险** | 无页缓存盲区（每次 `open` 均经过用户态或内核授权检查） | 需处理 FUSE 内核页缓存（`page cache`）命中时后续 `read()` 不再次进入用户态的问题 |
| **工程实现复杂度** | 极低（仅在 `FUSE::open` 钩子插桩） | 中等可控（在 `crates/epoch-fuse` 句柄表维护 `OpenReadIntent` 并在 `read`/`release` 阶段合并提交） |
| **I/O 性能与存储开销** | 极多无效 `ReadEntry` 写入 SQLite，写入放大大 | 仅在首次载荷读取时确认，后续分片在内存句柄合并后于 `flush/release` 或异步批处理落库，SQLite 写入量可控 |
| **主要风险与前提** | 严重虚胖的 `ReadSet` 会降低场景 `S4` 精确度 | 依赖对受追踪 `agent:*` 会话句柄正确配置页缓存策略，且需应对大仓构建扫描时延（归入 `[HV-03]`） |

#### 1.2.2 方案 R-B 选型细则与页缓存边界控制

选定 **方案 R-B（`open` 仅登记句柄上下文 + `read` 实际返回字节时按内容版本入账）** 作为 `[P0]` 基线实现（对齐跨模块交接契约 **`H-01`**），具体运行规则如下：

1. **阶段一：`open` 仅在内存登记句柄与主体上下文（不提前锁定哈希，不写数据库）**
   - 当 FUSE `open(ino, flags)` 收到普通受管文件请求且打开模式包含读权限（`O_RDONLY` 或 `O_RDWR`，排除纯写截断且未读场景）时，从分册一归因解析器获取当前调用链上下文 `(PrincipalID, session_id, task_id, tool_exec)`。
   - 在 FUSE 句柄表中创建内存对象 `OpenReadIntent` 绑定至文件句柄 `fh`，仅登记路径/inode 与主体上下文，**严禁在 `open` 阶段提前锁定可能随后被并发写覆写而过期的 `blob_hash` 或 `EpochID`**，此时亦**不写入 `meta.sqlite`**。
   - **页缓存穿透控制 `[D][H]`**：若调用主体识别为受追踪智能体会话（`agent:*`）或显式通过 `epoch run` 启动的分析任务，且目标文件非高频派生构建目录，FUSE 在 `open` 应答标志中不强制启用无校验跨打开缓存复用（即通过合理设置 `entry/attr TTL` 与按需控制 `FOPEN_KEEP_CACHE` 清除陈旧页缓存，而非强制所有读走高开销的 `FOPEN_DIRECT_IO`）。这样保证每次新 `open` 后的**首次载荷读取**能够进入用户态 `FUSE::read` 回调以确认 `bytes_read > 0` 并按实际返回字节核算内容版本；一旦该 `fh` 已置位 `confirmed = true` 且未发生底层版本变化，同一句柄后续的分片读取可继续利用内核页缓存加速，避免逐次系统调用穿透开销。
   - **边界诚实披露**：对于未通过 `epoch run` 注入身份且因极端情况复用内核页缓存而不经过用户态 `read()` 的场景，或在 `mmap` 共享映射场景下缺页首次进入 `read` 后由内核页缓存接管后续访存的情形，一旦首次缺页加载触发 `FUSE::read` 即登记映射访问特征；若遇未校验映射页或并发极速覆写窗口导致无法确认返回字节对应哈希，必须按阶段二规则置 `hash_verified = false`（`0`），绝不盲填推测哈希。

2. **阶段二：`read` 实际返回字节定版本确认与 `flush/release` 合并提交**
   - 当 `FUSE::read(fh, offset, size)`（或映射页读取回调）**实际向调用方返回有效字节**（`bytes_read > 0`）时，依据所返回字节所属的实际内容版本记录 `ReadEntry` 状态（而非沿用 `open` 时刻的旧状态）：
     - **已提交干净态**：若返回字节属于已提交稳定版本，记录对应的 `blob_hash`（`Some(hash)`）、`read_at_epoch = Some(epoch_id)` 与 `hash_verified = true`；
     - **未封存写突发窗口（Dirty-Burst Window）**：若文件已被修改（已能确认当前返回字节对应的 `blob_hash`），但所属自动微纪元尚处于静默合并窗等待封存、尚无对应的已提交 `EpochID`，**必须置 `read_at_epoch = NULL`（Rust `None`），严禁将新内容错误挂靠到旧的已提交 `EpochID` 上**，同时置 `hash_verified = true`；
     - **并发极端窗口或未校验映射页降级**：若因并发极速连续改写窗口或未校验映射页读取而无法确认所返回字节所属内容哈希，则置 **`hash_verified = false`（SQLite `0`，此时允许 `blob_hash = NULL`、`read_at_epoch = NULL`）**；
     - 同步更新内存中的 `OpenReadIntent`：将 `confirmed = true`，扩展字节偏移摘要 `[first_offset, max_end_offset]` 并累加 `total_bytes_read` 与 `read_calls`。
   - **批量延迟写库**：不在每次 4KB/8KB `read()` 回调中执行 SQLite 事务（防止拖慢顺序读吞吐），而是在 `flush`、`release` 关闭句柄、或距首次确认超过合并窗口（如 `500 ms`）以及显式调用 `epoch knowledge record` / `epoch checkpoint create` 前的栅栏排空点，将 `confirmed == true` 的意图汇总并按去噪键合并写入 `meta.sqlite`。
   - **回退触发条件**：若在 M1/M4 门禁 `[HV-03]` 实测中，针对 `agent:*` 会话禁用 `FOPEN_KEEP_CACHE` 导致大型 Python/Rust 项目扫描耗时退化超过预设基线（如相对于裸 `ext4` 超过可接受阈值），则自动或通过配置开关回退至“对标记为 `agent:*` 的关键工作树文本文件采用 `open(O_RDONLY|O_RDWR)` 结合文件大小阈值启发式并在实际返回字节窗口复核版本确认”，并在评测报告中如实披露对误捕率的影响。

### 1.3 去噪过滤规则与采集边界 `[R][D]`

为保证 `ReadSet` 高信噪比且严格符合需求规格 `1.3 统一声明表`，采集管道按顺序执行以下过滤与合并规则：

1. **排除非内容消费的系统调用噪声**：
   - 忽略纯属性与目录探测操作：`getattr`、`lstat`、`access`、`readdir`、`readdirplus`、`readlink`、`getxattr`、`listxattr`。
   - 忽略零字节读取（空文件或未读取即 `close` 的 `OpenReadIntent`）。
2. **工作区与路径边界过滤（对齐 `1.3 统一声明表`）**：
   - **挂载点外路径（`/tmp`、`~/.cargo`、`/usr` 等）**：属于 `Out-of-Scope`，FUSE 层不可见，不进入 `ReadSet`。
   - **`.git/` 内部元数据目录**：`git status`/`git diff` 等高频命令会遍历海量 `.git/objects/` 与 `.git/index`；为防止工作区知识库被 Git 内部二进制对象污染，默认过滤 `.git/` 目录内的内部对象读取（仅将 Git 操作作为工作树文件变更致变源在分册一与第 2 节处理）。
   - **构建派生目录（`target/`、`__pycache__/` 等）**：在 `[P0]` 全量默认模式下若智能体显式读取则记录；当启用 `[P1]` `--filter-profile build-bypass` 时，派生目录读取不写入 `ReadSet`（评测时强制同步披露）。
   - **敏感凭据文件（如 `.env`、`*.pem`、私钥）**：允许记录只读访问审计事件（见第 3 节），若进入 `ReadSet` 则严禁存储明文或无盐弱哈希，统一标记 `is_sensitive_redacted = true` 并使用带工作区密钥的摘要标记 `REDACTED_SENSITIVE:<keyed_digest>`，防止知识引用反推凭据内容。
3. **同会话内重复分片合并（Coalescing）**：
   - 合并主键（Logical Dedup Key）：`(session_id, task_id, rel_path, blob_hash)`。
   - 若同一任务在同一文件版本 `blob_hash` 保持不变期间分 100 次读取该文件（如编译器词法分析器或脚本逐行读取），数据库仅保留 **1 条 `ReadEntry`**，通过 `UPSERT` 原地累积 `byte_range_summary`（`first_offset`、`max_end_offset`、`total_bytes_read`、`read_calls`）并更新最后访问时间戳。
   - 若同一任务先后读取了同一路径的两个不同版本（如 `h1` 随后被修改为 `h2`，智能体再次读取 `h2`），因 `blob_hash` 不同，生成两条独立 `ReadEntry` 记录版本演化轨迹。
4. **`UNKNOWN_SESSION` 归属隔离**：
   - 当某进程缺少启动器会话信标且 `/proc` / eBPF 回溯无法确认归属（关联 `[HV-02]`）时，其 `principal_id` 记为 `UNKNOWN_SESSION`，`session_id` 记为 `unknown:<pid>:<start_time>`。该类读取记录仅供审计追溯，**绝不并入任何具名智能体（如 `agent:antigravity:...`）的 `ReadSet`**，同时在归因统计中单独入账。

### 1.4 `ReadSet` 与 `ReadEntry` 数据结构及 SQLite 存储模型

以下精确结构体规划于 `crates/epoch-core` 的 `knowledge::readset` 模块：

```rust
/// 文件读取字节区间摘要（用于判断部分扫描还是全文件消费）
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ByteRangeSummary {
    pub first_offset: u64,
    pub max_end_offset: u64,
    pub total_bytes_read: u64,
    pub file_size_at_read: u64,
    pub full_file_covered: bool,
    pub read_calls: u32,
}

/// 单条去噪后的读取依赖记录（对齐 H-01 时点与未封存/未核验语义）
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReadEntry {
    pub entry_id: i64,
    pub principal_id: String,       // 如 "agent:antigravity:sess-01" 或 "UNKNOWN_SESSION"
    pub session_id: String,         // 会话唯一标识
    pub task_id: String,            // 任务标识（未显式切分时默认绑定为 session_id）
    pub rel_path: String,           // 相对工作区根目录的规范化路径
    pub blob_hash: Option<String>,  // 64位十六进制 BLAKE3 或敏感文件受控标记；hash_verified == false 无法确认时可为 None
    pub read_at_epoch: Option<u64>, // 已提交 EpochID；未封存写突发窗口读取时为 None（严禁挂靠旧纪元）
    pub hash_verified: bool,        // false 表示并发极端窗口或未校验映射页无法确认内容哈希，禁用于绑定 KnowledgeArtifact
    pub byte_range_summary: ByteRangeSummary,
    pub mono_ts_ns: u64,            // 首次确认读取单调时钟（纳秒）
    pub wall_ts_ns: u64,            // 挂钟时间戳（纳秒）
    pub is_sensitive_redacted: bool,
}

/// 按会话或任务聚合的只读依赖集合
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ReadSet {
    pub principal_id: String,
    pub session_id: String,
    pub task_id: String,
    pub base_epoch: u64,
    pub latest_epoch: u64,
    pub entries: Vec<ReadEntry>,
}
```

对应的 SQLite WAL 表结构定义如下（存储于 `~/.epochfs/workspaces/<ws_uuid>/meta.sqlite`）：

```sql
CREATE TABLE IF NOT EXISTS read_set_entries (
    entry_id               INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id           TEXT NOT NULL,
    session_id             TEXT NOT NULL,
    task_id                TEXT NOT NULL,
    rel_path               TEXT NOT NULL,
    blob_hash              TEXT NULL,
    read_at_epoch          INTEGER NULL REFERENCES epochs(epoch_id),
    hash_verified          INTEGER NOT NULL DEFAULT 1 CHECK (hash_verified IN (0, 1)),
    first_offset           INTEGER NOT NULL,
    max_end_offset         INTEGER NOT NULL,
    total_bytes_read       INTEGER NOT NULL,
    file_size_at_read      INTEGER NOT NULL,
    full_file_covered      INTEGER NOT NULL CHECK (full_file_covered IN (0, 1)),
    read_calls             INTEGER NOT NULL DEFAULT 1,
    mono_ts_ns             INTEGER NOT NULL,
    wall_ts_ns             INTEGER NOT NULL,
    is_sensitive_redacted  INTEGER NOT NULL DEFAULT 0 CHECK (is_sensitive_redacted IN (0, 1)),
    CHECK (hash_verified = 0 OR blob_hash IS NOT NULL),
    UNIQUE (session_id, task_id, rel_path, blob_hash)
);

CREATE INDEX IF NOT EXISTS idx_readset_session_task
    ON read_set_entries (session_id, task_id, mono_ts_ns);

CREATE INDEX IF NOT EXISTS idx_readset_path_hash
    ON read_set_entries (rel_path, blob_hash);
```

> **未核验记录与未封存写突发窗口的知识绑定红线（`H-01` 硬约束）**：
> 1. **`hash_verified = false`（SQLite `0`）严禁绑定知识**：当并发极端窗口或未校验映射页导致无法确认所返回字节对应内容哈希时，对应 `read_set_entries` 记录仅用于操作审计与覆盖率统计，**严禁用于绑定或验证 `KnowledgeArtifact` 有效**（`epoch knowledge record --from-readset` 必须将其剔除或拒绝把未核验依赖写入 `knowledge_deps`）。
> 2. **`hash_verified = true` 但 `read_at_epoch IS NULL` 的未封存窗口前置同步封存核验**：当读取发生在文件已修改但自动微纪元尚未封存的写突发窗口时，`read_at_epoch` 保持 `NULL`（严禁错误挂靠旧的已提交 `EpochID`）；在执行 `epoch knowledge record` 绑定前，**须先触发当前挂起突发同步封存为已提交纪元，并核实目标文件在已提交纪元中仍为该 `blob_hash`**（若封存前已被再次覆写导致已提交版本不等于该 `blob_hash`，则拒绝绑定该过期瞬态读取并提示重新核验读取）。

### 1.5 `ReadSet` 捕获与去噪机制五要素契约

| 机制要素 | 契约规范说明 |
| :--- | :--- |
| **输入** | FUSE `open(ino, flags)`、`read(fh, offset, len)`、`flush`/`release` 系统调用序列；当前 `PrincipalID` / `session_id` / `task_id` 归因结果；实际返回字节所属内容 `BLAKE3` 哈希及对应工作区已提交 `EpochID`（未封存窗口可空） |
| **输出** | 落库至 `read_set_entries` 的去噪后 `ReadEntry` 记录集合；供知识记录命令提取的有序 `ReadSet` 快照 |
| **状态变化** | `open` 阶段仅在内存插入句柄与主体上下文 `OpenReadIntent`（不提前锁哈希）；`read` 实际返回有效字节时按所返回字节所属内容版本置 `confirmed = true`、记录 `blob_hash`、`read_at_epoch`（未封存写突发窗口为 `NULL`）与 `hash_verified`，关闭或排空点通过 `INSERT ... ON CONFLICT(session_id, task_id, rel_path, blob_hash) DO UPDATE` 原子合并入 SQLite WAL |
| **失败行为** | 若文件在 `open` 与 `read` 之间被并发改写，严格以 `read` 实际向调用方返回字节时所属内容版本为准（禁止沿用 `open` 旧哈希）；若遇并发极端窗口或未校验映射页无法确认内容哈希，降级置 `hash_verified = false`（仅审计不绑知识）；若 SQLite 短暂锁争用超阈值，内存缓冲区保留待落库记录并在下一排空点重试，或向上层知识捕获命令返回 `E_READSET_SYNC_RETRY` 防止遗漏最新读取 |
| **适用条件** | 适用于通过 FUSE 挂载点发起的受管普通文件读取；挂载点外系统路径与直接绕过挂载点修改 `backing/main/` 不在保障范围内；页缓存命中场景下的首次确认依赖受控缓存控制策略（关联 `[HV-03]`） |

---

## 2. 版本绑定派生知识与反向依赖失效引擎

### 2.1 `KnowledgeArtifact` 数据模型与依赖指纹绑定 `[R]`

为支持智能体沉淀可追溯的工程认知，EpochFS 在 `crates/epoch-core` 的 `knowledge::artifact` 模块中定义版本绑定的派生知识实体 `KnowledgeArtifact`，支持三类核心知识类型：

- `summary`：模块结构摘要、接口契约说明、调用流梳理；
- `risk_analysis`：安全隐患、并发竞态或回归风险分析；
- `test_verdict`：测试套件执行结论、用例覆盖情况及失败原因判读。

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KnowledgeKind {
    Summary,
    RiskAnalysis,
    TestVerdict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ArtifactStatus {
    Valid,
    Stale,
    Superseded,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArtifactDependency {
    pub rel_path: String,
    pub expected_blob_hash: String, // 知识生成时所依赖的文件版本 BLAKE3 摘要
    pub dep_role: String,           // "read_set_auto" | "explicit_attach"
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChangedDepDetail {
    pub rel_path: String,
    pub expected_blob_hash: String,
    pub actual_state: String,       // "MODIFIED:<new_hash>" | "DELETED" | "REPLACED_SENSITIVE"
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StaleReason {
    pub caused_by_epoch: u64,
    pub caused_by_principal: String,
    pub detected_mono_ts_ns: u64,
    pub changed_paths: Vec<ChangedDepDetail>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct KnowledgeArtifact {
    pub artifact_id: String,
    pub kind: KnowledgeKind,
    pub scope_label: String,
    pub title: String,
    pub body_markdown: String,
    pub author_principal: String,
    pub session_id: String,
    pub task_id: String,
    pub captured_epoch: u64,
    pub dependencies: Vec<ArtifactDependency>,
    pub dependency_set_digest: String, // 对排序后的 (rel_path, expected_blob_hash) 计算的整体 BLAKE3 指纹
    pub status: ArtifactStatus,
    pub stale_reason: Option<StaleReason>,
    pub can_fast_revalidate: bool,     // 仅作为辅助提示：当工作树回退重新匹配全部依赖哈希时置 true
    pub revalidation_count: u32,
    pub last_revalidated_epoch: Option<u64>,
    pub superseded_by: Option<String>,
    pub created_wall_ts_ns: u64,
    pub updated_wall_ts_ns: u64,
}
```

对应的 SQLite WAL 元数据表与反向依赖索引表设计如下：

```sql
CREATE TABLE IF NOT EXISTS knowledge_artifacts (
    artifact_id            TEXT PRIMARY KEY,
    kind                   TEXT NOT NULL CHECK (kind IN ('summary', 'risk_analysis', 'test_verdict')),
    scope_label            TEXT NOT NULL,
    title                  TEXT NOT NULL,
    body_markdown          TEXT NOT NULL,
    author_principal       TEXT NOT NULL,
    session_id             TEXT NOT NULL,
    task_id                TEXT NOT NULL,
    captured_epoch         INTEGER NOT NULL,
    dependency_set_digest  TEXT NOT NULL,
    status                 TEXT NOT NULL CHECK (status IN ('VALID', 'STALE', 'SUPERSEDED')),
    stale_reason_json      TEXT,
    can_fast_revalidate    INTEGER NOT NULL DEFAULT 0 CHECK (can_fast_revalidate IN (0, 1)),
    revalidation_count     INTEGER NOT NULL DEFAULT 0,
    last_revalidated_epoch INTEGER,
    superseded_by          TEXT,
    created_wall_ts_ns     INTEGER NOT NULL,
    updated_wall_ts_ns     INTEGER NOT NULL
);

-- 反向依赖表：按文件路径和期望哈希直接反查受影响知识条目
CREATE TABLE IF NOT EXISTS knowledge_deps (
    rel_path               TEXT NOT NULL,
    expected_blob_hash     TEXT NOT NULL,
    artifact_id            TEXT NOT NULL,
    dep_role               TEXT NOT NULL,
    PRIMARY KEY (rel_path, artifact_id),
    FOREIGN KEY (artifact_id) REFERENCES knowledge_artifacts(artifact_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_kdeps_path_hash
    ON knowledge_deps (rel_path, expected_blob_hash);

CREATE INDEX IF NOT EXISTS idx_kdeps_artifact
    ON knowledge_deps (artifact_id);
```

### 2.2 `ReadSet` 到反向依赖失效的数据流与生命周期

如图 1 所示，智能体的读路径与文件写路径在 `meta.sqlite` 内部通过反向依赖表 `knowledge_deps` 闭环交汇：

```mermaid
flowchart LR
    Agent["智能体会话或工具读取"] -->|FUSE open 与 read 确认| RS["SQLite: read_set_entries 事务表"]
    RS -->|抽取会话依赖快照| Rec["epoch knowledge record 命令"]
    Rec -->|写入知识正文与集合指纹| KA["SQLite: knowledge_artifacts 主表"]
    Rec -->|写入路径与期望哈希映射| KD["SQLite: knowledge_deps 反向索引"]
    Mut["工作区文件修改或 Git 变基"] -->|推进 EpochID 与新 BlobHash| Engine["反向依赖失效判定引擎"]
    Engine -->|按路径检索并核对内容哈希差异| KD
    Engine -->|原子事务标记 STALE 并记录致变信息| KA
    Query["epoch knowledge query 查询"] -->|显式分离 VALID 与 STALE 输出| KA
```

图 2 展示了单个 `KnowledgeArtifact` 从创建到过期失效、人工核验重激活或被替代的完整状态机转换：

```mermaid
stateDiagram-v2
    [*] --> VALID : epoch knowledge record 绑定 ReadSet 指纹
    VALID --> STALE : 反向依赖命中内容哈希变更或文件删除
    VALID --> SUPERSEDED : 同作用域新结论显式替代
    STALE --> STALE : 其他依赖继续变更并追加致变路径
    STALE --> VALID : 执行 revalidate 核验并更新状态
    STALE --> SUPERSEDED : 基于最新源码生成新结论替代旧条目
    SUPERSEDED --> [*]
```

### 2.3 反向依赖失效传播算法与哈希去误报机制 `[R][D]`

任何引起工作树状态改变并提交新 `EpochID` 的事务——包括普通写入（`write`/`truncate`/`create`/`unlink`/`rename`）、`epoch restore`、`epoch fork` 或开发者在工作区执行的 Git 命令（`git commit` / `git switch` / `git reset` / `git rebase`）——在提交 SQLite 纪元事务的**同一原子事务边界内**同步执行反向依赖失效检查，确保外部查询不会观测到“工作区文件内容已变化但关联知识仍短暂显示为 `VALID`”的不一致窗口。

#### 2.3.1 纯元数据变更免误报约束（Content-Hash Guard）

若文件系统仅发生以下变动之一，**不触发**关联知识失效：
- 仅修改 `mtime`/`atime`/`chmod`/`chown` 等属性而文件 `blob_hash` 保持不变；
- 某工具执行“截断后重写完全相同字节”或短写突发合并周期内“临时改动后又写回原字节内容”，在纪元提交点计算得到的 `actual_blob_hash == expected_blob_hash`。

#### 2.3.2 失效传播核心算法伪代码

```rust
/// 在 SQLite 纪元提交事务 tx 内部同步调用；与新 EpochID 写入同事务提交或同事务回滚。
fn propagate_invalidation(
    tx: &rusqlite::Transaction,
    committed_epoch: u64,
    actor_principal: &str,
    mono_ts_ns: u64,
    net_changes: &[NetFileChange], // 仅含当前工作树已提交路径变更集合
) -> Result<InvalidationReport, CoreError> {
    let mut newly_staled = Vec::new();

    for chg in net_changes {
        // 1. 过滤纯元数据操作或实际哈希未变的内容无变化事件
        if let NetState::Present(ref new_hash) = chg.new_state {
            if Some(new_hash) == chg.old_hash.as_ref() {
                continue;
            }
        }

        // 2. 通过 idx_kdeps_path_hash 检索所有依赖此 rel_path 且期望哈希与新状态不一致的条目
        let candidates = query_mismatched_deps(tx, &chg.rel_path, &chg.new_state)?;
        // SQL 等价语义:
        // SELECT kd.artifact_id, kd.expected_blob_hash, ka.status, ka.stale_reason_json
        // FROM knowledge_deps kd
        // JOIN knowledge_artifacts ka ON kd.artifact_id = ka.artifact_id
        // WHERE kd.rel_path = ?1
        //   AND ka.status IN ('VALID', 'STALE')
        //   AND (?2 IS NULL OR kd.expected_blob_hash != ?2);

        for cand in candidates {
            let detail = ChangedDepDetail {
                rel_path: chg.rel_path.clone(),
                expected_blob_hash: cand.expected_blob_hash,
                actual_state: chg.new_state.format_tag(), // 如 "MODIFIED:<hash>" 或 "DELETED"
            };

            match cand.status {
                ArtifactStatus::Valid => {
                    let reason = StaleReason {
                        caused_by_epoch: committed_epoch,
                        caused_by_principal: actor_principal.to_string(),
                        detected_mono_ts_ns: mono_ts_ns,
                        changed_paths: vec![detail],
                    };
                    mark_artifact_stale(tx, &cand.artifact_id, &reason)?;
                    newly_staled.push(cand.artifact_id);
                }
                ArtifactStatus::Stale => {
                    // 已过期的条目继续追加新致变路径并重算 fast_revalidate 标记，保留首次致变 EpochID 溯源
                    append_stale_changed_path(tx, &cand.artifact_id, detail)?;
                }
                ArtifactStatus::Superseded => {}
            }
        }
    }

    // 3. 若发生“回退操作”（如 git reset / epoch restore 使某些文件重新匹配期望哈希），
    //    更新关联 STALE 条目的 can_fast_revalidate 标志，但不自动改写 status 为 VALID（见 2.4 策略对比）
    refresh_fast_revalidate_hints(tx, net_changes)?;

    Ok(InvalidationReport { newly_staled })
}
```

#### 2.3.3 复杂度分析与五要素契约

- **时间与空间复杂度**：设单次纪元提交的净变更文件数为 $k$，反向依赖表总条目数为 $|K_{deps}|$，单文件路径平均关联处于 `VALID`/`STALE` 状态的知识条目数为 $d$。依托组合索引 `idx_kdeps_path_hash`，每次传播检查的时间复杂度为 $O\bigl(k \cdot (\log |K_{deps}| + d)\bigr)$，独立于工作区总文件数 $N$ 与总历史纪元数 $E$。空间复杂度与存活知识依赖关系数 $O(|K_{deps}|)$ 呈线性关系。*（适用前提：每个路径上的活跃知识条目 $d$ 受限于工程任务周期；长期积累历史可通过 `SUPERSEDED` 状态归档或 `[P1] epoch gc` 清理。）*
- **机制五要素总结**：
  - **输入**：提交期净文件变更集 `net_changes`（路径、前后哈希/删除状态）、当前 `committed_epoch`、`actor_principal`。
  - **输出**：更新后的 `knowledge_artifacts` 状态、`stale_reason_json` 及 `can_fast_revalidate` 提示位。
  - **状态变化**：所有依赖路径哈希不匹配的 `VALID` 条目在同事务中原子转为 `STALE`；已 `STALE` 条目追加新致变细节。
  - **失败行为**：任何 SQLite 事务错误触发整事务回滚，保证新纪元与失效状态同生共灭，不留下半更新的失效状态。
  - **适用条件**：基于工作区内容哈希的确定性变化；若外部服务、网络 API 或系统环境变量变化未反映在工作区文件内，该引擎无法自动感知（这也是下文选定保守单向失效策略的关键依据）。

### 2.4 版本回退后知识重激活策略对比 `[D-候选设计]`

当工作区此前因 `f2` 变为 `h2'` 而将结论 `KA-001` 标记为 `STALE` 后，若开发者随后执行 `git reset --hard` 或 `epoch restore` 使工作树文件重新回到 `{f1@h1, f2@h2}`，系统面临“是否自动重新激活为 `VALID`”的设计抉择。

| 评估维度 | 策略 A：保守单向失效 + 显式重验证（**推荐默认**） | 策略 B：全依赖集哈希精确匹配自动重激活 |
| :--- | :--- | :--- |
| **语义行为** | 一旦变为 `STALE`，即使所有文件回退至原哈希，状态仍维持 `STALE`，但将 `can_fast_revalidate` 设为 `true` 提示匹配；仅在显式调用 `epoch knowledge revalidate` 后恢复 `VALID` | 在每次工作区变更或查询时，校验 `STALE` 条目的全部依赖路径；若所有 `expected_blob_hash` 同时重新匹配当前工作树，自动将状态回置为 `VALID` |
| **外部环境副作用安全性** | **高**：对于 `test_verdict` 与 `risk_analysis`，源码哈希虽回退，但外部环境（本地数据库状态、系统库版本、未受管环境变量或回退期间产生的衍生文件）可能已漂移；强制人工/脚本确认防止了误信失效测试结论 | **存在隐患**：若期间宿主机状态或未受管外部依赖发生变化，自动将旧 `test_verdict` 恢复为 `VALID` 会直接制造错误信心 |
| **分支切换往返体验** | 多一步确认操作（可通过显式命令完成低成本核验） | 对 `git switch` 往返对比两个历史分支的只读 `summary` 场景完全无感 |
| **性能与实现开销** | 检查集中在变更路径本身（`O(k * log|K|)`），无需在每次变更时重扫多依赖条目其余未变更文件 | 回退单个文件时，需对该文件关联的每条 `STALE` 记录检查其**全部其余依赖**在当前工作树的哈希一致性，扫描开销随依赖扇出增大 |
| **选择结论与回退/分类触发条件** | **选定策略 A 为默认统一语义**，确保可审计性与安全底线；仅在后续迭代验证中若多分支频繁切换导致静态 `summary` 条目人工重验证成本过高时，允许通过 CLI 开关或按 `KnowledgeKind` 分级放开：对纯静态 `summary` 可支持策略 B（`--revalidate-policy summary-auto`），而 `test_verdict` 默认强制保持策略 A | — |

### 2.5 CLI 查询、重验证接口与场景 `S4` 全链路推演 `[R]`

#### 2.5.1 `epoch knowledge` 子命令集契约

1. **`epoch knowledge record`**
   - 签名：`epoch knowledge record --kind <summary|risk_analysis|test_verdict> --title <str> [--scope <str>] [--session <sid>] [--task <tid>] [--from-readset] [--dep <rel_path>...] [--body <str> | --body-file <path>]`
   - 行为：从当前工作区最新已提交 `EpochID` 锁定依赖列表（优先读取 `--session`/`--task` 对应的去噪 `ReadSet` 并叠加显式 `--dep`），计算 `dependency_set_digest` 后写入 `knowledge_artifacts` 与 `knowledge_deps`，返回新分配的 `artifact_id` 与初始状态 `VALID`。**绑定准入校验（对齐 `H-01`）**：① 严格过滤剔除 `hash_verified = false` 的未核验读取记录（严禁用于绑定或验证知识有效）；② 若 `--from-readset` 中包含 `hash_verified = true` 但 `read_at_epoch IS NULL`（处于未封存写突发窗口）的记录，绑定前必须先触发当前挂起写突发同步封存为已提交 `EpochID` 并核实目标文件在已提交纪元中仍为该 `blob_hash`，若封存前已被再次覆写则拒绝绑定过期瞬态内容。
2. **`epoch knowledge query`（防误判硬阻断接口）**
   - 签名：`epoch knowledge query [--scope <str>] [--path <rel_path>] [--kind <...>] [--only-valid | --include-stale] [--json]`
   - **阻断机制**：
     - 默认结构化返回始终携带 `"status": "VALID" | "STALE" | "SUPERSEDED"` 以及明确布尔字段 `"trustworthy_for_current_head": true | false`。
     - 凡状态为 `STALE` 的条目，**必须**置 `"trustworthy_for_current_head": false` 并在 `"stale_reason"` 中完整展示 `caused_by_epoch`、`caused_by_principal` 及逐个 `changed_paths`（期望哈希 vs 实际状态）。
     - 终端表格视图将 `VALID` 与 `STALE` 严格分栏隔离展示（`STALE` 条目显著标注 `[STALE - EXPIRED AT E#<n>]`），提供 `--only-valid` 参数供智能体仅拉取当前有效结论，阻断过期结论被当作当前精确事实采信。
3. **`epoch knowledge list`**
   - 签名：`epoch knowledge list [--status valid|stale|superseded|all] [--limit <n>] [--json]`
4. **`epoch knowledge invalidate`**
   - 签名：`epoch knowledge invalidate <artifact_id> --reason <str>`
   - 行为：支持开发者或检测脚本主动将某条目置为 `STALE`（例如感知到外部环境变量或服务配置漂移）。
5. **`epoch knowledge revalidate`**
   - 签名：`epoch knowledge revalidate <artifact_id> [--update-deps-to-head] [--note <str>]`
   - 行为模式：
     - **模式 1（原依赖匹配核验）**：不加 `--update-deps-to-head` 时，现场校验该条目全部 `dependencies` 在当前工作树中的 `BLAKE3` 哈希是否已重新精确匹配；若全部匹配，则将状态恢复为 `VALID`，`revalidation_count += 1`，`last_revalidated_epoch = current_epoch`；若仍有不匹配路径，拒绝重激活并返回错误码 `E_DEPS_HASH_MISMATCH` 与差异列表。
     - **模式 2（面向新版本核验刷新）**：传入 `--update-deps-to-head`（配合人工或智能体复核后），将依赖表中的 `expected_blob_hash` 刷新为当前工作区文件的最新有效哈希，重算 `dependency_set_digest`、`captured_epoch` 并置回 `VALID`（若依赖文件已被删除则拒绝并提示改用 `SUPERSEDED` 替代）。

#### 2.5.2 端到端核心场景 `S4` 走查推演

以下按步骤验证 **场景 S4（读取依赖绑定结论、Git 变基/切换引发自动过期与仓库完整性共存）**：

1. **前置与读取依赖捕获**：
   - `Agent-A` 启动于会话 `agent:antigravity:sess-s4`。先后读取工作树文件 `app/auth.rs`（假设内容哈希 `h1`）与 `app/session.rs`（内容哈希 `h2`）。
   - FUSE `open` + `read` 两阶段确认后，`read_set_entries` 写入两条合并记录，绑定 `read_at_epoch = E#10`。
2. **知识绑定与反向索引建立**：
   - `Agent-A` 执行 `epoch knowledge record --kind risk_analysis --scope auth --title "会话校验逻辑风险评估" --session sess-s4 --from-readset --body "..."`。
   - 系统冻结依赖 `[(app/auth.rs, h1), (app/session.rs, h2)]`，写入 `KA-101`（`status = VALID`，`captured_epoch = E#10`），反向索引 `knowledge_deps` 建立两行映射。
3. **Git 变基共存与内容实质变更**：
   - `User` 在同一挂载工作区终端运行 `git commit`、`git switch`、`git reset` 或 `git rebase`。
   - 依据分册一 `.git/*.lock` 感知机制，Git 事务正常完成；其中 `git rebase` 将 `app/session.rs` 更新为新版本（哈希变为 `h2'`），而 `app/auth.rs` 仅刷新了时间戳或内容未变（仍为 `h1`）。
   - FUSE 在工作树提交纪元 `E#15`（归因 `user:dev:tty1` + 工具 `git`）。
4. **自动过期传播与仓库自检**：
   - `propagate_invalidation` 在 `E#15` 事务内过滤掉哈希未变的 `app/auth.rs`，针对 `app/session.rs` 命中 `knowledge_deps` 中 `expected_blob_hash (h2) != actual (h2')`，立即将 `KA-101` 更新为 `STALE`，写入 `caused_by_epoch = E#15`、`caused_by_principal = user:dev:tty1`、`changed_paths = [app/session.rs: h2 -> h2']`。
   - `User` 随后运行 `git fsck --full`，全部 Git 对象、索引与引用验证通过，工作区历史与 `.git` 提交历史互不损坏。
5. **后续查询阻断与回退边界**：
   - `Agent-B` 执行 `epoch knowledge query --scope auth --json` 查询历史结论，拿到结果中 `KA-101` 明确标示 `"status": "STALE"`、`"trustworthy_for_current_head": false` 及变更原因，从而避免直接采信旧风险结论，转而重新读取 `app/session.rs@h2'` 生成新版本报告。
   - **回退边界分支**：若 `User` 执行 `git reset --hard` 使 `app/session.rs` 恢复回 `h2`，`KA-101` 仍按策略 A 保守维持 `STALE` 并附带 `can_fast_revalidate: true`；待 `Agent-B` 或用户核验无外部环境副作用后，执行 `epoch knowledge revalidate KA-101` 才将其恢复为 `VALID`。

---

## 3. 安全防泄漏、访问边界与开源合规机制

对应赛题特征 7（结果导向的安全、隐私保护与开源合规披露）与需求规格 `1.3 统一声明表`。

### 3.1 敏感凭据文件识别规则与分级判定 `[R][D]`

为防止编码智能体误读或工作区自动版本库持久化泄露项目密钥、API Token 与私钥，EpochFS 在 `crates/epoch-core` 的 `security::sensitive` 模块中设置强制性的默认敏感文件识别策略。

1. **路径与文件名模式匹配（`[P0]` 默认必选基线）**：
   - 环境变量类：`.env`、`.env.*`（显式放行 `.env.example`、`.env.sample`、`.env.template` 等无害示例模板文件，可通过工作区白名单调整）。
   - 私钥与证书类：`*.pem`、`*.key`、`*.p12`、`*.pfx`、`*.jks`、`id_rsa`、`id_rsa.*`、`id_ed25519`、`id_ed25519.*`、`id_ecdsa*`。
   - 凭证配置类：`.git-credentials`、`.netrc`、`.pypirc`、`.npmrc`、`*credentials*.json`、`*secret*.json`、`*secret*.yaml`、`*secret*.toml`。
2. **可选内容特征辅助探测（可开关增强，控制运行时开销）**：
   - 对于未匹配上述路径名且体积较小（如 `< 256 KiB`）的文本文件，支持可选开启特征头扫描（仅检查前 4 KiB 是否包含 `-----BEGIN .* PRIVATE KEY-----` 或已知高风险前缀 `AKIA[0-9A-Z]{16}`、`ghp_`、`sk-` 等）。
   - **性能与误判平衡 `[D]`**：为避免阻塞普通源码与大型构建产物的写入延迟，`[P0]` 默认仅启用高效路径/扩展名通配匹配（基于 `globset` 预编译状态机，单次判定纳秒至微秒级）；内容扫描作为可配置策略提供，并在评测中对比披露开启前后的吞吐影响。

### 3.2 敏感文件全生命周期安全保护契约（对齐 `1.3 统一声明表`）

敏感文件在采集、CAS 归档、工作区恢复（`restore`）及分支派生（`fork`）全周期中执行如图 3 所示的硬性隔离逻辑：

```mermaid
flowchart TD
    Entry["工作区操作触发文件处理"] --> Check{"判定是否匹配敏感文件规则"}
    Check -->|普通受管文件| NormFlow["执行标准版本归档与恢复流程"]
    Check -->|匹配 .env 或私钥等敏感规则| SecSplit["进入敏感文件隔离分支"]
    SecSplit --> OpType["读写与创建修改事件"]
    SecSplit --> TimeOp["执行 restore 或 fork 操作"]

    subgraph SG_RW["读写审计与 CAS 归档分支"]
        OpType --> AuditOnly["记录审计元数据并标记 REDACTED_SENSITIVE"]
        AuditOnly --> SkipCAS["严禁将明文内容写入持久 cas/blobs 历史库"]
    end

    subgraph SG_TIME["时间旅行 restore 与 fork 分支"]
        TimeOp --> IsRestore{"判定具体时间旅行命令"}
        IsRestore -->|epoch restore| KeepLocal["默认保留本地现有敏感文件不覆盖清空并打印告警提示"]
        IsRestore -->|epoch fork| SkipCopy["默认不自动复制明文凭据至新分支工作区并输出提示"]
    end
```

各环节的精确系统行为与失败保障如下：

1. **审计与禁止入 CAS 库 `[R]`**：
   - 对敏感文件的 `open`/`read`/`write`/`create`/`unlink`/`rename` 仍生成 `AttributionEvent`（完整记录主体、操作、相对路径、顺序 `lamport_seq` 与时间戳），便于审计追踪“哪个智能体在何时碰过 `.env`”。
   - **禁止明文入库**：读写操作不将敏感文件原文写入 `cas/blobs/`。对于事件前后状态中的摘要字段，**不使用普通无盐哈希**（避免针对短密钥或常见配置文件开展字典反查），而是记录受控状态标记 `REDACTED_SENSITIVE:<keyed_digest>`（基于工作区私有随机盐计算的不可逆 `keyed_blake3(ws_secret_salt, content)` 指纹），既可区分“内容是否被实质改动过”又无法逆推出明文或用于跨工作区碰撞对比。
   - **可选只读阻断模式**：支持通过配置标志开启对 `agent:*` 主体读取/修改敏感文件的硬阻断（返回 `-EACCES` 并写入安全拒绝审计事件），而允许本地 `user:*` 开发者正常读写。
2. **`epoch restore` 保护行为（严禁静默清空用户本地密钥）**：
   - 当执行 `epoch restore <target_ref>` 恢复历史工作树状态时，因为敏感文件没有明文历史快照保存在 CAS 中，若按普通文件差集逻辑“目标版本无对象则删除当前文件”，将导致灾难性的本地密钥丢失。
   - **硬性契约**：EpochFS 在 `restore` 规划阶段将所有匹配敏感规则的本地现存文件列入 `ProtectedSensitiveSet`，**默认完整保留当前本地敏感文件原样不动，绝不覆盖、绝不截断清空、绝不静默删除**，并在控制台与恢复审计记录中逐一输出明确提示信息（例如：`[PROTECTED] Kept existing local sensitive file '.env' (plaintext not stored in CAS)`）。
3. **`epoch fork` 保护行为（防止凭据向新会话/分支扩散）**：
   - 执行 `epoch fork <source_ref> --mountpoint <new_mnt_dir>` 创建隔离工作区 `backing/branches/<branch_id>/` 时，默认跳过全部敏感文件的明文拷贝，向终端打印未复制的敏感文件清单与原因警告，引导开发者在新分支按需注入脱敏测试配置。

### 3.3 旁路存储加固、边界声明与任务后按需清理 `[R]`

1. **旁路存储目录最小权限限制**：
   - `~/.epochfs/workspaces/<ws_uuid>/` 及其下属 `meta.sqlite`、`cas/blobs/`、`cas/staging/`、`backing/`、`locks/` 在创建时显式应用 POSIX 严格私有权限：目录设置为 `0700`（仅所有者可进入读写），数据与数据库文件设置为 `0600`，已发布只读 CAS 对象设置为 `0400`。
   - 守护进程启动挂载时校验目录所有者与权限掩码；若发现同组或其他用户可读（如权限宽松为 `0755`），拒绝静默放行并提示修正权限。
2. **外部边界一致性重申（对应 `1.3 统一声明表`）**：
   - 挂载点外部路径（如 `/tmp`、`~/.cargo`、`~/.config`）：明确界定为 `Out-of-Scope`，EpochFS 不安装全局内核旁路钩子或 `LD_PRELOAD` 全局注入，不介入工作区外系统目录。
   - 绕过 FUSE 挂载点直接操作 `backing/main/`：界定为 `Unsupported Usage`（违反系统使用契约）。在线运行期不承诺实时截获此类越权写操作；提供离线自检机制以在诊断时被动发现磁盘与 `meta.sqlite` 不一致并报警。
3. **任务结束后按需清理与脱敏导出规约**：
   - **审计脱敏导出**：面向竞赛答辩展示或缺陷报告分享场景，在 `epoch audit --export <jsonl_path>` 中支持脱敏导出选项（如 `--redact-paths` / `--redact-sensitive`）：将敏感文件的精确名称与宿主绝对路径用户名替换成稳定匿名占位符（如 `<SENSITIVE_FILE_1>`、`<USER_HOME>`），仅保留主体的交互角色（`user`/`agent`）、操作类型、序列关系与时间线以供第三方复核。
   - **按需会话/历史清理**：支持任务完成后按需清理指定会话的临时 `read_set_entries` 草稿，或配合 `[P1] epoch gc` 安全回收未被引用的冷 CAS 对象（**严格遵守分册二恢复铁律**：仅允许自动清理 `cas/staging/` 内部明确归属的未提交临时对象，绝不擅自删除工作区内用户或工具生成的临时文件）。

### 3.4 开源基础库依赖清单与本队原创增量边界 `[R]`

严格遵守学术与工程诚信规范，明确区分成熟开源基础原语的合规复用与本队自研的核心系统增量：

| 依赖库 / 组件 | 规划版本 | 开源许可证 | 复用的成熟能力范围 | 本队原创工程增量与实现边界（`crates/...`） |
| :--- | :--- | :--- | :--- | :--- |
| **`fuser`** | `0.15` 系列 | MIT | Linux `/dev/fuse` 协议帧编解码、挂载会话管理与 `Filesystem` Trait 回调分发 | 在 `crates/epoch-fuse` 中自主设计 Loopback-Backed 路径与 inode 映射、写突发合并、Git 锁感知协同、句柄生命周期状态机及 `open + read` 两阶段读依赖捕捉 |
| **`rusqlite`** | `0.32` 系列 | MIT | 嵌入式 SQLite 引擎及 WAL 事务读写接口（采用 `bundled` 编译避免宿主动态库差异） | 在 `crates/epoch-core` 中独立设计多版本纪元表、主体归因事件流、反向依赖失效引擎及两阶段 `restore_intent` 崩溃恢复协议 |
| **`blake3`** | `1.5` 系列 | CC0-1.0 / Apache-2.0 | 密码学内容哈希原语与并行摘要计算 | 独立设计整文件 CAS 两阶段原子暂存发布布局（`cas/staging/` -> `cas/blobs/`）、内容哈希免误报守卫及带工作区盐值的敏感文件防泄露指纹机制 |
| **`aya` / `aya-ebpf`** | `0.13` 系列 | MIT / Apache-2.0 | 纯 Rust eBPF CO-RE 程序加载框架与 RingBuf 事件通道（`[P0]` 可选增强模块） | 在 `crates/epoch-ebpf` 中自主编写 `sched_process_fork/exec/exit` 谱系追踪逻辑，以及在无 `CAP_BPF` 权限时平稳回退至启动器信标 + `procfs` 保底采集的多层归因与 `UNKNOWN_SESSION` 诚实报告框架 |
| **`zstd`** | `0.13` 系列 | BSD-3-Clause | 流式数据压缩编解码库（可选用于 CAS 对象节省磁盘空间） | 自行设计对象头格式、压缩阈值裁剪（如跳过已压缩媒体文件与小文件）及校验流程 |
| **`globset` / `regex`** | `0.4` / `1.10` | MIT / Apache-2.0 | 规则模式预编译与快速路径匹配 | 独立构建敏感文件保护规则集与 `[P1]` 高频派生目录过滤策略及其向 `restore`/`fork`/评测报告联动披露机制 |
| **`clap` / `serde` / `serde_json`** | `4.x` / `1.x` | MIT / Apache-2.0 | CLI 子命令参数解析与 JSON/JSONL 序列化 | 独立设计统一的 `epoch` CLI 命令契约、`KnowledgeArtifact`、`TaskHandoffBundle` 结构化交换格式及量化评测原始日志格式 |
| **`nix` / `libc` / `uuid`** | `0.29` / `0.2` / `1.x` | MIT / Apache-2.0 | POSIX 文件描述符、`fsync`/`renameat`、`/proc` 读与 UUID 生成基础接口 | 用于串联跨模块落盘顺序保证、权限收敛检查与会话信标生成 |

---

## 4. `[P2]` 架构扩展预留与 `[P1-Stretch]` 独立显示层例外边界

> **范围与工期声明**：
> 1. **`[P2 — 纯架构扩展设计预留]`（`2026-12-11` 前不编码）**：本节 `§4.1` `TaskHandoffBundle` 多智能体交接包、以及 `§4.2` 中的 MCP 工具封装与守护进程 Unix Domain Socket DTO 聚合服务，均仍属 **`[P2]` 纯架构扩展预留**，设计目的在于保证 `crates/epoch-core` 与 `crates/epoch-cli` 的 Trait 与数据契约具备良好演化边界，**明确不纳入 `2026-12-11` 前的编码实施承诺**，不影响 `[P0]` 基础闭环在 `M1 ~ M4` 周期内的团队主力投入。
> 2. **`[P1-Stretch]` 独立显示层冻结例外项（`viewer/`）**：与上述 `[P2]` 守护进程实时 Socket 服务严格区分，独立目录 **`viewer/`** 列为受 `M3`（`2026-12-04 24:00`）核心/CLI 功能冻结门禁管控的唯一显示层例外项（详情见 `§4.3`）。

### 4.1 多智能体受控任务交接协议（`TaskHandoffBundle`，`[P2]`）

当 `Agent-A` 在独立分支或工作区完成问题定位与初步修改后，若直接将海量对话文本塞给 `Agent-B`，极易丢失精确的文件版本基线与过期状态判断。为此在 `crates/epoch-core` 的 `knowledge::handoff` 模块预留 `TaskHandoffBundle` 契约结构体：

```rust
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FileChangeSummary {
    pub rel_path: String,
    pub base_blob_hash: Option<String>,
    pub head_blob_hash: Option<String>,
    pub had_conflict: bool,
}

/// 面向跨智能体协作的强版本绑定交接包（P2 架构预留）
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskHandoffBundle {
    pub bundle_version: String,                 // 固定协议版本号，如 "epoch.handoff.v1"
    pub bundle_id: String,
    pub workspace_id: String,
    pub source_principal: String,
    pub target_principal: Option<String>,
    pub branch_name: String,
    pub base_epoch: u64,
    pub head_epoch: u64,
    pub read_set_refs: Vec<ArtifactDependency>, // 经去噪合并的核心已读文件路径与期望哈希
    pub write_set_summary: Vec<FileChangeSummary>,
    pub valid_knowledge_ids: Vec<String>,       // 生成交接包时强制过滤，仅嵌入状态为 VALID 的条目
    pub excluded_stale_knowledge_ids: Vec<String>, // 显式附带已被剔除的 STALE 条目 ID，供接收方告警
    pub sensitive_files_omitted: Vec<String>,   // 明确声明因安全策略未附带明文的敏感路径列表
    pub next_suggested_actions: Vec<String>,
}
```

**交接安全约束**：序列化生成 `TaskHandoffBundle` 时，内核强制执行两道拦截：
1. 若原任务关联的知识条目已被反向依赖引擎标为 `STALE`，自动将其从 `valid_knowledge_ids` 剔除并记入 `excluded_stale_knowledge_ids`，阻止过期分析在多智能体流水线中链式传染；
2. 对任何匹配敏感规则的文件，仅在 `sensitive_files_omitted` 中保留提示，绝不在交接 JSON 中内嵌敏感内容或无盐特征。

### 4.2 MCP 工具封装与守护进程 Socket DTO 查询契约（`[P2]`）

1. **MCP（Model Context Protocol）工具封装预留（`[P2]`，12·11 前不编码）**：
   - 为便于支持 MCP 的智能体（如 `Antigravity`、`Codex CLI`）以标准 Tool Call 形态消费工作区历史与知识状态，在 `crates/epoch-cli` 预留只读与受控操作映射关系：
     - 只读工具（低风险，可直接授权智能体自动调用）：`epoch_history_query`、`epoch_diff_inspect`、`epoch_audit_tail`、`epoch_knowledge_query`；
     - 状态记录工具（受控写）：`epoch_checkpoint_create`、`epoch_knowledge_record`、`epoch_knowledge_revalidate`；
     - 高影响变更工具（必须挂载人工审批确认门控 Human-in-the-Loop Gate，禁止无人值守直接破坏现场）：`epoch_restore`、`epoch_fork`。
2. **守护进程 Unix Domain Socket DTO 查询服务契约（`[P2]`，12·11 前不编码）**：
   - 预留本地只读查询服务接口（绑定权限为 `0600` 的 Unix Domain Socket，绝不默认暴露未鉴权公网 TCP 端口），向未来实时面板输出以下三类聚合 DTO：
     - `TimelineViewResponse`：按 `EpochID` 倒序返回纪元流、主体分布标签及并发冲突标记；
     - `ReadWriteHeatmapDto`：按文件路径聚合不同 `PrincipalID` 的读取频次、修改次数及交叉冲突热点；
     - `KnowledgeHealthSummary`：实时统计当前工作区 `VALID`、`STALE` 与 `SUPERSEDED` 条目数，列出需优先重验证的高影响过期结论及其致变 `EpochID`。

### 4.3 `[P1-Stretch]` 独立显示层冻结例外项（`viewer/`）边界规范

为在不影响 `crates/*` 核心质量且不耦合 `[P2]` 守护进程 Socket 服务的前提下提供可选只读展示能力，独立目录 `viewer/` 按如下受控边界定义（对齐分册四排期及契约 `H-04`）：

1. **`M3`（`12-04`）核心/CLI 功能冻结与 `viewer/` 例外准入条件**：
   - **`2026-12-04 24:00`（`G3`）** 严格冻结 `crates/*` 核心系统实现与全部 CLI 接口签名；
   - 独立目录 **`viewer/`** 为唯一的显示层冻结例外项，仅当 `12-04` 满足“核心链路全通 + 六维评测与故障注入脚本已完整试跑 + 成员 B 有富余独立工时”三项门禁条件时方于 **`12-05 ~ 12-07`** 窗口启动；若 `M4` 正式评测跑分需要成员 B 工时或至 `12-07 24:00` 仍未收口，立即触发止损裁剪，绝不挤占 `M5`（`12-09 ~ 12-11`）封板期。
2. **严格消费已承诺 CLI 导出文件（禁止直连内部表与未承诺 JSON 接口）**：
   - 最小可用版 `viewer/` **仅消费 CLI 既有规格已承诺结构化输出的接口/导出文件**——即 `epoch history --json`、`epoch knowledge list` 结构化输出与 `epoch audit --export <jsonl>` 导出文件；
   - **明确禁止**：① 直接读取或耦合 `meta.sqlite` 内部私有表；② 依赖 `[P2]` 守护进程 Unix Domain Socket DTO 服务；③ 假设当前未承诺 `--json` 结构化输出的 **`epoch diff`**。

---

## 5. 跨分册衔接、实验验证路径与设计边界核查

### 5.1 赛题要求响应与跨分册接口依赖矩阵

| 赛题条目 / 场景 | 本分册交付设计落点 | 对接上游 / 下游分册接口 | 关联验证节点与假设 |
| :--- | :--- | :--- | :--- |
| **任务 6：读取依赖追踪与派生知识过期识别** | 第 1 节 `open+read` 两阶段 `ReadSet` 捕获与去噪模型；第 2 节 `KnowledgeArtifact`、`knowledge_deps` 反向依赖传播、策略 A 保守重激活与 `revalidate` CLI | 依赖分册一提供的 `PrincipalID`/`session_id` 归因及 Git 变更捕获；依赖分册二提供的 `EpochID` 与 `BLAKE3` `BlobHash` | M2 阶段单元测试（哈希不变仅改 `mtime` 不误失效）与 M3 场景 `S4` 端到端走通；`[HV-03]` 评估读确认缓存策略耗时影响 |
| **端到端场景 `S4`** | 第 2.5.2 节完整推演：`Agent-A` 读 `{f1@h1, f2@h2}` 记入 `KA-101` -> Git 变基改写 `f2` -> 自动 `STALE` -> `git fsck` 通过 -> `Agent-B` 查询阻断 | 与分册一 `.git/*.lock` 感知机制协同保证 Git 操作前后完整 | M3 功能冻结门禁（`2026-12-04`）前完成自动化回归验证 |
| **特征 5/6/7：低额外成本、增量演化与安全合规** | 第 1.2 节延迟批合并控开销；第 3 节 `.env`/私钥防入库、`restore` 保本地、`fork` 不扩散、`0700` 权限、脱敏导出与开源复用边界；第 4 节 `[P1-Stretch]` `viewer/` 边界与 `[P2]` 扩展接口 | 与分册二崩溃恢复逻辑协同（严格仅自动清扫 `cas/staging/`）；为分册四提供安全与知识失效量化验证用例 | M1 首周 `[HV-01]`/`[HV-02]` 验证智能体接入归因连通；M4 全量复现实验与脚本检查 |

### 5.2 本分册设计不变量核查表

1. **阶段真实性边界**：本文档全部数据结构、SQLite DDL、算法与 CLI 均属于 `2026-11-17 ~ 2026-11-18`（`M0` 阶段）规划设计，编码实施将在 `M1 ~ M3`（`2026-11-19 ~ 2026-12-04`）内完成 `[P0]` 闭环，并在 `M4`（`2026-12-05 ~ 2026-12-08`）由分册四设计的自动化脚本在 WSL2 原生 `ext4` 上执行不少于 3 次重复实测验证。
2. **数据防破坏底线**：`ReadSet` 与 `KnowledgeArtifact` 捕获与清理过程严禁越界删除工作区内用户及工具创建的任何文件；敏感文件（如 `.env`、`*.pem`）在 `restore` 与 `fork` 路径上保持本地安全优先，绝不静默清空用户现存凭据。
3. **诚实度量原则**：在降级权限或无法确认进程信标时产生的 `UNKNOWN_SESSION` 归属读取记录与操作记录独立统计，不并入已命名智能体 `ReadSet`，也不从分册四准确率统计中剔除美化。
