# 分册二：自动版本存储、并发一致性协议与异常恢复详细设计

> **文档定位声明（纯设计规划阶段 `eng_doc`）**
> 本分册为 **EpochFS（纪元工作区）** 参赛项目规划与详细设计文档集的第二分册，面向 **2026-11-17 至 2026-12-11** 双人团队参赛全周期中的技术方案冻结（M0 阶段），对应赛题 **任务 3（自动版本与时间旅行）**、**任务 4（共享访问与并发一致性）**、**任务 5（崩溃恢复与数据完整性）** 及 **P1 高频写优化**。
> 本阶段交付物为系统架构与工程实施规格，**不包含可运行原型源码或伪造实测数据**；文档中的时延、存储放大倍数与准确率目标均作为待验证判据，受 `[HV-03]`、`[HV-04]` 等实测门禁约束。

---

## 文档导航、设计约束与边界对齐

### 四级分类标签与核心模块映射

| 条目分类 | 本分册涵盖核心要素 | 对应 Cargo Workspace 模块 | 优先级 |
| :--- | :--- | :--- | :--- |
| **`[R-赛题硬要求]`** | 写操作自动版本化、`history`/`diff`/`checkpoint`/`restore`/`fork` 时间旅行、五大并发场景确定性处理、四级持久化契约、仅限内部暂存区的崩溃恢复与故障注入验证 | `crates/epoch-core`、`crates/epoch-fuse`、`crates/epoch-cli` | `P0` |
| **`[C-已确认约束]`** | 开发语言 Rust；主验收环境 Linux `x86_64`（WSL2 Ubuntu Kernel 6.18 原生 `ext4` 分区）；总体采用 Linux FUSE + 内容寻址对象存储（CAS）与 SQLite 事务元数据；双人团队开发与 `2026-12-11` 截止周期 | 全工作区规划 | `P0` |
| **`[D-候选设计]`** | 整文件 BLAKE3 CAS + `zstd` 压缩 vs `FastCDC` 分块；自适应写突发合并状态机；硬链接+写时复制派生；`Shadow-Diverge` / `Strict-CAS` / `Audited-LWW` 冲突策略；默认仅恢复工作树 + `--include-git` 整仓恢复；P1 构建目录过滤与 `epoch gc` | `crates/epoch-core`、`crates/epoch-fuse` | `P0` / `P1` |
| **`[H-待验证假设]`** | `[HV-03]`（WSL2 `ext4` 下 FUSE 挂载对构建/Git 性能损耗及整文件 CAS 存储增长率）；`[HV-04]`（活动进程检查点排空时延 $\Delta T_{drain}$ 与旧代际写 FD 隔离表现） | `crates/epoch-fuse`、`crates/epoch-core` | `M2`/`M4` 验证 |

### 旁路存储布局与跨分册接口边界

EpochFS 坚持 **工作区挂载点内部零侵入** 原则，不在工作树或 `.git/` 目录中混放版本库内部文件。所有状态统一持久化于旁路存储目录 `~/.epochfs/workspaces/<ws_uuid>/`（或 `--store <dir>` 指定路径）：

- `meta.sqlite`（及 `meta.sqlite-wal`、`meta.sqlite-shm`）：SQLite WAL 事务元数据、工作区代际号、纪元与分支模型、树快照、归因事件流及冲突记录。
- `cas/blobs/<2char>/<2char>/<blake3_64hex>`：已通过刷盘验证并由原子重命名发布的只读内容对象（权限 `0400`）。
- `cas/staging/<tmp_uuid>.part`：**EpochFS 自建内部未提交暂存区，为崩溃恢复时唯一允许自动清扫的临时对象目录，严禁触碰工作区内的用户或构建工具临时文件**。
- `backing/main/` 与 `backing/branches/<branch_id>/`：Loopback-Backed FUSE 候选方案的底层受管工作树存储目录（绕过挂载点直接读写该目录属于 `Unsupported Usage`）。
- `locks/restore_intent.json`：`epoch restore` 两阶段恢复预写意图锁与中断态恢复控制文件。

本分册与其余分册的契约交接边界：
- **与分册一（`docs/01_VFS_AND_ATTRIBUTION.md`）衔接**：接收分册一输出的操作归因上下文（`PrincipalID`、`tool_exec`、`lamport_seq`）与 `.git/*.lock` 事务活动感知信号；由本分册提供 Per-Inode 并发控制锁、写入期快照触发与 `AttributionEvent` 原子入库事务。
- **与分册三（`docs/03_READSET_KNOWLEDGE_SECURITY.md`）衔接**：对齐跨模块交接契约 `H-02`，在产生文件实质内容变更的同一个 SQLite WAL 写事务（`BEGIN IMMEDIATE ... COMMIT`）内、执行 `COMMIT` 之前同步调用读依赖失效引擎，传递分支 ID、新 `EpochID`、致变主体及变更路径与前/后 `BlobHash` 列表以完成 `KnowledgeArtifact` 状态更新（事务回滚则知识状态保持不变）；遵循敏感文件（`.env`、`*.pem`、私钥等）不写入 `cas/blobs/`、恢复时保留本地现有文件、派生时不复制明文凭据的统一安全规则。
- **与分册四（`docs/04_BENCHMARK_AND_DELIVERY_PLAN.md`）衔接**：提供 `[HV-03]`、`[HV-04]` 基准测试采样字段及 `FI-01`~`FI-05` 故障注入验收判定标准。

---

## 1. 内容寻址对象存储与 SQLite WAL 元数据模型

### 1.1 对象存储候选方案横向对比：`[D-候选设计]` 整文件 BLAKE3 CAS vs `FastCDC` 变长分块 CAS

在已确认采用“内容寻址对象存储 + SQLite 事务元数据”大方向 `[C-已确认约束]` 的前提下，面向编码智能体工作区（以 Rust/Python/Markdown/JSON 等 1 KiB ~ 256 KiB 文本源码为主，偶发二进制夹具或构建产物）评估以下三种对象切分与存储候选方案：

| 评估维度 | 候选方案 A（优先评估）：整文件 BLAKE3 CAS + 分级 `zstd` | 替代方案 B：`FastCDC` 变长分块 CAS + Manifest 树 | 替代方案 C：Delta-Chain 增量补丁链（如 `xdelta`/`bsdiff`） |
| :--- | :--- | :--- | :--- |
| **去重粒度与存储效率** | 文件级去重；未修改文件零重复存储；文本源码经 `zstd`（level 3）压缩后典型体积缩小 60%~75%；若频繁小改大文件（>16 MiB）存在整文件重写放大 | 亚文件块级去重（平均块 16 KiB）；对大文件局部追加或中间插入具备高去重率；但对 <16 KiB 的海量源码文件，Manifest 描述开销抵消分块收益 | 文本增量极省空间；但二进制文件补丁效果差，且读取历史版本需沿补丁链多次重建，读放大严重 |
| **写入路径延迟与 CPU 开销** | 单个 `BLAKE3` 256-bit 哈希在现代 `x86_64`（AVX2）上流式吞吐高；单文件写入仅需一次暂存流式哈希与单对象 `rename`，路径极短 | 需执行滚动哈希切分 + 多块并行哈希 + Manifest 组装 + $N$ 次小对象落盘与 `rename`，文件关闭/合并延迟抖动更明显 | 需读取前驱基线文件并执行字节差分计算，写入临界路径复杂度和 CPU 占用高 |
| **随机写与 `mmap` 适配性** | 依托 Loopback-Backed FUSE 由底层 `ext4` 页缓存承接局部 `pwrite`/`MAP_SHARED` 写，仅在版本封存点做全文件流式快照，不阻塞单次小偏移写 | 若与 Loopback 结合仍需全文件扫描分块；若做纯块级虚拟 Inode 则需复杂页缓存脏块映射与 `mmap` 同步 | 同样无法直接映射为内核级随机写页，必须依赖缓冲层重算差分 |
| **垃圾回收与恢复复杂度** | 历史 `tree_entries` 直接引用单一 `blob_hash`，`epoch gc` `[P1]` 仅需一次单层引用计数即可安全清扫 | 需维护 `epoch -> file -> manifest -> chunk_id` 两级图可达性，任一 Chunk 漏标或损坏将破坏整个文件还原 | 删除中间增量节点前必须重压缩下游补丁链（Chain Compaction），崩溃时极易出现断链风险 |
| **12·11 周期工程风险** | **低**（核心代码约 500 行内可完成充分单元测试与故障注入） | **高**（分块边界调试、Manifest 并发 GC 与异常修复耗时长） | **极高**（增量链损坏直接导致历史不可恢复） |

#### 选型决策依据、成立前提与回退触发条件 `[D-候选设计]`

1. **决策依据**：在“双人小队开发 + 2026-11-23 至 12-01 共 9 天核心开发期”约束下，优先评估并采用 **方案 A（整文件 BLAKE3 CAS + 分级 `zstd` 压缩）**。核心理由有三点：① 编码工作区 90% 以上的变更集中在中小尺寸源码与配置文件（典型编辑器与 Agent 修改多为全量重写或局部编辑后重保存），整文件 BLAKE3 配合 `zstd` 在保持极低代码复杂度与短路径延迟的同时，能与 `ReadSet` 的单文件哈希校验及 Git blob 语义天然对齐；② 去除了 Manifest 级联图，使崩溃恢复不变量与 `[P1]` `epoch gc` 引用校验在短周期内达到高度可控的工程可靠性；③ 对低于 `128 B` 的极小文件或高熵已压缩文件（按扩展名/魔数快速判定，如 `.png`、`.gz`、`.zst`）直接跳过 `zstd` 压缩（`compression = 'none'`），避免无谓 CPU 消耗。
2. **成立前提**：受管工作树中的高频版本化目标以 `< 16 MiB` 文本及中小资产为主；高频生成的大体积构建产物可通过写突发合并（第 2.1 节）或 `[P1]` 构建目录过滤规则（第 2.2 节）控制写入频率。
3. **风险与回退/演进触发条件（关联 `[HV-03]`）**：
   - 本阶段不在缺乏实测数据时预设“整文件存储增长必然可控”的结论，而是在 M4（及 M2 后期冒烟测试）通过 `[HV-03]` 测量真实构建与编辑负载下的存储增长倍率与吞吐损耗。
   - **触发切换阈值**：若单文件大小超过 `LARGE_FILE_THRESHOLD = 64 MiB` 且在短周期内被高频追加写（如大体积本地调试数据库、大模型测试权重文件），或 `[HV-03]` 实测表明特定基准负载因重复整文件归档导致存储增长超过可用盘容量警戒线，则触发预设降级/演进策略：
     - **P0 内置保护触发**：对 `> 64 MiB` 且命中大文件规则的路径自动切换为 `LARGE_FILE_LATEST_ONLY`（仅保留最新检查点前后各 1 份快照或只记录校验摘要旁路告警），防止单大文件打爆 CAS；
     - **后续演进预留**：在 `crates/epoch-core` 的存储抽象层将对象引用建模为枚举 `BlobStorageKind::{WholeFile, ChunkManifestReserved}`，在不改变上层 `epochs` / `attribution_events` 语义的前提下，保留向 `FastCDC` 大文件分块平滑扩展的接口边界。

#### 随机写与 `mmap` 边界声明

EpochFS 采用 Loopback-Backed FUSE 时，内核对受管文件的随机偏移 `pwrite` 与 `mmap` 映射首先作用于底层 `backing/` 文件及其 Linux 内核页缓存。CAS 快照读取器在版本封存边界（`release`/`fsync`/突发合并窗口到期/显式 `checkpoint`）通过标准只读描述符读取底层文件稳定字节流生成 `BlobHash`。需客观声明如下技术边界：`MAP_SHARED` 内存映射写入的脏页在调用方尚未执行 `msync(MS_SYNC)`、`munmap` 或关闭文件描述符前，Linux 内核并不保证立即下发 FUSE `write` 回调，因此此类未同步的内存映射脏页仅在 `msync`/`release`/全局检查点显式 `sync` 触发后方能纳入 CAS 版本。

---

### 1.2 SQLite WAL 事务元数据模型与完整 DDL

#### 数据库运行模式与并发配置 `[D-候选设计]`

在 `crates/epoch-core` 初始化 `meta.sqlite` 时强制执行以下 `PRAGMA` 配置：
- `PRAGMA journal_mode = WAL;`：开启预写日志模式，保证多读单写无阻塞（`epoch history`/`diff`/`audit`/`knowledge query` 只读命令与 FUSE 后台写入事务互不阻塞）。
- `PRAGMA synchronous = FULL;`：对比 `NORMAL`（仅在 checkpoint 刷盘，掉电时极小窗口可能丢失 WAL 尾部已提交帧）与 `FULL`（每次 `COMMIT` 强制 `fsync` 刷盘 WAL 帧），鉴于赛题任务 5 对崩溃恢复与检查点一致性的严格要求，P0 默认锁定 `FULL`（仅在 `[HV-03]` 证实单次提交因 `synchronous = FULL` 造成不可接受的批量提交瓶颈时，方评估批合并提交策略而非降级持久化安全等级）。
- `PRAGMA foreign_keys = ON;`：强制外键参照完整性。
- `PRAGMA busy_timeout = 5000;`：为多 CLI 进程并发查询预留 5 秒锁重试窗口，配合应用层单一写入协调器（Single Writer Actor）消除 `SQLITE_BUSY` 竞争。
- `PRAGMA wal_autocheckpoint = 1000;`：限制 WAL 文件无界膨胀，避免长时间运行后重放耗时过长。

#### 核心表 DDL 定义

```sql
-- 1. 工作区全局控制状态（跨重启单调保持句柄代际号）
CREATE TABLE IF NOT EXISTS workspace_meta (
    singleton_id        INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    ws_uuid             TEXT NOT NULL,
    schema_version      INTEGER NOT NULL,
    mount_gen           INTEGER NOT NULL DEFAULT 1, -- 全局工作区代际号，每次 restore 或崩溃重启严格递增
    lamport_clock       INTEGER NOT NULL DEFAULT 0, -- 单调递增逻辑时钟，绑定 AttributionEvent.lamport_seq
    active_branch_id    TEXT NOT NULL
);

-- 2. 分支表（支持主线与 epoch fork 派生独立分支）
CREATE TABLE IF NOT EXISTS branches (
    branch_id           TEXT PRIMARY KEY,           -- 例如 "main" 或 UUID 短串
    branch_name         TEXT NOT NULL UNIQUE,
    parent_branch_id    TEXT REFERENCES branches(branch_id),
    parent_epoch_id     INTEGER,                    -- 派生源头纪元 ID
    head_epoch_id       INTEGER,                    -- 当前分支最新已提交纪元 ID
    backing_rel_dir     TEXT NOT NULL,              -- 相对存储根路径，如 "backing/main" 或 "backing/branches/<id>"
    created_wall_ns     INTEGER NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('ACTIVE', 'ARCHIVED'))
);

-- 3. 纪元历史表（单调递增 EpochID，覆盖自动版本、检查点、恢复锚点等）
CREATE TABLE IF NOT EXISTS epochs (
    epoch_id            INTEGER PRIMARY KEY AUTOINCREMENT, -- 展示为 E#1, E#2, ...
    branch_id           TEXT NOT NULL REFERENCES branches(branch_id),
    parent_epoch_id     INTEGER REFERENCES epochs(epoch_id),
    lamport_seq         INTEGER NOT NULL,
    trigger_kind        TEXT NOT NULL CHECK (trigger_kind IN (
                            'INIT_BASE', 'AUTO_BURST', 'CHECKPOINT',
                            'PRE_RESTORE', 'RESTORE', 'FORK_BASE',
                            'GIT_BOUNDARY', 'CRASH_RECONCILE'
                        )),
    checkpoint_name     TEXT UNIQUE,                -- 非空时表示显式命名检查点 ckpt/<name>
    message             TEXT,
    is_keyframe         INTEGER NOT NULL DEFAULT 0, -- 1 表示该纪元存有完整树基线（加速历史查询）
    is_durable          INTEGER NOT NULL DEFAULT 1, -- 1 表示已伴随数据刷盘提交
    created_mono_ns     INTEGER NOT NULL,
    created_wall_ns     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_epochs_branch_id ON epochs(branch_id, epoch_id DESC);

-- 4. CAS 只读对象清单表
CREATE TABLE IF NOT EXISTS blob_objects (
    blob_hash           TEXT PRIMARY KEY CHECK (length(blob_hash) = 64), -- BLAKE3 64位十六进制
    raw_size            INTEGER NOT NULL CHECK (raw_size >= 0),
    stored_size         INTEGER NOT NULL CHECK (stored_size >= 0),
    compression         TEXT NOT NULL CHECK (compression IN ('none', 'zstd')),
    storage_kind        TEXT NOT NULL DEFAULT 'WHOLE_FILE' CHECK (storage_kind IN ('WHOLE_FILE', 'LARGE_BYPASS_DIGEST')),
    ref_count           INTEGER NOT NULL DEFAULT 0 CHECK (ref_count >= 0),
    created_epoch_id    INTEGER NOT NULL,
    created_wall_ns     INTEGER NOT NULL
);

-- 5. 纪元文件树变更/基线条目表（采用“增量变更集 + 周期 Keyframe”混合表示）
CREATE TABLE IF NOT EXISTS tree_entries (
    epoch_id            INTEGER NOT NULL REFERENCES epochs(epoch_id),
    branch_id           TEXT NOT NULL REFERENCES branches(branch_id),
    rel_path            TEXT NOT NULL,
    entry_kind          TEXT NOT NULL CHECK (entry_kind IN ('FILE', 'DIR', 'SYMLINK', 'TOMBSTONE', 'UNVERSIONED_DERIVED')),
    blob_hash           TEXT REFERENCES blob_objects(blob_hash), -- 仅普通非敏感 FILE 必填；敏感文件或 TOMBSTONE 为 NULL
    symlink_target      TEXT,
    file_size           INTEGER NOT NULL DEFAULT 0,
    mode                INTEGER NOT NULL,
    uid                 INTEGER NOT NULL,
    gid                 INTEGER NOT NULL,
    mtime_ns            INTEGER NOT NULL,
    inode_gen           INTEGER NOT NULL,
    is_sensitive        INTEGER NOT NULL DEFAULT 0, -- 1 表示命中敏感文件规则，不归档明文至 CAS
    needs_rebuild       INTEGER NOT NULL DEFAULT 0, -- P1 构建目录恢复后的失效重建标记
    PRIMARY KEY (epoch_id, rel_path)
);
CREATE INDEX IF NOT EXISTS idx_tree_path_epoch ON tree_entries(branch_id, rel_path, epoch_id DESC);

-- 6. 分支当前头部实时状态索引（O(1) 路径基线与冲突判定查询）
CREATE TABLE IF NOT EXISTS branch_head_state (
    branch_id           TEXT NOT NULL REFERENCES branches(branch_id),
    rel_path            TEXT NOT NULL,
    latest_epoch_id     INTEGER NOT NULL REFERENCES epochs(epoch_id),
    entry_kind          TEXT NOT NULL,
    blob_hash           TEXT REFERENCES blob_objects(blob_hash),
    file_size           INTEGER NOT NULL DEFAULT 0,
    mode                INTEGER NOT NULL,
    inode_gen           INTEGER NOT NULL,
    is_sensitive        INTEGER NOT NULL DEFAULT 0,
    last_principal_id   TEXT NOT NULL,
    PRIMARY KEY (branch_id, rel_path)
);

-- 7. 多主体归因审计事件表（完整承载赛题规定的六要素）
CREATE TABLE IF NOT EXISTS attribution_events (
    event_id            INTEGER PRIMARY KEY AUTOINCREMENT,
    branch_id           TEXT NOT NULL REFERENCES branches(branch_id),
    epoch_id            INTEGER REFERENCES epochs(epoch_id), -- 可在突发合并封存时回填绑定
    -- 要素1：主体与子进程工具信息
    principal_id        TEXT NOT NULL,              -- user:<name>:<sess> | agent:<type>:<sess> | UNKNOWN_SESSION
    tool_exec           TEXT NOT NULL,              -- 如 "/usr/bin/git", "pytest", "cargo"
    pid                 INTEGER NOT NULL,
    ppid                INTEGER NOT NULL,
    uid                 INTEGER NOT NULL,
    -- 要素2：操作类型
    op_kind             TEXT NOT NULL CHECK (op_kind IN (
                            'CREATE', 'WRITE', 'TRUNCATE', 'CHMOD', 'RENAME',
                            'UNLINK', 'MKDIR', 'RMDIR', 'SYMLINK', 'READ',
                            'RESTORE', 'FORK', 'CONFLICT_SHADOW', 'CONFLICT_REJECT',
                            'CONFLICT_OVERWRITE', 'STALE_FD_REJECT'
                        )),
    -- 要素3：对象与重命名目标
    rel_path            TEXT NOT NULL,
    target_rel_path     TEXT,                       -- RENAME/SYMLINK 目标路径
    inode_gen           INTEGER NOT NULL,
    -- 要素4：前后状态（敏感文件仅记录元数据与摘要或脱敏标识，不存明文）
    pre_blob_hash       TEXT,
    pre_size            INTEGER,
    pre_mode            INTEGER,
    post_blob_hash      TEXT,
    post_size           INTEGER,
    post_mode           INTEGER,
    -- 要素5与6：单调顺序与高精度时间
    lamport_seq         INTEGER NOT NULL UNIQUE,
    mono_ts_ns          INTEGER NOT NULL,
    wall_ts_ns          INTEGER NOT NULL,
    -- 扩展审计标记与原始归因证据（如 UNKNOWN_SESSION 的 /proc 证据快照）
    conflict_tag        TEXT,
    sensitivity_flag    INTEGER NOT NULL DEFAULT 0,
    evidence_json       TEXT                        -- 存储 pid/cmdline/cgroup 降级回溯证据
);
CREATE INDEX IF NOT EXISTS idx_attr_epoch ON attribution_events(epoch_id);
CREATE INDEX IF NOT EXISTS idx_attr_principal_seq ON attribution_events(principal_id, lamport_seq);
CREATE INDEX IF NOT EXISTS idx_attr_path_seq ON attribution_events(branch_id, rel_path, lamport_seq);

-- 8. 并发冲突显式台账表
CREATE TABLE IF NOT EXISTS conflict_records (
    conflict_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    branch_id           TEXT NOT NULL REFERENCES branches(branch_id),
    rel_path            TEXT NOT NULL,
    policy_applied      TEXT NOT NULL CHECK (policy_applied IN ('shadow-diverge', 'strict-cas', 'audited-lww')),
    winner_principal_id TEXT NOT NULL,
    winner_blob_hash    TEXT,
    loser_principal_id  TEXT NOT NULL,
    base_blob_hash      TEXT,
    loser_blob_hash     TEXT,                       -- Strict-CAS 拒绝写未落盘时可为空；Shadow/LWW 记录冲突内容哈希
    shadow_rel_path     TEXT,                       -- Shadow-Diverge 时生成的影子文件路径
    detected_lamport    INTEGER NOT NULL,
    detected_wall_ns    INTEGER NOT NULL,
    resolved_status     TEXT NOT NULL DEFAULT 'UNRESOLVED' CHECK (resolved_status IN ('UNRESOLVED', 'RESOLVED'))
);

-- 注：ReadSet 采集表（read_set_entries，含可空 read_at_epoch REFERENCES epochs(epoch_id)、可空 blob_hash 与 hash_verified）
-- 与派生知识表（knowledge_artifacts / knowledge_deps）由分册三详细定义，并通过外键锚定至本模式的 epochs(epoch_id)，
-- 供 [P1] epoch gc 在计算活跃知识 Pin Set 及 H-02 同事务知识失效传播时跨表联合查询。
```

> **Keyframe 周期基线机制**：`tree_entries` 默认仅记录单次 `EpochID` 发生变动的文件条目以保证日常提交开销为 $O(\Delta)$（仅受变更文件数影响）。每隔固定间隔（默认 $K = 64$ 个纪元）或在 `CHECKPOINT` / `FORK_BASE` 节点设置 `is_keyframe = 1`，全量镜像写入该时刻分支活跃树条目。由此，查询任意历史 `EpochID` 完整目录树时，仅需定位最近前驱关键帧并正向叠加最多 $K - 1$ 个增量纪元，时间复杂度受控为 $O(N_{active} + K \cdot \bar{\delta})$（假设单纪元平均变更文件数 $\bar{\delta}$ 有限），避免全历史重放退化。

---

### 1.3 两阶段 CAS 写入时序与异常中断窗口严密论证 `[R][D]`

为满足任务 5 提出的“历史记录绝不引用缺失 CAS 对象”这一强不变量，EpochFS 不依赖简单的组件拼装，而是严格强制实施 **数据先于元数据落盘（Data-Before-Metadata Ordering）** 与 **同文件系统原子重命名发布** 的两阶段写入协议。前提条件：`cas/staging/` 与 `cas/blobs/` 必须处于同一本地文件系统挂载点内（统一放置在 `~/.epochfs/workspaces/<ws_uuid>/cas/` 目录下，从而满足 POSIX `rename(2)` 在同一挂载点内的原子语义）。

#### 两阶段写入标准执行时序（Step 1 ~ Step 5）

1. **Step 1（读取快照并写入私有暂存文件）**：针对待归档的非敏感工作树文件，持有文件读快照锁，流式读取稳定字节流至私有暂存文件 `cas/staging/<tmp_uuid>.part`；读取过程中同步计算 256-bit `BLAKE3` 摘要，并根据扩展名/魔数与体积规则决定是否直接执行 `zstd` 压缩写入 `.part` 文件。
2. **Step 2（暂存对象物理刷盘）**：对 `cas/staging/<tmp_uuid>.part` 文件描述符调用 `fdatasync(2)`（或 `fsync(2)`），确保对象有效载荷字节与文件元数据（如长度）完整进入 WSL2 `ext4` 日志/底层块存储介质。
3. **Step 3（去重判定、只读化与目录项持久化发布）**：
   - 计算目标路径 `target = cas/blobs/<h[0..2]>/<h[2..4]>/<h>`。
   - 若 `target` 已存在且通过元数据长度（及可选校验）验证一致，视为 **去重命中**：直接 `unlink("cas/staging/<tmp_uuid>.part")` 释放暂存空间；
   - 若 `target` 不存在，则先调用 `fchmod` 将暂存文件置为所有者只读（`0400`），随后调用 `rename("cas/staging/<tmp_uuid>.part", target)` 执行原子发布，并立即对 `target` 所在二级子目录句柄（`cas/blobs/<h[0..2]>/<h[2..4]>`，以及初次创建该二级目录时的上级目录）调用 **`fsync(dir_fd)`**，确保目录项指针持久落盘。
4. **Step 4（SQLite WAL 单事务提交元数据并同步更新知识失效状态，对齐 `H-02`）**：当某次提交批次的全部新增对象均完成 Step 3 后，在 `crates/epoch-core` 唯一写协程内开启 `BEGIN IMMEDIATE` 事务：
   - 对每个关联 `blob_hash` 执行 `INSERT INTO blob_objects ... ON CONFLICT(blob_hash) DO UPDATE SET ref_count = ref_count + 1`（或新版本合并计数）；
   - 插入 `epochs` 新行、`tree_entries` 增量条目，更新 `branch_head_state` 与 `branches.head_epoch_id`，并写入关联 `attribution_events`；
   - **在执行 `COMMIT` 之前、于当前同一个 `BEGIN IMMEDIATE ... COMMIT` SQLite WAL 写事务内同步调用分册三 `KnowledgeArtifact` 失效状态更新**（传递 `branch_id`、新 `EpochID`、致变主体及存在实质内容变更的 `(rel_path, old_hash, new_hash)` 列表），将受影响且状态为 `VALID` 的知识条目原子标记为 `STALE`（已 `STALE` 条目追加致变路径）；若事务在 `COMMIT` 前因任何异常回滚，纪元记录与 `KnowledgeArtifact` 状态同事务一并回滚，确保知识状态绝不发生脏变或滞后不一致窗口；
   - 执行 `COMMIT`（在 `PRAGMA synchronous = FULL` 下由 SQLite 完成 `meta.sqlite-wal` 帧校验和写入与 `fsync`）。
5. **Step 5（内存态刷新与只读事件发布）**：`COMMIT` 持久化返回后，更新内存活跃树缓存、刷新工作区头部只读视图并发布只读状态变更通知（知识失效状态已随 Step 4 同一事务原子落盘，禁止在 `COMMIT` 后再异步补写 `KnowledgeArtifact` 失效状态）。

#### 逐段异常中断窗口分析（Crash Window Analysis）

| 中断窗口 | 崩溃发生精确时点 | 磁盘残留物理状态 | 重启恢复处置与不变量检验 |
| :--- | :--- | :--- | :--- |
| **Window W1** | Step 1 写入 `cas/staging/<tmp_uuid>.part` 中途掉电或进程被 `SIGKILL` | 仅在 `cas/staging/` 残留不完整 `.part` 文件；`cas/blobs/` 与 `meta.sqlite` 均未修改 | 启动恢复 Step R2 直接清扫删除全部 `cas/staging/*.part`；已提交历史零引用受影响 |
| **Window W2** | Step 2 执行 `fdatasync` 期间或之后、Step 3 `rename` 之前崩溃 | 同 W1，完整性未发布至 `cas/blobs/`，SQLite 无记录 | 同 W1，安全删除 `.part` 文件，工作区与历史保持上一完整纪元状态 |
| **Window W3** | Step 3 完成 `rename` 但 `fsync(dir_fd)` 前崩溃，或目录刷盘完成但 Step 4 SQLite `COMMIT` 前崩溃 | 若目录项丢失则回退等价于 W2（不触发 SQLite 引用）；若目录项已落盘，则 `cas/blobs/` 多出一个只读完整但尚未被任何 `epoch` 引用的 **孤立已发布 Blob** | **关键证明**：由于对象内容与哈希一致且尚未在 `meta.sqlite` 提交引用，**已提交历史记录绝不引用缺失对象**；该孤立 Blob 若后续重新写入相同内容将直接命中去重，或由 `[P1] epoch gc` 标记-清扫安全回收 |
| **Window W4** | Step 4 SQLite WAL 写入事务帧中途（含同步执行的 `KnowledgeArtifact` 失效更新）但未落盘完整 `COMMIT` 帧前崩溃 | WAL 尾部存在不完整帧，未通过 SQLite 帧累积校验和 | 启动恢复 Step R1 由 SQLite 自动忽略尾部不完整帧，整个事务原子回滚至上一已提交 `EpochID`，关联 `KnowledgeArtifact` 状态原样保持不变（零脏变） |
| **Window W5** | Step 4 `COMMIT` 已落盘返回，Step 5 内存缓存刷新前崩溃 | 磁盘态、SQLite WAL 及 `KnowledgeArtifact` 失效状态均已完全持久一致，仅内存缓存丢失 | 启动恢复 Step R1 重放 WAL 并直接从持久化表重建内存活跃树与头部只读视图（无需也绝不滞后补发知识失效写库） |

> **不变量成立边界说明**：上述严密顺序保证在“底层 Linux `ext4`（WSL2 虚拟块设备开启写入屏障）遵守 POSIX `fdatasync`/`rename`/`fsync(dir_fd)` 语义，且未发生磁盘硬件静默比特翻转”的前提下，**从结构上杜绝已提交历史引用缺失 CAS 对象**；同时需注意，若宿主机强制禁用磁盘写缓存刷盘或发生物理存储损坏，仍需依赖定期 `epoch audit --verify` 或读取期 BLAKE3 重新核验暴露底层介质异常。

#### Mermaid 图 1：两阶段 CAS 写入流水线与崩溃恢复判定流

```mermaid
flowchart TD
    subgraph SG_WRITE["两阶段 CAS 写入与事务提交流水线"]
        W0["接收写屏障或突发合并提交请求"] --> W1["步骤一 流式计算 BLAKE3 并写入 cas/staging/tmp.part"]
        W1 --> W2["步骤二 对暂存文件执行 fdatasync 落盘"]
        W2 --> W3{"对象是否已在 cas/blobs 存在"}
        W3 -->|"是 去重命中"| W4A["删除暂存 .part 并复用已有只读对象"]
        W3 -->|"否 新增对象"| W4B["步骤三 原子 rename 至 cas/blobs 并执行父目录 fsync"]
        W4A --> W5["步骤四 SQLite WAL 同事务更新 epochs 与 KnowledgeArtifact 失效并 COMMIT"]
        W4B --> W5
        W5 --> W6["步骤五 刷新内存头部索引并发布只读事件"]
    end

    subgraph SG_CRASH["守护进程重启崩溃恢复状态机"]
        R0["守护进程启动执行恢复入口"] --> R1["R1 打开 meta.sqlite 重放 WAL 并回滚未提交事务"]
        R1 --> R2["R2 严格仅清扫 cas/staging 内部未提交 .part 文件"]
        R2 --> R3{"locks/restore_intent.json 是否存在"}
        R3 -->|"存在未完成恢复"| R4A["进入受保护恢复待决模式 阻断常规写并提示 abort 或 resume"]
        R3 -->|"不存在"| R4B["R4 核对 HEAD 与检查点 Blob 可达性并对齐合并窗漂移"]
        R4B --> R5["R5 递增 mount_gen 代际并开放正常 FUSE 服务"]
    end
```

---

## 2. 高频 Agent 负载下的自动版本与时间旅行语义

### 2.1 自适应写突发合并（Burst Coalescing）状态机 `[D-候选设计]`

#### 候选切分策略对比

1. **方案 A（每次 `write(2)` 立即生成版本）**：`cargo` 或 Python 脚本单次输出 4 KiB 缓冲循环写 100 次将产生 100 个无效半写纪元，I/O 放大严重且历史记录充斥残缺文本，不可用于高频 Agent 负载。
2. **方案 B（纯固定周期定时快照，如每 5 秒轮询）**：无法对齐不同主体交错写入边界（同一 5 秒窗口内 `User` 与 `Agent-A` 修改可能混入同一 `EpochID` 导致归因模糊），且短生命周期临时生成后立即被提交的文件可能被采样漏抓。
3. **方案 C（优先评估选型：语义屏障 + 自适应静默窗突发合并）**：以进程级主体、文件句柄生命周期和事务边界作为强制切分硬约束，同时在同主体连续突发写入内启用可调节静默合并窗口。

#### 状态机五要素及强制切分边界

- **输入**：FUSE 截获的突变事件（`WRITE`、`TRUNCATE`、`RELEASE`、`FLUSH`、`FSYNC`、`CREATE`、`RENAME`、`UNLINK`、`CHMOD`）、事件绑定主体 `PrincipalID` 及 `.git/*.lock` 活动状态。
- **输出**：归属于单一逻辑波次与明确主体的已提交 `EpochID`。
- **状态迁移与强制切分规则**：
  - 内部状态机维护 `(IDLE -> ACCUMULATING -> DRAINING -> COMMITTED)`，并附带 `GIT_LOCK_PAUSED` 挂起分支：
  1. **突发合并静默窗口 $W_{quiet} = 250\text{ ms}$ 与最大积压上限 $W_{max} = 2000\text{ ms}$**：同一 `PrincipalID` 对工作树发起连续写操作（典型如格式化工具重写 10 个文件，或“写临时文件再 `rename` 替换源码”的 save-via-rename 模式），若相邻事件间隔 $< W_{quiet}$，则在 `ACCUMULATING` 态合并为同一批次，直至达到静默期 $W_{quiet}$ 或单批总时长达到 $W_{max}$ 强制封存。
  2. **四大不可合并强制切分边界（Immediate Cut Boundaries）**：
     - **主体切换边界**：若待入队事件的主体 `PrincipalID` 与当前 `ACCUMULATING` 批次主体不同，**立即封存前一个主体的当前批次**再开启新批次，确保每条 `EpochID` 对应主体的清晰可归因性；
     - **显式持久化屏障**：收到任意文件的 `fsync(2)` / `fdatasync(2)`，或 CLI 调用 `epoch checkpoint create` / `epoch restore` / `epoch fork` 时，立即冲刷当前批次；
     - **文件关闭语义边界**：针对未开启突发合并延迟的敏感同步或单文件修改完毕后 `release()`（且无同进程其他活跃写句柄），缩短等待至迅速封存；
     - **Git 事务锁避让（`GIT_LOCK_PAUSED`）**：当检测到 `.git/index.lock` 或 `.git/*.lock` 创建时，挂起对受管工作树的自动批量快照（避免把 `git rebase`/`git checkout` 切换过程拆成半迁移废树），待 `.git/*.lock` 释放或超过挂起安全上限（如 10 秒强制告警降级检查）后，将整次 Git 操作作为单一 `GIT_BOUNDARY` 纪元原子捕获。
- **失败行为与背压**：若内存脏路径队列积压超过阈值（`MAX_DIRTY_PATHS = 2048` 或 `MAX_PENDING_BYTES = 128 MiB`），进入同步背压模式，直接阻塞后续写请求直至后台协程完成 CAS 刷盘与提交；若待合并文件在触发快照瞬间已被同一批次后续 `UNLINK` 删除，则合并抵消该文件的内容拷贝，仅在 `attribution_events` 中保留 `CREATE -> UNLINK` 元数据审计轨迹。
- **适用条件与参数调优回退**：默认值 $W_{quiet} = 250\text{ ms}$ 适用于交互式源码编辑与编译周期；若在 `[HV-03]` 基准验证中观测到高并发脚本产生过多碎片纪元或尾延迟超预期，可通过调整配置参数（扩展 $W_{quiet}$ 至 `500 ms` 或切换至纯 `release()` 边界封存模式）进行调优并同步披露配置参数。

---

### 2.2 `[P1]` 高频构建目录过滤规则与 `epoch gc` 生命周期回收 `[D-候选设计]`

#### 构建派生目录过滤策略（`--filter-profile build-bypass` `[P1]`）

- **定位与披露原则**：P0 默认配置为 `--filter-profile full`（全量归档工作树非敏感文件）。`build-bypass` 为 **P1 高性价比优化项**，仅在 P0 核心闭环验证通过后启用；**后续任何评测报告与演示输出均须显式披露是否启用 `build-bypass` 规则及匹配目录列表，严禁将过滤后的性能数据冒充全量归档性能**。
- **机制设计**：
  - 匹配规则（默认内置可配置集）：`target/`、`.cargo/`（局部）、`__pycache__/`、`.pytest_cache/`、`node_modules/`、`.venv/`、`dist/`、`build/`。
  - **采集不盲区、内容可跳过**：命中规则的目录内文件依然保留顶层目录创建/删除及关键操作审计汇总事件（避免归因完全盲区），但在 `tree_entries` 中标记 `entry_kind = 'UNVERSIONED_DERIVED'` 且跳过计算 BLAKE3 与写入 `cas/blobs/`。
  - **恢复一致防混淆保证（与 1.3 统一声明表一致）**：当工作区执行 `epoch restore` 回滚至历史源码版本时，底层 `backing/` 中残留的 `UNVERSIONED_DERIVED` 目录绝不能混充与历史源码匹配的二进制产物。系统按显式策略处理（默认置空清理该非受管派生缓存目录或在目录根目录写入 `.epochfs_needs_rebuild` 标记文件并在控制台提示需重新运行 `cargo build` / `pytest`）。

#### `epoch gc` 冷历史安全清理算法（`[P1]`）

- **CLI 签名**：`epoch gc [--keep-days <days>] [--dry-run]`。
- **三阶段可达性保护回收**：
  1. **Pin Set（不可删除锚点集合）构建**：以下任一集合覆盖的 `EpochID` 与 `blob_hash` **永不回收**：
     - 全部分支当前 `branches.head_epoch_id` 及其向前回溯的最近 Keyframe 完整依赖；
     - 全部显式命名检查点 `epochs.checkpoint_name IS NOT NULL`；
     - 时间窗口 `now - created_wall_ns <= keep_days` 内的全部纪元（若处于 `AUTO_BURST` 冷窗口外的历史自动节点可按稀疏采样或时间截止清理，但保留检查点）；
     - `locks/restore_intent.json` 存在时引用的 `pre_restore_epoch_id` 与 `target_epoch_id`；
     - 分册三 `knowledge_artifacts` 仍在活跃引用（`status = 'VALID'`）的关联 `ReadSet` 基线文件哈希。
  2. **引用重算与孤立标记**：在 SQLite `BEGIN IMMEDIATE` 事务内删除超出保留期且不在 Pin Set 中的非关键帧 `AUTO_BURST` 纪元及其专属 `tree_entries`（对仍在活跃的下游增量，合并压实前驱基线或仅清理彻底不可达的早于最老 Keyframe 的过期纪元），重新统计 `blob_objects.ref_count`。
  3. **物理对象清扫**：读取 `ref_count == 0` 的 `blob_hash`（同时核对文件创建时间早于守护进程启动保护宽限期 `GC_GRACE_SEC = 300s`，规避与正在执行 Step 3 的并发写入发生竞态删除），从 `cas/blobs/` 物理 `unlink` 并在 `blob_objects` 删除记录。`--dry-run` 模式仅计算并打印预期释放字节数与对象总数，不修改任何数据库行与物理文件。

---

### 2.3 五大时间旅行操作原语精确规范 `[R][D]`

#### 原语 1：`epoch history`
- **输入**：`[--limit <n>] [--principal <id>] [--path <rel_path>] [--json]`。
- **输出**：分页展示 `EpochID`（`E#<id>`）、所属分支、`trigger_kind`、关联 `ckpt/<name>`、发起主体 `PrincipalID`、变更文件数摘要、单调序号与 Wall-clock 时间戳。
- **状态变化**：纯只读 SQLite WAL 查询（`BEGIN DEFERRED`），不改动磁盘或工作树。
- **失败行为**：指定 `principal` 无记录返回空列表（退出码 0）；数据库锁超时或文件损坏返回 `E_META_UNAVAILABLE`（非零退出码）。
- **适用条件**：支持在工作区挂载在线期间及卸载离线状态下独立查询。

#### 原语 2：`epoch diff`
- **输入**：`<from_ref>`、可选 `[<to_ref>]`（默认对比实时当前工作树 `WORKTREE`）、`[--path <rel_path>] [--include-git] [--stat]`。
- **输出**：文件级变更分类（`ADDED` / `MODIFIED` / `DELETED` / `RENAMED` / `SENSITIVE_REDACTED`）、前/后 `BlobHash` 与面向文本文件的行级 Unified Diff；默认过滤 `.git/`（传 `--include-git` 展示 `.git/` 引用与索引变动）；对二进制与敏感文件仅输出长度与摘要变化提示，不泄露明文内容。
- **状态变化**：纯只读计算；若包含 `WORKTREE` 侧，则按读锁流式读取当前受管文件与 `from_ref` 的 CAS 对象展开对比。
- **失败行为**：引用格式非法或目标未找到返回 `E_REF_NOT_FOUND`；若遇底层 CAS 对象丢失（损坏场景），立即输出缺失哈希诊断并退出非零。
- **适用条件**：两个引用可在同一分支或跨 `fork` 分支之间比较。

#### 原语 3：`epoch checkpoint create <name> [--message <msg>]` / `list`
- **输入**：唯一检查点名称 `<name>`（禁止含 `/` 或保留前缀 `E#`），可选描述文本。
- **输出**：检查点映射记录（`ckpt/<name> -> E#<id>`）、截点时刻 $T_{cut}$、排空等待时延 $\Delta T_{drain}$ 及已封存文件数。
- **状态变化**：执行第 3.3 节规定的 VFS 栅栏排空协议，强制刷新全部脏队列写入 CAS，以 `is_keyframe = 1`、`trigger_kind = 'CHECKPOINT'` 提交新纪元并标注 `checkpoint_name = <name>`。
- **失败行为**：名称重复返回 `E_CKPT_EXISTS`；栅栏排空等待超时（关联 `[HV-04]`）返回 `E_DRAIN_TIMEOUT` 且**回滚检查点标签分配，不生成半完成命名检查点**。
- **适用条件**：允许在存在活动读进程甚至有受控活动写进程期间执行（见第 3.3 节截点契约）。

#### 原语 4：`epoch restore <target_ref> [--include-git] [--abort-unfinished | --resume-unfinished]`

##### 恢复范围语义比较与选定约定 `[D-候选设计]`

| 对比维度 | 候选方式 A（选定默认语义）：默认仅恢复非 `.git/` 工作树，显式传 `--include-git` 整仓恢复 | 替代方式 B：默认连同 `.git/` 整仓恢复 |
| :--- | :--- | :--- |
| **日常开发直觉** | **高**：当 Agent 改坏源码而用户本地刚执行过重要 `git commit` 或调整了分支时，恢复源码不意外抹除 `.git/objects` 与 `HEAD` 提交记录 | **低（高风险）**：回滚 5 分钟前的工作树状态将连带丢弃这 5 分钟内新提交的本地 Git Commit 与 Stash 引用 |
| **异常 Git 操作挽救** | 当遭遇误操作 `git reset --hard` 或坏变基 `git rebase`（场景 `S4`）时，可通过显式附加 `--include-git` 一键将 `.git/` 与工作树同步回滚至操作前纪元 | 默认可救回，但无法区分“只撤回源码修改”与“撤回 Git 元数据状态”两种诉求 |
| **`.git/*.lock` 并发保护** | 无论是否带 `--include-git`，只要检测到 `.git/*.lock` 或活跃 Git 写进程，均拒绝并发 `restore` 并返回 `E_GIT_LOCK_ACTIVE` | 同样需拒锁保护 |

**选定结论**：统一采用 **候选方式 A（默认仅恢复工作树 + 显式 `--include-git` 整仓恢复）**；回退/兼容触发条件：仅在未来增加专用配置项允许团队级工作流覆盖默认值，P0 保持显式一致。

##### 五阶段原子可中断恢复协议（严格对齐 1.3 统一声明表与场景 S2）

- **Phase 0（未完成意图互斥检查）**：检查 `locks/restore_intent.json`。若该文件存在且非携带 `--abort-unfinished` 或 `--resume-unfinished` 调用，立即终止执行并返回 `E_UNFINISHED_RESTORE`，明确提示用户必须先处置中断态恢复，绝不允许叠加重试。
- **Phase 1（严格前置预检 Pre-flight Check）**：
  1. 解析 `<target_ref>` 对应的 `target_epoch_id` 与目标快照树；
  2. 检查 `.git/` 中是否存在 `.git/*.lock` 或活跃 Git 写进程（存在则拒绝并返回 `E_GIT_LOCK_ACTIVE`）；
  3. 检查当前活跃写文件描述符（依据 3.3 节策略等待短暂排空或按模式隔离/返回 `E_ACTIVE_WRITERS`）；
  4. **全量目标 CAS 对象预检**：遍历目标快照所需全部 `blob_hash`，校验其物理存在于 `cas/blobs/` 中（若开启严格校验则重算 BLAKE3），**任一对象缺失立即返回 `E_BLOB_MISSING`**；
  5. **空间余量估算**：计算当前与目标差异文件解压总体积，确认底层文件系统可用空间大于 `1.2 × delta_bytes + 64 MiB`，不足返回 `E_NO_SPACE`；
  6. **敏感文件识别**：比对敏感文件规则列表，生成 `sensitive_preserved_paths` 保护名单。
  - **失败保障**：Phase 1 任意校验失败，**工作区严格保持恢复前原状，零物理文件改写，零分支指针变更**！
- **Phase 2（创建恢复前锚点 `PreRestoreAutoBackup`）**：对恢复前的当前工作树自动打入一次带 Keyframe 的静默检查点（记录为 `pre_restore_epoch_id`）。此设计确保即使用户事后反悔 `restore` 决定，也能查询并回退至执行恢复前一刻的 `V2` 状态。
- **Phase 3（落盘预写意图文件 `locks/restore_intent.json`）**：写入结构化恢复意图元数据并 `fsync`：
  ```json
  {
    "intent_id": "rst-20261128-091422-7f3a",
    "branch_id": "main",
    "pre_restore_epoch_id": 42,
    "target_epoch_id": 31,
    "include_git": false,
    "state": "IN_PROGRESS",
    "sensitive_preserved_paths": [".env", "config/prod.pem"],
    "started_wall_ns": 1764321262000000000
  }
  ```
- **Phase 4（受保护物化写入与敏感文件保留）**：
  - 对差异集中的目标文件，从 `cas/blobs/` 解压至同文件系统内部暂存文件名后原子替换至 `backing/` 目标路径，并同步恢复文件权限 `mode` 与时间戳；对目标树不存在的非敏感旧文件执行删除；
  - **敏感文件保护**：所有命中敏感规则且当前本地存在的文件（如 `.env`、`*.pem`）**默认保留当前本地版本不被覆盖清空**，并在控制台输出清晰提示 `PRESERVED_SENSITIVE: .env`；
  - **P1 构建过滤目录标记**：若启用过 `build-bypass`，清扫或标记 `UNVERSIONED_DERIVED` 目录需重新构建；
  - **若此阶段发生断电/`SIGKILL`**：`locks/restore_intent.json` 保持 `"IN_PROGRESS"` 留在磁盘，重启时阻断普通写操作并强制引导恢复完成或回退（见第 4.2 节）。
- **Phase 5（事务提交、代际递增与清理锁）**：
  - 在 `meta.sqlite` 写入 `trigger_kind = 'RESTORE'` 新纪元与 `attribution_events`（完整记录恢复者主体、目标 `target_epoch_id` 及各变更路径的前后状态），递增 `workspace_meta.mount_gen += 1` 使任何残余旧写句柄失效；
  - 执行 `unlink("locks/restore_intent.json")` 完成收尾。
- **中断恢复幂等双指令**：
  - `--abort-unfinished`：读取 `locks/restore_intent.json` 中的 `pre_restore_epoch_id`，以此为目标执行幂等恢复物化，回退工作区至 `restore` 发起前原状，成功后清理 `restore_intent.json`。
  - `--resume-unfinished`：读取 `target_epoch_id` 与 `include_git`，对尚未匹配目标哈希或缺失的路径继续幂等物化（已匹配路径直接跳过），全部检验通过后执行 Phase 5 并清理意图文件。

#### 原语 5：`epoch fork <source_ref> --mountpoint <new_mnt_dir> [--branch <branch_name>]`
- **输入**：源引用 `<source_ref>`、新建独立挂载目录 `<new_mnt_dir>`、可选分支名（默认自动生成如 `fork-E31-<short_uuid>`）。
- **输出**：新分支 `branch_id`、绑定基线 `EpochID`、新挂载点路径及敏感凭据未复制告警列表。
- **状态变化与复杂度严格区分**：
  1. **元数据层面（$O(1)$ 创建）**：在 SQLite 插入新 `branches` 记录并提交一条 `trigger_kind = 'FORK_BASE'` 指向源快照树节点，不复制历史纪元日志表，元数据开销为 $O(1)$；
  2. **底层工作树物化层面（$O(N_{files})$ 目录与链接建立，避免 $O(\text{TotalBytes})$ 字节拷贝）**：在新分支专属目录 `backing/branches/<new_branch_id>/` 构建目录骨架，并将源快照内全部非敏感普通文件通过 **同文件系统只读硬链接（Hardlink）或 `cas/blobs/` 解压实例化**（若源快照等于当前 `main` 活跃文件则直接硬链接；若为历史已归档内容则从 CAS 解压至分支目录）。
  3. **硬链接写时复制防污染机制（Copy-on-Write Link-Breaking）**：由于 Linux `ext4` 不支持 `FICLONE` Reflink，不同分支间硬链接共享底层真实 Inode（`st_nlink > 1`）。为此，**`crates/epoch-fuse` 强制在主线及所有派生分支挂载点的全部 mutating 系统调用路径（`open` 含写标志、`truncate`、`setattr` 修改权限/时间戳/大小、`rename` 覆盖目标）前置执行对称的 `cow_break_if_shared(inode)`**：一旦检测到目标底层文件 `st_nlink > 1`，立即将其拷贝至当前分支内私有临时文件并 `fsync` + `rename` 覆盖原路径使 `st_nlink == 1`，之后才允许执行写入！从而确保主干与派生分支双向的字节物理隔离。
  4. **敏感凭据隔离规则**：命中 `.env`、`*.pem` 等敏感规则的文件在 `fork` 时**默认不复制明文至新分支工作树**，同时在输出打印明确告警提示开发者按需显式注入测试环境变量。
- **失败行为**：挂载目录非空或已被占用返回 `E_MOUNTPOINT_BUSY`；`source_ref` 无效返回 `E_REF_NOT_FOUND`；若物化中途失败则删除残余 `backing/branches/<new_branch_id>/` 并回滚分支元数据插入。

#### Mermaid 图 3：`epoch restore` 两阶段原子恢复与故障回退状态机

```mermaid
stateDiagram-v2
    [*] --> Idle : 正常工作区服务状态
    Idle --> PreFlightCheck : 收到 epoch restore 目标引用
    PreFlightCheck --> Idle : 预检失败 保持工作区原状
    PreFlightCheck --> AnchorCreated : 预检通过 创建 PreRestoreAutoBackup
    AnchorCreated --> IntentPersisted : 写入 locks/restore_intent.json 并刷盘
    IntentPersisted --> Materializing : 按目标快照物化工作树与保留敏感文件
    Materializing --> Committed : 提交恢复纪元并递增 mount_gen
    Committed --> Idle : 删除意图文件 恢复正常服务
    Materializing --> RecoveryPending : 中途发生 SIGKILL 或掉电中断
    IntentPersisted --> RecoveryPending : 重启检测到 IN_PROGRESS 意图文件
    RecoveryPending --> Aborting : 执行 --abort-unfinished 回退恢复前锚点
    RecoveryPending --> Resuming : 执行 --resume-unfinished 幂等续物化
    Aborting --> Idle : 回退完成并清理意图文件
    Resuming --> Committed : 剩余差异物化并校验全部目标哈希
```

---

## 3. 共享访问与五大并发一致性场景

### 3.1 共享实时视图 vs `fork` 派生独立视图对比与适用场景 `[D-候选设计]`

| 对比维度 | 共享实时视图（同一挂载点并发协作） | `fork` 派生独立视图（多分支多挂载点隔离） |
| :--- | :--- | :--- |
| **文件系统拓扑** | 多个主体（`User`、`Agent-A`、`Agent-B`）共同读写同一 `<mnt_dir>` 与底层 `backing/main/` | 每个分支拥有独立挂载点 `<new_mnt_dir>` 与 `backing/branches/<id>/`，仅共享只读 `cas/blobs/` |
| **实时协同可见性** | 强协同：Agent-A 修改 `api.py` 后，Agent-B 运行 `pytest` 可立即读取最新结果 | 强隔离：分支内修改与临时构建产物完全不影响主工作区与其它分支运行态 |
| **写冲突与锁竞争** | 存在同文件并发写、重命名覆盖与 `.git/*.lock` 争用风险，依赖并发控制策略协调 | 零在线路径冲突；各分支各自独立演进，最终靠用户或 Git/Diff 审查合并 |
| **典型适用负载** | 角色分工明确的紧密配合（如 `Agent-A` 改源码 + `Agent-B` 执行静态检查/测试，对应场景 `S1`、`S2`） | 高风险重构试错、多模型同题并行求解决策（如同时由 `Antigravity` 与 `Codex CLI` 各自从 `ckpt/base` 派生分支试验不同方案，对应场景 `S3`） |

---

### 3.2 同文件并发写冲突三大策略横向对比 `[D-候选设计]`

EpochFS 基于 **会话读取基线追踪（Per-Session Optimistic Baseline Tracking）** 判定同文件并发写冲突：在每个活跃会话（`PrincipalID`）通过 FUSE `open`/`read` 读取受管文件 `rel_path` 时，内存会话状态表记录该主体观测到的基线内容哈希 `observed_blob_hash[principal, rel_path] = V1`。当该主体随后发起针对同一路径的写入提交（`open(O_WRONLY|O_TRUNC)` / `write` 后 `flush`/`release` 或 `rename` 覆盖该目标）时，系统核对当前分支头部稳定版本 `branch_head_state.blob_hash`：
- 若 `branch_head_state.blob_hash == V1`，或最后修改者仍为同一 `PrincipalID`，则无跨主体冲突，正常推进至 `V2`；
- 若 `branch_head_state.blob_hash == V2 != V1` 且 `last_principal_id != current_principal_id`，**判定触发同文件并发写冲突（Stale-Baseline Write Conflict）**，按挂载时指定的 `--conflict-policy` 分发至如下三种策略之一：

| 策略名称 | 系统调用返回行为 | 工作树文件可见性 | 审计记录与冲突数据保留 | 工具链兼容性与工程取舍 |
| :--- | :--- | :--- | :--- | :--- |
| **`Shadow-Diverge`**（影子分叉保留双版本，并发探索推荐） | 写入方（如 `Agent-B`）的 `open`、`write`、`flush`、`release` **均正常返回成功**，不引发客户端意外崩溃 | 主路径 `<rel_path>` 保留先提交方版本 `V2`；后到达者的完整修改被重定向写入同目录影子文件 `<name>.epoch-conflict.<principal_short>.<seq><ext>`，**双方版本在文件系统中同时完整可见** | 在 `conflict_records` 写入完整冲突元组（含 `V1`、`V2`、B 的影子哈希与 `shadow_rel_path`）；`attribution_events` 记录 `CONFLICT_SHADOW` 并向 stderr/事件流发布告警 | **无静默丢失且工具不崩溃**；代价是下游未感知影子文件名约定的自动编译脚本仍读取原路径 `V2`，需后续显式消解冲突并删除影子文件 |
| **`Strict-CAS`**（严格拒绝过期基线写，强校验场景可选） | 当检测到写方基线 `V1` 已过期且目标为 `V2` 时，拦截写入在 `open(O_WRONLY|O_TRUNC)` 或 `flush` 阶段**返回 POSIX 错误码 `EACCES`（或 `EAGAIN`）** | 主路径严格维持 `V2` 不可被过期会话篡改；不产生影子文件，B 的失效写入被拒在门外 | `attribution_events` 记录 `CONFLICT_REJECT` 与 `base_blob_hash=V1, current_blob_hash=V2`；`conflict_records` 记录拒写审计信息 | **最强保护主树不被旧视图覆盖**；但大多数通用 Linux CLI 工具（如编辑器、Python `write()`、`sed -i`）遇写入报错会直接异常退出而非自动重读合并 |
| **`Audited-LWW`**（带完整前镜像审计的最后写入生效，全兼容保底默认） | 写入方全部 POSIX 调用正常返回成功 | 主路径覆盖更新为后到达方版本 `V3`（即最后写入生效） | **强制在覆盖发生前确认 `V2` 已入库 CAS**，在 `conflict_records` 与 `attribution_events` 记录 `CONFLICT_OVERWRITE`（完整绑定 `V1` 基线、`V2` 前镜像与 `V3` 后镜像），支持一键 `epoch diff` 查看与 `epoch restore` 找回 `V2` | **与既有工具链兼容度最高，绝不阻断常规命令**；但工作树直接呈现 `V3`，依赖调用方事后查阅审计报告或结合版本回滚消解 |

> **候选策略选定准则与切换原则**：系统提供 `--conflict-policy` 运行期配置。在强调多智能体共享文件并发写防覆盖的实验室评测模式（如场景 `S2`）优先推荐使用 **`Shadow-Diverge`**（既保证工具完成调用链不崩溃，又实现双版本可见且无静默覆盖）或开启 **`Strict-CAS`** 演示强拒绝保证；在以单一主导流程配合零散脚本的日常研发模式中允许选用 **`Audited-LWW`**。所有策略下均避免出现“无前镜像记录的静默覆盖”。

---

### 3.3 五大并发一致性场景处理协议与形式化界定 `[R][D]`

#### 场景 C1：并发读写防撕裂（Reader-Writer Tear Prevention）
- **问题定义**：`Agent-A` 正在向 `config.toml` 执行多次 `write(2)` 流式重写（尚未关闭或合并提交），`Agent-B` 在此时发起 `open(O_RDONLY)` + `read()`，需防止读到半截旧数据与半截新数据混合的物理撕裂字节流，或读到与 CAS 记录不一致的瞬态。
- **处理协议（Per-Inode 快照隔离与读写锁）**：
  - `crates/epoch-fuse` 为每个活跃 Inode 维护状态结构体 `ActiveInodeState { rw_lock, open_writers, pending_staging_path, stable_backing_path }`。
  - 对于使用“写临时文件 + 原子 `rename`”的现代工具（如 `rustc`、编辑器、Git），底层 `rename` 本身即保证读者要么读到完整旧 Inode 要么读到完整新 Inode。
  - 对于原地 `open(O_WRONLY|O_TRUNC)` 就地流式写的进程，EpochFS 在首次打开写句柄时保留或基于 `cas/blobs/` 维持“最近一次已提交稳定快照路径/可读缓存”，在存在未闭合写句柄期间：同进程自身可读写其写暂存缓冲（满足单进程读写自见性 Read-Your-Own-Writes），而**其他并发主体的只读 `open(O_RDONLY)` 被路由至最近一次稳定提交快照**（直至写者 `release`/`fsync` 将新版本原子切换为稳定态）。由此保证并发跨主体读永远观测到一个逻辑完整的文件版本，不发生字节级半写撕裂。
- **验证方法**：并发启动线程 A 循环交替写入全 `'A'`（8 MiB）与全 `'B'`（8 MiB）文件，线程 B 高频执行 `open-read-close` 并校验每次读取内容必须全为 `'A'` 或全为 `'B'`（零混合块出现）。

#### 场景 C2：同文件并发写冲突（Same-File Concurrent Write Conflict）
- 严格遵循第 3.2 节与场景 `S2`：
  1. `Agent-A` 与 `Agent-B` 先后读取 `app.rs@V1`，内存会话表记录各自 `observed_blob_hash = V1`；
  2. `Agent-A` 完成修改并 `release`，提交 `E#10` 生成 `V2`，`branch_head_state` 更新为 `V2`；
  3. `Agent-B` 基于过期基线 `V1` 发起写入（`O_TRUNC` 或写提交）：
     - 若策略为 `Shadow-Diverge`：重定向生成 `app.rs.epoch-conflict.AgentB.11`，主文件保持 `V2`，写入 `CONFLICT_SHADOW` 审计；
     - 若策略为 `Strict-CAS`：拦截返回 `EACCES`，主文件保持 `V2`，写入 `CONFLICT_REJECT` 审计；
     - 若策略为 `Audited-LWW`：生成 `V3`（`E#11`）并绑定记录被覆盖的前镜像 `V2` 与冲突基线 `V1`。
  4. 用户运行 `epoch diff` 可直接比对 `V1`、`V2` 与冲突版本差异；执行 `epoch restore <V1_epoch>` 后 `app.rs` 准确还原为 `V1`，且 `V2`（及影子/冲突审计记录）依然在 `epochs` 与 `conflict_records` 中完整可查。

#### 场景 C3：并发重命名与删除（Concurrent Rename / Unlink）
- **问题定义**：当主体 A 对 `dir/a.rs` 发起重命名 `rename(dir/a.rs, dir/b.rs)` 或写修改，同时主体 B 并发发起 `unlink(dir/a.rs)` 或 `rename(dir/a.rs, dir/c.rs)` 时，必须防止目录树锁死锁（AB-BA Deadlock）、孤儿条目或不一致路径状态。
- **处理协议（全局目录拓扑定序锁 + Tombstone 墓碑 + POSIX 未链接打开句柄语义）**：
  1. **防死锁加锁序**：所有跨路径目录操作（`rename`、`unlink`、`rmdir`、`mkdir`）在进入底层 `backing/` 之前，先获取全局目录树变更序锁（Tree Mutation Serializer Mutex）或严格按 `(parent_inode_id, child_name)` 字典序依次获取双亲目录锁，从构造上杜绝并发双向 `rename(d1/f1, d2/f2)` 与 `rename(d2/f2, d1/f1)` 引起的死锁。
  2. **先胜后败与 `TOMBSTONE` 语义**：先取得锁的操作（如 A 将 `a.rs` 重命名为 `b.rs`）完成后，在内存与待提交 `Epoch` 记录 `a.rs -> TOMBSTONE` 且 `b.rs -> FILE(inode_gen)`；随后 B 对 `a.rs` 发起的 `unlink` 或 `rename` 操作因路径已从目录树摘除，按 POSIX 语义明确返回 `-ENOENT` 并在审计流记录操作失败上下文及冲突标签 `CONFLICT_RENAME_OR_UNLINK`。
  3. **已打开写句柄下的删除（Open-While-Unlinked）**：若进程 A 正持有 `a.rs` 的打开文件描述符，进程 B 成功执行了 `unlink(a.rs)`，EpochFS 遵守 Linux POSIX 规则允许 A 通过已有 FD 继续读写至 `release` 才释放匿名底层 Inode；但在名称空间中 `a.rs` 立即标为 `TOMBSTONE`，且 A 在 `release` 时不会再把已删除路径幽灵般写回 `branch_head_state` 目录树（审计记录标注 `UNLINKED_FD_CLOSED`）。
- **验证方法**：双线程分别并发高频执行 `rename(f_src, f_dst_1)` 与 `unlink(f_src)`/`rename(f_src, f_dst_2)` 循环 1000 次，验证无死锁挂起、目录树条目总数与底层 `backing/` 严格相等且零悬空引用。

#### 场景 C4：活动进程运行期间的检查点与恢复（重点：`Cut-off Point` 与 FD 代际隔离 `[HV-04]`）

##### 1. 活动进程检查点截点（`Cut-off Point`）形式化定义 `[R][D]`

设用户在活动子进程（如正在写文件并调用工具链的 `Agent-A`）运行期间触发 `epoch checkpoint create C1`：
- 令 $T_{fence\_start}$ 为 EpochFS 守护进程收到检查点请求并开启 **VFS 检查点栅栏（Checkpoint Write Fence）** 的单调时钟时刻；
- 令 $T_{cut}$ 为 **检查点截点（Cut-off Point）**，即完成栅栏排空并将稳定目录树切片锁定送入两阶段 CAS 刷盘的冻结时刻；定义排空等待时延 $\Delta T_{drain} = T_{cut} - T_{fence\_start}$（作为 **`[HV-04]`** 核心实测指标，预设监控上限 `DRAIN_TIMEOUT_MS = 3000 ms`）。

检查点 `C1` 与并发系统调用返回状态之间满足以下严格的 **截点包含契约**：
1. **强包含公理（已持久化及已关闭操作必包含）**：
   $$\forall \text{op} \in \{ \text{fsync}, \text{fdatasync}, \text{close(release)}, \text{rename}, \text{unlink}, \text{create} \}: \quad T_{return}(\text{op}) < T_{fence\_start} \implies \text{effect}(\text{op}) \in \text{State}(C1)$$
   即凡在栅栏开启前已向用户态进程返回成功的 `fsync`、`close` 及目录结构变更，**全部在 `C1` 的树快照与 CAS 对象中完整包含**（按逻辑集合完备性定义）。
2. **栅栏期阻塞与进行中写流（In-Flight Write）前缀捕获**：
   - 在 $[T_{fence\_start}, T_{cut}]$ 短暂窗口内，新到达的元操作（`create`/`rename`/`unlink`/`open(O_WRONLY)`）与新的 `write` 请求在 FUSE 层被轻量级读写屏障（全局 `checkpoint_rwlock.write()`）短时挂起排队；
   - 对于在 $T_{fence\_start}$ 前已进入 FUSE 分派队列但尚未返还的 `write(2)` 请求，等待其完成底层写入（最多等待 `DRAIN_TIMEOUT_MS`）；
   - 对于在 $T_{cut}$ 时刻仍处于打开状态（`open_writers > 0`）且调用方仅收到部分 `write(2)` 返回而尚未调用 `close` 或 `fsync` 的活动写文件，EpochFS 在 $T_{cut}$ 瞬间对其底层文件拍摄一致只读快照写入 CAS，**从而使 `C1` 包含截至 $T_{cut}$ 前已成功返回给进程的 `write` 字节流前缀**。
   - **替代方案对比**：若选择“挂起并阻塞直到所有进程显式关闭全部分支打开写句柄才建立检查点”，则遇到常驻写日志进程或交互式编辑器长期打开文件句柄时检查点将永久死锁；因此选定“**短时写屏障排空飞行中 `write` + 在 $T_{cut}$ 捕获已达字节前缀快照**”方案（若在极限情况下飞行中系统调用阻塞超过 `DRAIN_TIMEOUT_MS`，返回 `E_DRAIN_TIMEOUT` 并撤销栅栏，确保不拖垮工作区响应）。
3. **“文件系统状态一致” vs “业务源码可编译一致”显式区隔（对应场景 `S3`）**：
   检查点 `C1` 严格保证 **文件系统级时间点状态一致**（即目录树无孤儿路径、不存在半写的元数据记录、每一条 `tree_entries` 记录均指向有效完整的 CAS 对象，派生的 `fork` 工作区可直接正常挂载与读写）。但若智能体正在分 3 个文件重构模块且在修改完第 1 个文件时触发 `C1`，则此时工作树源码本身处于业务层面的“未完重构态”，可能暂时无法通过 `cargo check` 编译——这是业务逻辑自身的时间点真实状态，文档明确区隔文件系统一致性保证与业务语义编译完整性，避免混淆概念。

##### 2. `epoch restore` 期间针对旧代际写文件描述符（FD Generation）的隔离机制 `[R][D]`

当活动进程仍持有已打开的写文件描述符 `fd` 时，若另一终端执行 `epoch restore` 将文件回滚至历史版本，若放任旧进程持有原 `fd` 继续向底层文件写入残余字节，将造成回滚后历史状态的隐蔽撕裂与静默覆盖（场景 `S3` 失败边界）。EpochFS 引入 **单调工作区代际号（`mount_gen: u64`）与句柄代际检验协议**：
1. 在 `workspace_meta` 表与 FUSE 守护进程内存中维护持久化单调递增整数 `mount_gen`（初始为 `1`）。
2. 每当客户端通过 FUSE `open` 打开一个具备写权限的文件句柄 `fh` 时，内核分配的 `fh` 在 EpochFS `HandleTable` 中绑定创建时刻的代际标签：`HandleEntry { rel_path, open_principal, open_flags, fh_gen: current_mount_gen }`。
3. 当收到 `epoch restore` 请求时，按以下双段门控处置活跃写句柄：
   - **默认优雅排空（Graceful Drain）**：先检测 `HandleTable` 中是否存在活跃写句柄（`active_writers > 0`）。若存在，等待可配置宽限窗（默认 `RESTORE_DRAIN_GRACE_MS = 500 ms`）待短周期子进程自然 `close`；
   - **超窗拒绝与代际隔离触发条件**：若 `500 ms` 后仍有活跃写句柄未关闭，默认安全模式拒绝 `restore` 并返回 `E_ACTIVE_WRITERS`（打印持有写句柄的 `pid`、`tool_exec` 及路径，保持工作区原状）；而在崩溃重启恢复路径（执行 `--resume-unfinished` / `--abort-unfinished`）或挂载期配置了代际驱逐策略（`active_writer_policy = fence_stale_fd`）的场景下，允许 `epoch restore` 完成物化并递增 **`mount_gen += 1`**（持久写入 `meta.sqlite`）。此外，每次正常 `restore` 完成 Phase 5 提交均同样递增 `mount_gen += 1`。
4. **旧代际残余写入拦截**：一旦 `mount_gen` 递增，所有此前打开且尚未关闭的旧句柄均满足 `entry.fh_gen < current_mount_gen`。当旧进程继续通过该 `fd` 调用 `write`、`flush`、`fsync` 或 `setattr(size)` 时，FUSE 回调入口立即检出代际失配，**直接向调用方返回 `-ESTALE`（或 `-EIO`）并向 `attribution_events` 写入 `STALE_FD_REJECT` 审计记录**，拒绝将旧进程残余数据写入回滚后的文件底层，有效阻断旧句柄静默覆盖回滚后状态（对应 `[HV-04]` 验证项）。

#### 场景 C5：多分支派生并发隔离（Multi-Branch Fork Isolation）
- 通过第 2.3 节原语 5 的 `backing/branches/<branch_id>/` 隔离路径、硬链接写时复制断链保护、以及每分支独立的 `mount_gen` 与 `branch_id` 分区写入，多个派生分支上的构建与测试工具链进程（如主区运行 `Agent-A`，派生分支 `ws-branch` 运行 `pytest`/`cargo check`）工作区目录树互不干扰、无跨分支互斥锁阻塞，共享的只读 `cas/blobs/` 在只读并发下天然无竞争。

#### Mermaid 图 2：并发写冲突与活动进程检查点 `Cut-off Point` 及旧代际 FD 隔离时序

```mermaid
sequenceDiagram
    participant AgentA as Agent-A 工作进程
    participant AgentB as Agent-B 工作进程
    participant VFS as EpochFS FUSE 拦截层
    participant CAS as CAS 对象池与 WAL 存储

    AgentA->>VFS: 读取 file.rs 获取基线版本 V1
    AgentB->>VFS: 读取 file.rs 获取基线版本 V1
    AgentA->>VFS: 修改 file.rs 并释放写句柄 生成 V2
    VFS->>CAS: 两阶段写入 V2 并提交纪元 E#10
    AgentB->>VFS: 基于旧基线 V1 发起并发写入
    VFS-->>AgentB: 按 Shadow-Diverge 重定向至影子冲突文件并写审计事件

    Note over AgentA,CAS: 活动进程期间触发检查点截点与强制恢复代际隔离
    AgentA->>VFS: 打开写句柄写入部分字节流尚未 close
    VFS->>CAS: 收到 checkpoint C1 开启写栅栏到达截点 T_cut
    CAS-->>VFS: 包含 T_cut 前已返回 fsync 与 close 及已达字节前缀快照
    VFS->>CAS: 执行 epoch restore 回滚至 V1 并递增 mount_gen
    AgentA->>VFS: 旧代际写句柄继续发起残留 write
    VFS-->>AgentA: 检出 fh_gen 低于 mount_gen 返回 ESTALE 拒绝覆盖
```

---

## 4. 四级持久化契约与崩溃恢复数据完整性

### 4.1 四级持久化契约精确定义 `[R][D]`

为避免模糊承诺，EpochFS 严格区分以下四个层级的持久化保证边界与异常恢复语义：

| 持久化层级 | 触发条件与操作类型 | 成功返回后保证（Guarantee） | 显式声明的非保证边界（Non-Guarantee） | 故障后表现 |
| :--- | :--- | :--- | :--- | :--- |
| **Tier 1：普通系统调用返回** | `write(2)`、`truncate`、`create`、`unlink`、`rename`、`close(release)` 返回成功 | 变更已写入底层 `backing/` 文件系统或进入其内核页缓存，且对应归因上下文进入 EpochFS 内存突发队列（`rename`/`unlink` 触发原子队列入队） | **不对每次 4 KiB `write(2)` 强制全文件 BLAKE3 刷盘**；在突发合并窗（250ms）尚未封存前遭遇整机断电，该最新内存纪元可能尚未提交进 `meta.sqlite` | 守护进程重启在 Step R4 自动扫描对齐 `backing/` 与最新已提交纪元的微小漂移，不丢失已落盘底层数据，补打 `CRASH_RECONCILE` 纪元 |
| **Tier 2：显式持久化点返回** | `fsync(2)`、`fdatasync(2)`、`epoch checkpoint create`、`epoch restore` 返回成功 | 强制冲刷全部相关暂存对象完成 `fdatasync -> rename -> dir_fsync -> SQLite WAL(FULL) COMMIT` 全链条落盘 | 假设底层宿主 `ext4`（WSL2）开启正常磁盘写屏障且未发生介质物理损坏 | 抗守护进程 `SIGKILL` 与整机断电，重启后该版本及全部前置历史 **完整可恢复** |
| **Tier 3：工作进程/智能体异常退出** | `Agent` 或 `cargo`/`pytest` 进程收到 `SIGKILL`、`SIGSEGV` 或非零异常退出 | Linux 内核自动关闭残留文件句柄触发 FUSE `flush/release`；EpochFS 将异常关闭时已抵达的稳定内容归档并标注 `PROCESS_ABNORMAL_EXIT`，立即释放全部内存锁 | 正在写入中的工具业务输出文件可能处于代码半写状态（文件真实反映进程崩溃瞬间字节流） | 工作树中所有用户文件及工具自建临时文件 **绝不误删**，挂载点与其余并发主体保持正常运行 |
| **Tier 4：EpochFS 守护进程崩溃或系统重启** | `epoch` 守护进程被 `SIGKILL` 或系统异常重启 | 通过 Step R1~R5 自动恢复状态机保证：① `meta.sqlite` 无半提交事务；② 已提交历史 **绝不引用缺失 CAS 对象**；③ 未完成的 `restore` 进入显式待决态阻断盲写 | 仅限于挂载点工作树与旁路存储内的操作；挂载点外路径（`/tmp`、`~/.cargo`）不覆盖；绕过挂载点直改 `backing/` 属 `Unsupported Usage` | 自动恢复完成重新挂载；`cas/staging/` 内残片自动清扫，用户工作区保留 |

---

### 4.2 守护进程启动崩溃恢复状态机与严格清理边界声明 `[R][D]`

#### 黄金安全红线（严格隔离内部暂存与用户空间）

> **强制不变量**：EpochFS 崩溃恢复自动清理动作 **严格且仅限于 `cas/staging/` 目录下由 EpochFS 自身创建且尚未原子重命名的内部临时文件（`*.part`）以及过期的自身状态锁检查**。
> **严禁**任何恢复逻辑根据文件名模式（如 `*.tmp`、`*.swp`、`*~`、`.lock`、`rustc*` 等）或“文件大小/换行符不完整猜测”去删除、截断或修改工作区挂载点及 `backing/` 底层目录内的任何用户源码、配置文件或构建工具自身创建的临时文件！

#### 启动恢复状态机伪代码（对应 `crates/epoch-core` 启动初始化路径）

```rust
/// 守护进程启动与重挂载崩溃恢复入口（crates/epoch-core 恢复状态机）
pub fn recover_workspace_on_startup(store_dir: &Path, verify_full_hashes: bool) -> Result<RecoveryReport, EpochError> {
    let mut report = RecoveryReport::default();

    // Step R1: 打开 SQLite 并执行 WAL 自动重放，回滚崩溃瞬间未完整 COMMIT 的事务
    let db = SqliteConn::open_with_wal_full(&store_dir.join("meta.sqlite"))?;
    let meta = db.load_workspace_meta()?;

    // Step R2: 严格且仅清扫 EpochFS 自建内部暂存区 cas/staging/*.part
    let staging_dir = store_dir.join("cas/staging");
    if staging_dir.exists() {
        for entry in std::fs::read_dir(&staging_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("part") {
                std::fs::remove_file(&path)?;
                report.cleaned_staging_parts += 1;
            }
        }
    }
    // 注意：此处严禁遍历或删除 backing/ 内的任何用户或构建工具临时文件

    // Step R3: 检查是否存在未完成的两阶段恢复意图 locks/restore_intent.json
    let intent_path = store_dir.join("locks/restore_intent.json");
    if intent_path.exists() {
        let intent: RestoreIntent = read_json(&intent_path)?;
        if intent.state == RestoreState::InProgress {
            // 递增 mount_gen 封死任何残留状态，但强制工作区进入 RECOVERY_PENDING_MODE
            // 挂载只读保护或阻塞常规写，强制引导用户使用 --abort-unfinished 或 --resume-unfinished
            db.increment_mount_gen()?;
            report.pending_restore = Some(intent);
            return Ok(report); // 调用层据此拒绝直接开放常规写服务，绝不静默保留半恢复状态
        }
    }

    // Step R4: 核验关键纪元（当前分支 HEAD 及全部命名检查点）引用的 CAS 对象可达性
    let critical_refs = db.query_critical_blob_refs(&meta.active_branch_id)?;
    for blob_ref in critical_refs {
        let blob_path = cas_blob_path(store_dir, &blob_ref.blob_hash);
        if !blob_path.exists() {
            return Err(EpochError::CorruptedCasObject { hash: blob_ref.blob_hash });
        }
        if verify_full_hashes {
            verify_blake3_stream(&blob_path, &blob_ref.blob_hash, blob_ref.compression)?;
        }
    }

    // Step R4.5: 对比当前 backing/ 底层实际树与 branch_head_state，捕获断电前突发合并窗内未封存数据
    // 或在离线期间被绕过挂载点直接改写导致的漂移（Unsupported Usage 被动检测提示）
    let backing_dir = db.load_active_backing_dir(&meta.active_branch_id)?;
    let drift = scan_backing_drift_without_deleting_user_files(&db, &backing_dir)?;
    if !drift.is_empty() {
        // 将断电前已落盘底层但尚在合并窗口未提交的文件补收为 CRASH_RECONCILE 纪元，
        // 严禁丢失或删除任何工作区现有文件！
        commit_reconcile_epoch(&db, store_dir, &backing_dir, &drift)?;
        report.reconciled_drift_files = drift.len();
    }

    // Step R5: 递增工作区全局代际号 mount_gen（隔离任何重启前逻辑残余），准备开放 FUSE 服务
    db.increment_mount_gen()?;
    Ok(report)
}
```

---

### 4.3 故障注入与数据完整性验证方案 `[R][H]`

为在后续编码及 M4 评测阶段客观验证上述状态机与四级持久化契约，定义以下 5 组可重复故障注入测试矩阵（由 Cargo `feature = "fault-injection"` 严格隔离，并全仓统一通过环境变量 **`EPOCH_FAULT_POINT`** 触发确定性中断点，与分册四自动化验证脚本及交接契约 `H-04` 严格对齐）：

| 用例编号 | 故障注入靶点与注入手法 | 前置操作条件 | 预期恢复行为与硬性不变量断言 |
| :--- | :--- | :--- | :--- |
| **`FI-01`** | **CAS 暂存写入期崩溃**：利用环境变量 `EPOCH_FAULT_POINT` 控制的测试故障点钩子在 `cas/staging/<uuid>.part` 写入 50% 后向 `epoch` 守护进程发送 `SIGKILL` | 已有基线检查点 `C0`，正发起大文件修改触发写入归档 | 重启后 `cas/staging/` 内残留 `.part` 清理归零；`meta.sqlite` 全部已提交纪元引用的 `BlobHash` 全部物理存在于 `cas/blobs/` 且可读（零悬空引用） |
| **`FI-02`** | **WAL 提交临界窗崩溃**：在 `Step 4` 写入 WAL 事务（含同步 `KnowledgeArtifact` 失效更新）但尚未完成 `COMMIT` 帧刷盘前，通过 `EPOCH_FAULT_POINT` 强制终止 `epoch` 守护进程 | 先后写入 20 个源文件并连续触发版本提交 | 重启 `Step R1` 后，所有在崩溃前已确认返回 `fsync`/`checkpoint` 的版本完整保留；崩溃瞬间未提交的事务原子回滚，不存在只写了一半 `tree_entries` 的残缺 `EpochID`，关联 `KnowledgeArtifact` 保持变更前状态（`VALID`） |
| **`FI-03`** | **恢复物化半途中断（对应场景 `S2` 异常）**：运行 `epoch restore C0`，在 `Phase 4` 物化至第 50% 目标文件时对 `epoch` 注入 `SIGKILL` | 工作区存在 `V2`（文件 A/B/C/D 已修改），目标 `C0` 为 `V1` | ① `locks/restore_intent.json` 保留 `IN_PROGRESS`；② 重挂载后阻断普通写操作并拒绝静默混合态；③ 分别测试 `--abort-unfinished`（全部文件精确回归 `V2`）与 `--resume-unfinished`（全部文件精确达到 `V1` 且敏感文件保持未清空），意图文件随后清除 |
| **`FI-04`** | **双进程崩溃与用户临时文件保护（对应场景 `S3`）**：工作进程正写入 `agent_draft.tmp`、`build_cache.part` 及源码 `lib.rs` 期间，先后向工作进程与 `epoch` 注入 `SIGKILL` | 工作区内存在用户及工具创建的 `.tmp` / `.part` 扩展名文件 | 守护进程重启恢复 **严格只清理旁路 `cas/staging/`**；工作区挂载点内 `agent_draft.tmp` 与 `build_cache.part` 及其崩溃前已写入字节 **完整保留零误删** |
| **`FI-05`** | **崩溃恢复后检查点派生运行验证（对应场景 `S3` 闭环）**：在触发 `C1` 后紧接着对后续写流程注入 `SIGKILL`，重启恢复后从 `C1` 执行 `epoch fork --mountpoint ws-branch` 并运行 `cargo check` / `pytest` | 活动进程期间已建立 `C1` | 派生工作区 `ws-branch` 成功挂载且与主工作区隔离，工具链进程可在 `ws-branch` 中正常启动、读写、通过检查并正常返回退出码，无元数据损坏或内部锁残余挂起 |

---

## 5. 待验证假设（`[HV]`）及跨分册验证收敛路径

本分册涉及的尚未实测参数及环境边界统一登记至全局台账 `[HV-03]` 与 `[HV-04]`，不在设计阶段伪造结果：

| 台账编号 | 待验证假设内容 | 关联设计模块 | 计划验证节点 | 失败或超标时的工程降级/调优对策 |
| :--- | :--- | :--- | :--- | :--- |
| **`[HV-03]`** | 在 WSL2 Ubuntu 6.18 原生 `ext4` 上，Loopback FUSE + 整文件 BLAKE3 CAS + SQLite WAL（`synchronous=FULL`）在真实 `cargo`、`pytest` 与 `git rebase` 负载下的耗时损耗比与存储空间增长倍率处于可接受区间 | 第 1.1 节、第 1.2 节、第 2.1 节 | **M4（12月05日—08日）** 基准对照测试（对比裸 `ext4` 基线，>=3 次重复；M2 末做冒烟预估） | 1）调优写突发合并窗 $W_{quiet}$（`250ms -> 500ms`）与启用 `zstd` 分级压缩跳过高熵二进制；2）触发 `> 64 MiB` 大文件 `LARGE_FILE_LATEST_ONLY` 保护；3）若 P0 全量构建 I/O 损耗主要来自编译中间产物，在披露规则的前提下启用 `[P1] --filter-profile build-bypass` 并独立报告两组数据 |
| **`[HV-04]`** | 活动进程运行期间触发 `epoch checkpoint` 时的写栅栏排空时延 $\Delta T_{drain}$，以及 `epoch restore` 递增 `mount_gen` 拦截旧写句柄返回 `-ESTALE` 对各类工具链（`Antigravity`/`Codex CLI`/`cargo`/`pytest`）的实际行为表现 | 第 3.3 节（场景 C4） | **M2 末期（11月30日—12月01日）** 集成测试与 **M4** 故障演练 | 1）若部分长阻塞型子进程造成单次检查点排空接近 `DRAIN_TIMEOUT_MS`（3000 ms），缩短飞行中写等待上界并在未闭合文件上提前抓取截至 $T_{fence\_start}$ 的稳定缓存；2）若某些工具对 `-ESTALE` 出现不友好重试死循环，评估按配置或路径策略提供 `-EIO` 错误码映射以确保调用进程快速感知失败退出 |
