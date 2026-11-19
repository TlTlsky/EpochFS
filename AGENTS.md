# EpochFS 双端 AI 协同与路径治理宪章（`AGENTS.md`）

> 本文件面向 **成员 A（`@TlTlsky`，使用 `Antigravity` / `Codex CLI` 等编码工具）** 与 **成员 B（`@partner-b`，使用各自 AI 编码工具）**，作为仓库级前置协同约束生效。
> **权威判定声明**：路径归属的唯一权威数据源位于 [`.github/zone_ownership.json`](.github/zone_ownership.json)；`AGENTS.md` 用于在编码前引导 AI 助手不越界、不错改契约，**最终本地拦截与云端合入合规性一律以 [`.github/scripts/ci_guard.py`](.github/scripts/ci_guard.py) 的确定性检查结果为准**。

---

## 1. 团队投入口径与关键窗口

- **项目**：**EpochFS（纪元工作区）**（Remote: `https://github.com/TlTlsky/EpochFS.git`）
- **全周期时间预算**：`2026-11-17` 至 `2026-12-11`（含首尾共 `25` 个自然日，其中 `M0` 为 `11-17 ~ 11-18`）。
- **本轮协同研发与交付窗口**：`2026-11-19` 至 `2026-12-11`（含首尾共 `23` 个自然日）。
- **有效工时比例假设 `[H]`**：**成员 A（`@TlTlsky`）`65%` : 成员 B（`@partner-b`）`35%`**。
  - **开机前置动作**：`M1` 开机前须将全仓（`.github/CODEOWNERS`、`.github/zone_ownership.json` 及文档）中的 `@partner-b` 占位符替换为具备本仓库 Write 权限的真实 GitHub 账号。
- **核心功能冻结与显示层例外窗口**：
  - `2026-12-04 24:00`（`G3`）冻结全部 `crates/*` 核心实现与 CLI 接口签名；
  - 独立目录 `viewer/`（`[P1-Stretch]`）是唯一的显示层冻结例外项，开发窗口为 `2026-12-05 ~ 12-07`，仅在核心闭环通畅且不挤占 `M4`/`M5`（`12-09 ~ 12-11`）的前提下启用。

---

## 2. 路径分区边界表与判定优先级（对齐 `.github/zone_ownership.json`）

`.github/scripts/ci_guard.py` 严格按以下顺序判定任意变更路径（含新增、修改、删除及重命名的源/目的双端路径）：

1. **配置互斥自检**：`zone_a` 与 `zone_b` 命中范围严禁重叠；若非契约路径双命中，立即报 `CONFIG_OVERLAP_ERROR`。
2. **最高优先级 — `contract_zone`**：优先匹配，避免 `crates/*/Cargo.toml` 被误判入 `crates/epoch-fuse/**` 等独占区。
3. **独占区 — `zone_a` / `zone_b`**：仅对应成员本人可直接向 `main` 进行快进单亲直推。
4. **兜底规则 — `unclassified`**：任何未命中上述三区的路径均归为 `unclassified`，**等同 `contract_zone` 处理，严禁直推 `main`，必须走 PR**。

| 分区 | 责任人 | 涵盖路径清单（整文件归属，不在单个 `.md` 内切分章节归属） | 允许直推 `main`？ |
| :--- | :--- | :--- | :--- |
| **`contract_zone`** | **双人共管（需异人 PR 审核）** | `Cargo.toml`、`crates/*/Cargo.toml`、`Cargo.lock`、`crates/epoch-core/src/{lib.rs, schema.sql, types.rs, traits.rs}`、`crates/epoch-cli/src/{main.rs, cli_args.rs}`、`fixtures/**`、`.github/**`、`AGENTS.md`、`README.md`、`docs/00_PROPOSAL_MASTER.md`、`docs/01_VFS_AND_ATTRIBUTION.md`、`docs/02_STORAGE_VERSIONING_CONCURRENCY.md`、`docs/03_READSET_KNOWLEDGE_SECURITY.md`、`docs/04_BENCHMARK_AND_DELIVERY_PLAN.md`、`docs/05_TEAM_AND_GITHUB_WORKFLOW.md` | **禁止**（一律走 `contract/<topic>` 短分支 PR） |
| **`zone_a`** | **成员 A (`@TlTlsky`)** | `crates/epoch-core/src/{cas.rs, wal_store.rs, epoch_dag.rs, concurrency.rs, recovery.rs, restore_fork.rs, fault_point.rs}`、`crates/epoch-fuse/**`、`crates/epoch-cli/src/cmd_{mount,checkpoint,restore,fork,gc}.rs`、`docs/notes_a/**` | **仅限 `@TlTlsky`**（单亲线性快进） |
| **`zone_b`** | **成员 B (`@partner-b`)** | `crates/epoch-core/src/{readset.rs, knowledge.rs, security_filter.rs}`、`crates/epoch-ebpf/**`、`crates/epoch-cli/src/cmd_{run,history,diff,audit,knowledge}.rs`、`scripts/**`、`benches/**`、`viewer/**`、`docs/notes_b/**` | **仅限 `@partner-b`**（单亲线性快进） |
| **`unclassified`** | **默认视同契约区** | 未列入 `.github/zone_ownership.json` 的任何新目录或新文件 | **禁止**（必须走 PR 或先经 PR 纳入分区清单） |

### AI 越界停机与切分支铁律（Mandatory Stop-and-Branch Rule）

1. **禁止擅改契约与跨区文件**：AI 助手在准备编辑任何 `contract_zone`、对方独占区或 `unclassified` 文件之前，**必须立即停下**，向开发者明确提示所涉路径及其分区，**要求开发者先从最新 `main` 切出短分支 `contract/<topic>`（或 `feat/<topic>`）并通过 PR 提交**，**绝对禁止在 `main` 分支上直接提交或尝试直推**。
2. **日常手记隔离**：日常开发笔记、临时压测记录如希望免 PR 直推，仅限写入本人独占笔记目录 `docs/notes_a/**`（成员 A）或 `docs/notes_b/**`（成员 B），严禁直接改动 `README.md` 或 `docs/00`~`docs/05` 主文档。
3. **跨区协同方式**：若当前任务确实需要修改公共 Trait、SQLite Schema 或依赖版本，先发起小型 `contract/<topic>` PR 锁定契约并由另一名成员 Review 批准后再各自在独占区并行编码。

---

## 3. 跨模块运行期交接契约红线（`H-01 ~ H-04`）

双方 AI 与开发者在编写 `crates/epoch-core`、`crates/epoch-fuse`、`crates/epoch-cli`、`scripts/`、`benches/` 与 `viewer/` 时，必须严格遵守以下四条不可违背的交接红线：

| 契约编号 | 交接边界 | 强制语义与红线约束 |
| :--- | :--- | :--- |
| **`H-01`** | **FUSE `read` 返回 $\rightarrow$ `ReadSet` 记录** | 1. **按实际返回字节定版本**：`open` 阶段仅登记文件句柄上下文，严禁在 `open` 时锁死可能过期的哈希；必须在 `read`（或映射页读取）向调用方实际返回字节时，按返回字节所属真实内容版本入账。<br>2. **未封存写突发窗口（Dirty-Burst Window）**：文件已被改写且可确认新 `blob_hash`、但自动微纪元尚在合并静默窗等待封存时，**允许 `read_at_epoch` 为空（Rust `Option<u64>` / SQLite `INTEGER NULL`），严禁错误挂靠到旧的已提交 `EpochID`**。<br>3. **无法核验降级与知识绑定红线**：并发极端窗口或未校验映射页无法确认内容哈希时，置 `hash_verified = false`（SQLite `0`，此时 `blob_hash` 可为 `NULL`）。**① `hash_verified = false` 的记录仅用于审计与覆盖率统计，严禁用于创建或验证 `KnowledgeArtifact`；② `hash_verified = true` 但 `read_at_epoch IS NULL` 的记录，在执行 `epoch knowledge record` 绑定前必须先触发挂起突发同步封存，并核实目标文件在已提交纪元中仍为该 `blob_hash` 后方可绑定（封存前已被再次覆写则拒绝绑定）**。 |
| **`H-02`** | **纪元写事务提交前 $\rightarrow$ `KnowledgeArtifact` 失效传播** | 必须在产生文件实质内容变更的**同一个 SQLite WAL 写事务内、执行 `COMMIT` 之前**同步完成 `KnowledgeArtifact` 失效状态更新（`VALID -> STALE`），禁止改为提交后异步通知。若写事务因任何异常回滚，关联 `KnowledgeArtifact` 状态必须原样保持变更前的值（如 `VALID`）。 |
| **`H-03`** | **CAS 归档 / `restore` / `fork` $\rightarrow$ 敏感文件策略** | 输入相对路径与可选头部采样字节判定敏感文件：敏感文件拒绝明文写入 CAS；`restore` 保留本地现有敏感文件并输出提示；`fork` 跳过敏感文件明文拷贝并输出提示。 |
| **`H-04`** | **故障注入环境变量 & 结构化导出契约** | 1. **唯一故障注入环境变量**：全仓统一使用 **`EPOCH_FAULT_POINT`**（严禁使用 `EPOCH_FAILPOINT` 等其他异名）。<br>2. **`viewer/` 消费边界**：`[P1-Stretch]` `viewer/` **仅消费既有已承诺结构化输出的 CLI 导出**——即 `epoch history --json`、`epoch knowledge list` 结构化输出与 `epoch audit --export <jsonl>`；**严禁耦合未承诺 `--json` 的 `epoch diff`，严禁直接读取 `meta.sqlite` 私有内部表**。 |

- **共享测试夹具规范**：`fixtures/handover_trace_v1.jsonl` 归属 `contract_zone`，须覆盖正常贯通流及两个强制反例——**反例 N1**（`open` 后、`read` 前并发覆写，断言 `ReadSet` 记录 `read` 实际返回的新版本哈希）与 **反例 N2**（纪元写事务中途回滚，断言 `KnowledgeArtifact` 保持 `VALID`）。

---

## 4. 纯线性历史、PR 合入与回退规程

### 4.1 纯线性历史与三态门禁

- **`refs/heads/main` 线性历史铁律**：`main` 分支仅接受快进式单亲线性提交（`git rev-list --min-parents=2` 非空一律拦截），从源头杜绝合并提交（Evil Merge）绕过路径审计。
- **本人独占区直推**：拉取上游更新必须使用 **`git pull --rebase origin main`**（禁止 `git pull` 产生 merge commit）。
- **契约与跨区 PR 合入**：PR 必须由**提交人之外的另一名成员（异人审核）**针对最新 Commit 批准（`APPROVED`）后，统一采用 **Squash Merge** 合入 `main`；严禁使用普通 Merge Commit。
- **三态协同验证机制**：
  1. **本地 `pre-push`**：读取 `stdin` 逐行 refspec（`<local_ref> <local_oid> <remote_ref> <remote_oid>`），仅对推往 `refs/heads/main` 的更新执行线性历史校验与逐提交 `diff-tree` 路径校验，拦截任何越界提交（即便同一批次后续提交又撤回该修改）。
  2. **云端 `pull_request`**：放行契约/跨区 PR，自动执行分区互斥自检、受控 Markdown/Mermaid L1 门禁及条件激活的 Cargo 检查。
  3. **云端 `push` (`refs/heads/main`)**：拦截任何合并提交；若单亲提交触及 `contract_zone`、跨区或未分类路径，通过 GitHub API 核验其关联 PR 同时满足 `merged_at != null`、`base.ref == "main"` 且 `merge_commit_sha == sha`（合规返回 `0`，策略违规返回 `POLICY_VIOLATION` 退出码 `1`，API 异常返回 `VERIFICATION_API_ERROR` 退出码 `2`）。

### 4.2 故障回退铁律（目标 $\le 10$ 分钟恢复绿灯）

- **严禁 `git reset --hard` + `force-push`**（防止覆盖队友已提交记录）。
- 发现 `main` CI 变红后，立即通知暂停直推，定位坏提交 `<bad_sha>` 后统一使用 **`git revert <bad_sha>`**：
  - 仅涉本人独占区：由该区负责人本地 `git revert` 后快进推入 `main`；
  - 涉及 `contract_zone` 或跨区文件：切出 `hotfix/revert-<sha>` 分支发起紧急回退 PR，经确认后 **Squash Merge** 合入 `main`，保持云端 `main-push` 巡检绿灯自洽。

---

## 5. 推送前本地自检命令（Pre-Push Checklist）

新克隆或开机初始化后，先安装本地 Git `pre-push` 钩子：

```bash
bash .github/scripts/install_hooks.sh
```

每次提交或推送前，按场景执行以下本地自检：

```bash
# 1. 通用校验（分区配置互斥检查 + 文档 Markdown/Mermaid L1 门禁 + 条件 Cargo 检查）
python3 .github/scripts/ci_guard.py --mode pr --base origin/main --head HEAD

# 2. 模拟本地 pre-push 门禁（成员 A 设 EPOCH_ACTOR=A，成员 B 设 EPOCH_ACTOR=B）
printf "refs/heads/main %s refs/heads/main %s\n" "$(git rev-parse HEAD)" "$(git rev-parse origin/main)" \
  | EPOCH_ACTOR=A python3 .github/scripts/ci_guard.py --mode pre-push

# 3. Rust 代码区存在 Cargo.toml 后，推送前追加工具链自检
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
