## 1. 变更摘要与关联 Issue

- **关联里程碑**：`M1` / `M2` / `M3` / `M4` / `M5`（请保留对应项并补充 Issue 编号：`#<id>`）
- **分支来源**：`contract/<topic>` / `feat/<topic>` / `hotfix/revert-<sha>`
- **变更概要**：简要说明本次改动解决的问题、输入输出变化及验证结果。

---

## 2. 变更所属分区勾选（对照 `.github/zone_ownership.json`）

- [ ] `contract_zone`（核心契约 / `Cargo.toml` / `Cargo.lock` / `schema.sql` / `types.rs` / `traits.rs` / `fixtures/` / `.github/` / `AGENTS.md` / `README.md` / `docs/00~05`）
- [ ] `zone_a`（成员 A `@TlTlsky` 独占区）
- [ ] `zone_b`（成员 B `@partner-b` 独占区）
- [ ] `unclassified`（新目录或未纳入分区表的新路径，需同步评估并更新 `.github/zone_ownership.json`）

---

## 3. 跨模块契约与 Schema 影响核查（`H-01 ~ H-04` / `schema.sql`）

> 如触及以下任一项，必须在 PR 描述中写明兼容影响与对应测试夹具断言：

- [ ] 不涉及 `H-01 ~ H-04` 运行期交接契约及 `crates/epoch-core/src/schema.sql`
- [ ] **触及 `H-01`**（`read` 返回实际字节定版本、`read_at_epoch: Option<u64>` 未封存窗口语义、`hash_verified` 降级与知识绑定禁令）
- [ ] **触及 `H-02`**（同一 SQLite WAL 写事务内 `COMMIT` 前同步失效更新与回滚保持 `VALID`）
- [ ] **触及 `H-03`**（敏感文件拒绝明文入 CAS、`restore` 保留本地提示、`fork` 跳过拷贝提示）
- [ ] **触及 `H-04`**（统一故障注入环境变量 `EPOCH_FAULT_POINT`，或 `epoch history --json` / `epoch knowledge list` / `epoch audit --export` 结构化契约）
- [ ] **触及 `crates/epoch-core/src/schema.sql`**（需核对 `docs/02`、`docs/03` 及共享夹具 `fixtures/handover_trace_v1.jsonl` 一致性）

---

## 4. 评测过滤规则披露声明（Benchmark & Filter-Profile Compliance）

- [ ] 本次变更不涉及基准评测脚本、挂载过滤规则或跑分数据
- [ ] 若涉及 `scripts/`、`benches/` 或挂载过滤参数（如 `epoch mount --filter-profile build-bypass` 跳过 `target/`、`__pycache__/` 等高频派生目录），已确认所有实验结果与报告均**并列披露完整过滤规则与对照基线**，绝不隐藏过滤条件或选择性报喜

---

## 5. 线性历史 Squash Merge 与异人审核签字（Peer Review Sign-Off）

> [!IMPORTANT]
> GitHub 原生 `CODEOWNERS` 双 Owner 仅要求任一人批准即可通过系统门禁，因此**必须由提交人之外的另一名团队成员完成异人审核（Peer Review）**并确认最新 Commit 后，采用 **Squash Merge** 合入 `main`（严禁 Merge Commit）。

- [ ] 已执行本地检查 `python3 .github/scripts/ci_guard.py --mode pr --base origin/main --head HEAD` 通过（若含 Rust 工程已通过 `cargo fmt --check` / `cargo clippy` / `cargo test`）
- [ ] 确认本次合入方式为 **Squash Merge**（保持 `refs/heads/main` 纯线性单亲历史，无合并提交）
- [ ] **异人审核签字（PR 提交人与审核人不得为同一人）**：
  - **PR 提交人（Author）**：`@___`
  - **异人审核人（Reviewer，须对最新 Commit 提交 `APPROVED`）**：`@___`
  - **审核确认**：[ ] 审核人已核验 `.github/zone_ownership.json` 边界、`H-01 ~ H-04` 语义一致性与测试覆盖，同意以 Squash Merge 合入 `main`
