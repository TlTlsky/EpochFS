# EpochFS 多 agent 协作规则

本仓库由 Codex、Antigravity、Claude 和其他编码 agent 共同开发。**Claude 是调度者**:拆任务、划分文件、安排顺序、审查结果。其他 agent 是执行者,按任务单工作。

- 本文件只约束 agent,不约束人类贡献者。
- 决定权从高到低:用户 Goudu 的决定 > 调度者的任务单 > 本文件 > 执行者自己的判断。正在操作你的人直接给出的指示与任务单冲突时,照人的指示做,并在任务 issue 里写明,让调度者重新安排。
- `main`、`titi` 分支上的旧版 `AGENTS.md`(分区表、`ci_guard.py`)属于早期实现,在当前代码上不适用。

## 1. 开工前必做

1. 执行 `git fetch origin` 和 `git remote set-head origin -a`,以 `origin/HEAD` 为基线。默认分支按日期命名,会更换;`main` 不是基线。
2. 确认你有任务单。没有任务单时,只能阅读、分析和提建议;操作者直接要求你改代码时可以改,但先查未关闭的 `[task]` issue,避开别人的独占文件。
3. 读完任务单列出的源码再动手。任务单与源码不符时,先在 issue 里指出,不要自行改题。

## 2. 任务如何流转

agent 之间不能直接通信,**GitHub issue 是唯一的任务板**。聊天记录、本地笔记和 agent 各自的记忆都不算数。

| 步骤 | 谁 | 做什么 |
| --- | --- | --- |
| 派发 | Claude | 建 issue,标题为 `[task] <目标>`,正文用第 6 节模板,写明执行者、基线 SHA 和独占文件 |
| 认领 | 执行者 | 开工前评论 `CLAIM <agent 名> <分支名> <基线 SHA>`。指名给别人的任务不能认领;未指名的,最早的 CLAIM 有效 |
| 进行 | 执行者 | 只改独占文件。需要改其他文件时停下,评论 `BLOCKED`,写明文件和原因,等调度者改任务单 |
| 交接 | 执行者 | 开 PR,正文写 `Refs #<issue>` 并按第 5 节填写。中途停工也要先推送分支,再评论 `HANDOFF` |
| 审查 | 见第 4 节 | 在 PR 上给出结论 |
| 合并 | Goudu 或其他有权限的人类 | agent 不合并 PR,除非 Goudu 明确要求 |

- 多个 agent 可能共用一个 GitHub 账号,所以每条评论开头都要写明自己的 agent 名,如 `[codex]`。
- 不能访问 GitHub 的 agent:由操作者把任务单粘贴给你;你把 CLAIM、BLOCKED 或交接内容原样输出,由操作者贴回 issue。
- 调度者只在被唤起时工作。发出 `BLOCKED` 后告诉你的操作者,不要空等,也不要自行扩大范围。

## 3. 分支与文件所有权

- 每个任务一个分支,命名 `<agent>/<issue 号>-<主题>`,例如 `codex/31-restore-preflight`。平台强制指定分支名时用平台的,并写进 CLAIM。
- 不直接推送默认分支和他人的分支,不 force-push。撤回已推送的改动用 `git revert`。
- 同一台机器上并行多个 agent 时,每个 agent 用独立的 `git worktree`。
- **同一文件同一时间只有一个任务可写**,以未关闭的任务单为准。
- 下列文件牵涉面大,只有任务单逐个点名才能改,且相关任务串行:
  - `crates/epochfs-core/src/` 下的 `intercept/ops/`、`runtime.rs`、`version/`、`model.rs`、`wal_meta/`(含 `recovery/`、`sqlite/`)
  - `Cargo.toml`、`crates/*/Cargo.toml`、`Cargo.lock`、本文件
- 不顺手重构,不格式化任务以外的文件。提交后 `cargo fmt --all --check` 必须通过(CI 会查)。

## 4. 审查与分歧

- 作者不能审自己的 PR。执行者的 PR 由 Claude 审;Claude 的 PR 由 Claude 指定另一个 agent 审。
- 触及第 7 节红线的 PR,还要由作者和 Claude 之外的第三个 agent 审一次。没有第三个 agent 可用时,在 PR 里写明,由 Goudu 决定。
- 审查意见必须附证据:能失败的测试、可复现的操作序列,或源码位置。分清"实测"和"推断"。
- 有分歧时,双方各在 issue 或 PR 里陈述一次并附证据,由 Claude 裁定。涉及目标、对外行为或 on-disk 格式的分歧,或执行者仍认为裁定会损坏数据时,停工并交 Goudu 决定。

## 5. 提交与交付

- commit 的 author 和 committer 用操作者本人的 git 身份。不写 agent 署名、`Co-Authored-By` 或会话链接。
- 提交前运行:

  ```bash
  cargo clippy --workspace --all-targets --locked -- -D warnings
  cargo test --workspace --locked
  # 改动 FUSE、并发、恢复或 Git 共存时追加(需要 /dev/fuse 和 ext4):
  bash scripts/test_all.sh --quick --output-dir /tmp/epochfs-regression
  ```

  `test_all.sh` 不带 `--output-dir` 会覆盖仓库里已提交的评测证据 `eval/raw_results/regression_full/`。
- 不要执行 `epochfs agent config agents-md --out AGENTS.md`:它会直接覆盖本文件。
- PR 正文(也是 `HANDOFF` 的格式):

  ```
  结果:相对任务单的目标,完成了什么
  不变量:逐条说明如何保持
  验证:运行的命令和结果;性能改动附基线、p50/p99 和样本数
  未验证:没跑的测试、没覆盖的平台或故障模型
  遗留:下一个接手者需要知道的事
  ```

## 6. 任务单模板

没有的项写"无",不要省略。

```
执行者:codex / antigravity / 其他 / 未指名
基线:<SHA>
独占文件:允许修改的完整路径
依赖:必须先合并的 issue 或 PR
目标:一句话,写可观察的结果
范围:涉及的模块和符号;明确不改什么
故障模型:进程崩溃 / 断电 / 并发会话 / 无
不变量:改完必须始终成立的条件
约束:lock ordering、on-disk 格式兼容、公开接口
验收:能失败的测试或指标,附基线数值
交付:PR / 报告;说明未验证的部分
```

修 bug 先提交能复现问题的 regression test,再改实现。

## 7. 工程红线

以下均已对照第 2、3 阶段集成后的源码(分支 `upgrade/final`)。需要突破任何一条时,先发 `BLOCKED`。

1. **提交点**:`Journal::commit_batch` 先写完所有帧并对日志执行 fsync(v2 是 `wal.log`,v3 是 `wal/v3/` 的当前段),再物化到 SQLite。fsync 之前失败,该批事件不得生效;之后失败,必须能重放。
2. **`lower_dir` 不受 WAL 先行保护**:封口和删除会先改 `lower_dir`,后提交事件。改这类路径时,必须说明事件提交失败后如何补偿。现有约定:引擎停写后,改动在碰 `lower_dir` 之前就返回 EROFS(`ensure_accepts_changes`);已改动却没提交时,保留 `recovery/<branch>.mounted` 或写 `.needs_sync`,由下次挂载对齐。两个标记都不存在时,挂载会把差异当作离线改动记入历史,所以漏标记等于把半成品写进历史。
3. **`meta.db` 不可随意删除**:基线树、ReadSet、claim 和 CAS 墓碑只写进 SQLite,v2 无法由 `wal.log` 重建。v3 可由快照加日志重建,但最后一次快照之后的 ReadSet 和 claim 会丢。
4. **WAL 尾部**:`TailState::Torn` 可以截断,`TailState::Corrupt` 必须拒绝并报告,两者不能合并处理。干净卸载封条覆盖范围内的坏帧一律算损坏,校验必须在 `Journal::open` 之前。
5. **lock ordering**:`wal/gc.lock` → 分支锁 → `wal/snapshot.lock`(只 try,从不等待)→ `inner` → `pending_readsets` → `journal` → `wal/commit.lock`。持有 `journal` 时不得再取 `inner`。FUSE 操作在引擎锁之前依次取:restore barrier(读)→ 会话 inode 锁 → 句柄状态 → path/inode 锁 → 可写句柄的 slot。同一线程不得两次取 restore barrier 的读锁(debug 构建会 panic)。`RequestTurns` 的锁是叶子锁;请求线程只在回复之后、不持有任何锁时才停在那里,所以每个 `Filesystem` 方法的第一行必须是 `let _turn = self.fence.turns().begin(req.pid());`。新增的锁要写明在其中的位置。
6. **路径锁和 inode 锁**:一次操作所需的锁通过 `ConcurrencyManager::acquire` 或 `acquire_with_modes` 一次取齐,由它统一排序。已持有时不要在同一线程再次获取相同的键,否则会自死锁。
7. **内核缓存失效**:向 `/dev/fuse` 写通知时,不得持有 core 锁或 registry 锁。
8. **单一实现**:`tree_root` 的字节格式只在 `wal_meta/tree_root.rs`,事件倒放只在 `wal_meta/unwind.rs`。不要再写第二份;改格式或新增 `OpKind` 时先看 `s2_1_tests.rs` 的 golden 测试。
9. **on-disk 格式**:改动 WAL 帧、SQLite schema 或 CAS 布局,要先有 Goudu 批准的兼容或迁移方案。v2 与 v3 并存,格式见 `docs/format-v3.md`;改动要在两种工作区上都测。
10. **多查询读取**:守护进程会随时提交,所以从 `meta.db` 用几条查询拼出一个结果时,放进同一个读事务(`MetaDb::read_consistently`)。
11. **落盘顺序**:清除 `.mounted`、`.needs_sync` 或提交新分支之前,先让工作文件落盘(`fsutil::sync_filesystem`),否则断电后会把空文件当成离线改动。

用词:写清 visible(别的进程能看到)还是 durable(崩溃后还在);checkpoint 要注明是用户检查点还是 SQLite 的;`Prepare/Commit` 帧是单日志事务,不是 2PC;`epochfs gc` 是可达性扫描,不是引用计数。
