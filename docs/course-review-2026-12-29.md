# EpochFS 课设与比赛项目审查报告

本轮审查针对分支 `2026-12-29` 的 [`bc36495`](https://github.com/TlTlsky/EpochFS/commit/bc36495fbd6464a76e3df8ef93abe0731ab01700)，于 2026-12-30 完成。下文代码链接固定在该提交。本文只记录问题与验收条件，未包含修复。

**建议验收前先处理恢复与分支隔离。** 部分路径恢复报错后可能已删掉选中的文件，网页可能向后端提交与预览不同的版本，子分支恢复权限还可能改动父分支。这三项会直接影响演示时的工作区。

## 问题索引

共 12 项有复现证据的发现。P1 建议在验收前修复，P2 按使用场景安排。涉及跨分支交接或自定义二进制评测时，建议提前处理 E08 和 E11。另有 [2 项 Windows 静态风险](#windows-checks) 待实机核对，未计入总数。

| 编号 | 优先级 | 模块 | 现象 |
| --- | --- | --- | --- |
| [E01](#e01) | P1 | 恢复 | 部分路径恢复失败，已选文件却被删除 |
| [E02](#e02) | P1 | 网页恢复 | 预览显示 A，确认请求却要求恢复 B |
| [E03](#e03) | P1 | 分支隔离 | 子分支恢复权限，父分支也失去执行权限 |
| [E04](#e04) | P1 | 历史保留 | 其他分支插入一次写入，就会改变本分支的回收范围 |
| [E05](#e05) | P1 | 历史派生 | 从已回收历史创建分支，回执成功却缺少文件 |
| [E06](#e06) | P1 | 交接结论 | 内容改回原样后，旧包让过期结论重新通过 |
| [E07](#e07) | P1 | Windows 归因 | A 请求删除，日志却可能记在只读的 B 名下 |
| [E08](#e08) | P2 | 交接分支 | 指定 feat 挂载点，默认仍按包来源 main 验收 |
| [E09](#e09) | P2 | 交接分支 | 拼错分支名也能导出并严格通过空交接包 |
| [E10](#e10) | P2 | Linux 兼容性 | 只读打开并要求截断，仍保留旧数据 |
| [E11](#e11) | P2 | 评测版本 | 同一轮评测可能选用不同版本的程序 |
| [E12](#e12) | P2 | 评测统计 | 中断后单独汇总，可能把加速写成减速 |

## 测试范围与结果

Linux 测试在 Ubuntu 26.04 / WSL2 上运行，使用 ext4、真实 FUSE 挂载、Rust 1.100.0 和 Python 3.14.4。采用调试构建和临时工作区。补充用例包含真实命令、库级测试、模拟接口和合成统计输入，具体方式见各项说明。

| 原有检查 | 结果 | 范围 |
| --- | --- | --- |
| Rust 工作区测试 | 每轮 450/450 | 2 轮，均无失败或忽略 |
| Python 测试 | 每轮 45/45 | 2 轮 |
| E1 兼容性 | 6/6 | 含静态程序、工具链、Git 共存与边界探测 |
| E5 并发 | 15/15 | 5 个场景各 3 轮 |
| 进程中止与恢复 | 15/15 | 5 个 SIGKILL 场景各 3 轮，未验证硬件掉电 |
| 双进程管道 | 6/6 | 属性缓存 1 秒 |
| Clippy | 通过 | 工作区所有目标，警告视为错误 |
| 格式检查 | 未通过 | `cargo fmt --all -- --check` 检出 17 个文件有差异 |

首次运行 E1 时，测试辅助程序被命名为 `patcher`，与项目断言要求的 `static_patcher` 不符，因此兼容性检查和产物校验失败。按项目要求重新命名后，6 项检查与 4 份产物校验全部通过。表中各套件存在重叠，不能相加计算总用例数。

**交接校验口径**　E06、E08、E09 中的 `--strict-tree` 用于 CLI。MCP 调用 `handoff_verify` 时使用默认校验方式，以 `structuredContent.exit_code` 和对应结果字段为准。

**复现注意事项**　请在可丢弃的副本中使用合成文件，尤其是恢复、历史清理和分支派生场景。每次核对命令退出码、磁盘内容和数据库状态。检查 `fsck --check-only --verify-content` 时，同时查看 `warnings` 和 `lower_sync.drifted_paths`，仅凭 `ok=true` 无法排除工作树与元数据不一致。

## P1 · 建议验收前修复

<a name="e01" id="e01"></a>

### E01 · 部分路径恢复失败，已选文件却被删除

**复现条件**（真实 FUSE + 离线 CLI）　在检查点 clean 保存 `d/f`。随后把目录 d 换成普通文件，新建 `x.txt`。执行 `epochfs restore --mount <挂载点> clean --paths d/f,x.txt`。离线时将 `--mount <挂载点>` 改为 `--state-dir <状态目录>`，分别测试在线、离线及是否加 `--force`。

**观察结果**　4 种组合都返回 1，提示 d 应为目录。选中的 `x.txt` 已被删除，`d/f` 没有恢复。`fsck` 检出 1 条路径不一致，同时给出 `ok=true`。只选 `d/f` 时失败但无漂移，改选整个 d 和 `x.txt` 成功且无漂移。未证明文件永久丢失。

**原因与影响**　父路径只检查是否存在。恢复先清理文件，再发现父目录冲突。日志记录 Abort 没有撤销已发生的磁盘变更。

**建议与验收**　删除前检查所有祖先目录类型。执行失败时撤销已完成的步骤。要求 4 个失败场景下磁盘与元数据保持原样，并保留两组对照。

**代码定位**　[version.rs:1934-1942](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L1934-L1942) · [version.rs:2485-2521](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L2485-L2521) · [version.rs:2757-2772](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L2757-L2772) · [journal.rs:325-332](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/wal_meta/journal.rs#L325-L332)

<a name="e02" id="e02"></a>

### E02 · 预览显示 A，确认请求却要求恢复 B

**复现条件**（Edge 原版页面 + 模拟接口）　先预览 A，再点 B。在 B 尚未返回时确认。另测先收到 B 再收到 A、请求失败及中途切换分支。

**观察结果**　Edge 加载项目原版 HTML、CSS 和 JavaScript，模拟接口捕获 `POST /api/restore` 的请求体。下表对比预览和实际提交目标。另用 Node 模拟 B 请求失败，此时页面仍显示 A，确认却提交 B。没有调用真实恢复接口。

| 预览顺序 | 确认时可见的预览来源 | 实际请求中的分支与版本 |
| --- | --- | --- |
| 仅预览 A | main / A | main / A |
| A 已显示，B 尚未返回 | main / A | main / B |
| B 先返回，A 后返回 | main / A | main / B |
| 等待 A 时切换到 feature | main / A | feature / A |

**原因与影响**　开始预览时已更换待提交名称，旧预览仍可点击。提交时又读取当前分支。服务端使用请求中的分支和版本。

**建议与验收**　将分支、检查点和版本绑定到已确认的预览。等待、失败或切分支时禁用确认，丢弃过期响应。每次提交须与屏幕显示一致。

**代码定位**　[app.js:996-1009](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-cli/assets/ui/app.js#L996-L1009) · [app.js:1021-1047](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-cli/assets/ui/app.js#L1021-L1047) · [app.js:1207-1213](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-cli/assets/ui/app.js#L1207-L1213) · [cmd_ui.rs:1867-1912](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-cli/src/cmd_ui.rs#L1867-L1912)

<a name="e03" id="e03"></a>

### E03 · 子分支恢复权限，父分支也失去执行权限

**复现条件**（Rust 核心库 · Unix 硬链接）　父分支在 `0644` 时创建检查点，文件改成 `0755` 后派生子分支。仅对子分支恢复旧检查点，文件内容一直相同。

**观察结果**　3 次试验都看到父子文件同时变回 `0644`，共用同一 inode。父分支数据库却仍为 `0755`。父分支里的脚本可能无法直接执行。

**原因与影响**　文件内容相同时，恢复直接改变共享文件的权限，跳过了写时复制。

**建议与验收**　对多重硬链接先复制再改权限。父分支磁盘和数据库都应为 `0755`，子分支二者均应为 `0644`，并覆盖无共享的对照。

**代码定位**　[version.rs:2605-2610](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L2605-L2610) · [version.rs:2941-2989](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L2941-L2989) · [fsutil.rs:307-315](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/fsutil.rs#L307-L315)

<a name="e04" id="e04"></a>

### E04 · 其他分支插入一次写入，就会改变本分支的回收范围

**复现条件**（Rust 核心库 · 配对对照）　在 `main` 分支向同一文件依次写入 A、B、C。设置 `branch=main`、`keep_events=2`、`grace_secs=0`。只改变 side 的写入顺序，使 main 最后两次写入的全局序号分别是 3、4 或 3、5。

**观察结果**　连续时保留 A。穿插后，倒数第二次 main 写入引用的旧内容 A 被回收，留下 Gc 删除标记。3 次一致，当前文件 C 不受影响。

**原因与影响**　代码以最大序号减 N 作为界限。全局序号差不能代表目标分支上最近的 N 条事件。

**建议与验收**　按目标分支倒序取实际 N 条记录，保护前后内容和跨分支活跃引用。覆盖 N 为 0、超过历史长度以及分支穿插。

**代码定位**　[gc.rs:25-32](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/security_gc/gc.rs#L25-L32) · [gc.rs:108-114](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/security_gc/gc.rs#L108-L114) · [gc.rs:128-143](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/security_gc/gc.rs#L128-L143) · [gc.rs:235-245](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/security_gc/gc.rs#L235-L245)

<a name="e05" id="e05"></a>

### E05 · 从已回收历史创建分支，回执成功却缺少文件

**复现条件**（Rust 核心库 · 磁盘与数据库对照）　写入 A、B、C 后按策略正常回收较旧历史，分别从仍可用的 `@seq:2` 和内容已回收的 `@seq:1` 派生分支。此项独立于 E04。

**观察结果**　`@seq:2` 能读到 B。`@seq:1` 返回成功，目录里没有 f，数据库却仍登记 f 和内容 A。离线核验报告 `ok=true`、`drifted_paths=1`。3 次一致。

**原因与影响**　落盘前过滤了已回收的对象。提交时又按父分支原序号重建完整目录树，写盘与数据库使用了不同清单。

**建议与验收**　创建前检查缺失对象，明确拒绝不完整版本。如允许部分派生，应列明跳过项，保证落盘、数据库与重放使用同一份清单。

**代码定位**　[version.rs:2204-2211](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L2204-L2211) · [version.rs:2281-2291](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L2281-L2291) · [sqlite.rs:1780-1808](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/wal_meta/sqlite.rs#L1780-L1808)

<a name="e06" id="e06"></a>

### E06 · 内容改回原样后，旧包让过期结论重新通过

**复现条件**（真实 CLI + MCP）　读取 A 并登记 `clm-1`，导出当时有效的交接包。写成 B 后执行 `fsync`，再改回 A 并再次执行 `fsync`。确认历史里有两条独立写入事件，期间不重新读取或登记。比较 `claim verify` 和 `handoff verify --strict-tree`。

**观察结果**　同一工作区同一分支，原结论为 `Stale`，退出码 3。旧交接包却返回 `Accept / Fresh`，退出码 0。MCP 的 `claim_check` 和 `handoff_verify` 也给出同一组结果。比赛文档第 8 页 §3.4.2 明确要求改回原文也不能自动恢复旧结论。

**原因与影响**　查询原结论时保留了过期状态，交接校验却只看导出时的状态和当前内容。相同字节无法证明中途未失效。

**建议与验收**　同工作区同分支核对原结论身份和持久化状态，区分导出时状态和当前状态。A→B→A 后旧包仍应拒绝，重新阅读并新建结论的新包才可通过。

**代码定位**　[readset.rs:704-734](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/readset.rs#L704-L734) · [readset.rs:791-802](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/readset.rs#L791-L802) · [sqlite.rs:991-994](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/wal_meta/sqlite.rs#L991-L994) · [readset_claims.rs:971-987](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-cli/tests/readset_claims.rs#L971-L987) · [方案规划书.md:876-878](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/docs/%E6%96%B9%E6%A1%88%E8%A7%84%E5%88%92%E4%B9%A6.md#L876-L878)

<a name="e07" id="e07"></a>

### E07 · A 请求删除，日志却可能记在只读的 B 名下

**复现条件**（WinFsDispatcher 进程内 · WSL）　两个视图持有同一文件。A 发起延迟删除，B 只读打开。只交换关闭顺序，核对最终 Unlink 事件。

**观察结果**　4 组配对中，A 最后关闭时记为 `agent:a / s-a`，B 最后关闭时记为 `agent:b / s-b`。两者均标为 L3、MountView。原生 WinFsp 回调仍待实机确认。

**原因与影响**　共享锁表只登记待删状态。最后关闭句柄时使用了关闭者的身份，丢失了发起删除的身份。

**建议与验收**　登记待删时保存发起视图、会话与工具信息，取消时清理。用 Windows 原生挂载复测交换顺序、取消和再次请求。

**代码定位**　[dispatcher.rs:536-552](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-win/src/dispatcher.rs#L536-L552) · [dispatcher.rs:1904-1919](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-win/src/dispatcher.rs#L1904-L1919) · [dispatcher.rs:1953-1980](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-win/src/dispatcher.rs#L1953-L1980) · [ops.rs:1218-1229](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/intercept/ops.rs#L1218-L1229)

## P2 · 按使用场景安排

<a name="e08" id="e08"></a>

### E08 · 指定 feat 挂载点，默认仍按包来源 main 验收

**复现条件**（真实 CLI + MCP · 默认规则需明确）　在 main 导出依赖 foo 的包，挂载已修改 foo 的 feat。严格校验同一个包，再显式传 `--branch feat`。

**观察结果**　默认返回 main、Accept / 0。显式指定后返回 feat、Reject / 3。MCP 也如此。回执含实际分支，但未提示不一致。规划书写明比对当前分支，命令帮助未规定冲突时的优先顺序。

**原因与影响**　检测到挂载分支后只刷新数据，校验仍回退到包内分支。用户容易把来源分支通过当成目标分支也通过。

**建议与验收**　分支不同时要求明确选择，或规定显式分支优先，其次挂载分支，最后包来源。测试同分支、不同分支和无挂载。

**代码定位**　[cmd_handoff.rs:153-178](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-cli/src/cmd_handoff.rs#L153-L178) · [readset.rs:645-669](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/readset.rs#L645-L669) · [方案规划书.md:860](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/docs/%E6%96%B9%E6%A1%88%E8%A7%84%E5%88%92%E4%B9%A6.md#L860)

<a name="e09" id="e09"></a>

### E09 · 拼错分支名也能导出并严格通过空交接包

**复现条件**（真实 CLI + MCP）　工作区只有 main 和 feat。用 `--branch mian` 导出，再用 `--strict-tree` 校验生成的包。

**观察结果**　返回 0、Accept / Fresh、`tree_root_match=true`。读取清单、结论和警告均为空。

**原因与影响**　导出与验证没有先确认分支存在，把不存在的分支当作真实空树。

**建议与验收**　导出和验证都先查分支。缺失分支应报错，真实空分支按约定处理，保留两组对照。

**代码定位**　[readset.rs:598-599](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/readset.rs#L598-L599) · [readset.rs:645-669](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/readset.rs#L645-L669) · [readset.rs:759-767](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/readset.rs#L759-L767) · [sqlite.rs:1934-1954](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/wal_meta/sqlite.rs#L1934-L1954)

<a name="e10" id="e10"></a>

### E10 · 只读打开并要求截断，仍保留旧数据

**复现条件**（WSL2 ext4 对照真实 FUSE）　用 `O_RDONLY | O_TRUNC` 打开内容为 abc 的文件。属性缓存与合并窗口分别为 0/0、1000/200 毫秒，另测 `O_RDWR | O_TRUNC`。

**观察结果**　本机 ext4 变成 0 字节。EpochFS 两种配置下都能读到 3 字节 abc，卸载后也相同。读写模式能正常截断。这里只记录本机 Linux 差异。

**原因与影响**　FUSE 将 O_TRUNC 识别为写入，核心按访问模式进入只读分支，重新打开时丢失截断标记。

**建议与验收**　与目标 Linux 行为对齐，或对不支持的组合明确报错。回归同时检查读取结果、磁盘长度和历史事件。

**代码定位**　[fuse_fs.rs:449-455](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-linux/src/fuse_fs.rs#L449-L455) · [ops.rs:387-407](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/intercept/ops.rs#L387-L407)

<a name="e11" id="e11"></a>

### E11 · 同一轮评测可能选用不同版本的程序

**复现条件**（脚本调用链 + 程序路径解析）　将 `EPOCHFS_BIN` 指向自选程序。在临时目录同时提供默认路径与自选路径，执行公共解析器，核对 `eval_all.sh` 各阶段的实参。

**观察结果**　E2、E3/E4、E6 走默认 `target/release/epochfs`，缓存与 Shadow Git 传入自选路径。使用同一份调试程序创建两个路径，验证了路径选择，没有实际混跑两个版本。

**原因与影响**　顶层按自选程序判断是否跳过构建，却未把路径传递给全部阶段。公共解析器也未读取该变量。

**建议与验收**　集中解析一次，各阶段统一使用。补齐 E2 参数，核对 MCP 配套程序。分阶段记录实际路径与文件摘要，汇总前核对一致性。

**代码定位**　[`eval_all.sh`:192-230](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/eval_all.sh#L192-L230) · [`eval_all.sh`:248-254](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/eval_all.sh#L248-L254) · [eval_lib.py:276-295](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/eval_lib.py#L276-L295) · [bench_attribution.py:1225](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/bench_attribution.py#L1225) · [bench_perf_storage.py:1404](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/bench_perf_storage.py#L1404) · [bench_scaling.py:996](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/bench_scaling.py#L996)

<a name="e12" id="e12"></a>

### E12 · 中断后单独汇总，可能把加速写成减速

**复现条件**（合成样本 + 原版统计程序）　计划 5 轮，第 2 轮只完成缓存开启组。输入未缓存 [100] 毫秒、缓存 [50, 350] 毫秒。单独执行 `calc_stats.py` 汇总。

**观察结果**　表内样本数为 1 和 2，标题却标实测 5 轮，并给出 100 ÷ 200 = 0.50 倍。唯一共同轮为 100 ÷ 50 = 2.00 倍。重新汇总结果相同。单轮不能支持性能结论。

**原因与影响**　逐组落盘后，使用计划轮数标记实测轮数，又比较不同轮次的均值。合成反例不能证明此前正式报告受影响。

**建议与验收**　区分计划、完成和可配对轮数。未完成时突出标记，暂停给出总加速结论，或明确仅按共同轮次计算。补测缺轮、重复轮和完整轮。

**代码定位**　[bench_metadata_cache.py:78-94](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/bench_metadata_cache.py#L78-L94) · [`calc_stats.py`:1027-1061](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/calc_stats.py#L1027-L1061) · [`calc_stats.py`:1438-1457](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/scripts/calc_stats.py#L1438-L1457)

<a name="windows-checks" id="windows-checks"></a>

## Windows 待实机验证

以下两项依据静态代码检查提出。尚未使用原生 Windows、WinFsp 和 NTFS 验证。E07 已在进程内调度器复现，仍需独立验证操作系统回调路径。

### W1 · 只读属性可能未被恢复

非 Unix 平台会把只读文件记成 `0444`，但用于写回模式的辅助函数在该平台不执行权限变更。建议在 NTFS 上分别验证分支复制、同内容恢复与不同内容恢复，核对只读属性和数据库记录。

**代码定位**　[staging.rs:961-975](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/staging.rs#L961-L975) · [version.rs:2605-2614](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L2605-L2614) · [version.rs:3095-3102](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/version.rs#L3095-L3102) · [fsutil.rs:294-315](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/fsutil.rs#L294-L315)

### W2 · 文件同步重试可能丢失错误

非 Unix 路径首次同步被拒后，即使可写重开失败或二次同步失败，函数也可能返回成功。建议模拟重开失败和二次同步失败，再通过原生 WinFsp 验证调用者收到的状态。需要区分可忽略的只读句柄错误和实际写入失败。

**代码定位**　[backing.rs:251-266](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/intercept/backing.rs#L251-L266) · [ops.rs:2600](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/intercept/ops.rs#L2600) · [ops.rs:3956](https://github.com/TlTlsky/EpochFS/blob/bc36495fbd6464a76e3df8ef93abe0731ab01700/crates/epochfs-core/src/intercept/ops.rs#L3956)

## 回归验收

1. 在修复前记录触发条件、实际结果和正常对照。修复后用同一输入重复运行，按各项验收条件核对结果。
2. 对恢复、回收和分支派生，额外检查重新打开工作区后的文件清单、内容、权限及数据库状态是否一致。
3. 对交接结论同时核对 CLI 与 MCP。对评测脚本记录实际程序路径、版本、完成轮次和可比较轮次。
4. 在 [Linux 测试环境](ENVIRONMENT.md) 下重跑原有回归。Windows 相关项按 [Windows 平台说明](WINDOWS.md) 补做原生验证。

本次未重跑完整性能对比。E11 仅验证程序选择，E12 使用合成样本，二者不能直接推断已有正式实验受到影响。
