# 图形工作台接口（`epochfs ui`）

给写页面的人看。这里只写新增和改动的接口；字段只增不减，旧页面照常工作。实现在 `crates/epochfs-cli/src/cmd_ui.rs`、`cmd_ui/timeline.rs`、`cmd_ui/merge.rs`，测试在 `crates/epochfs-cli/tests/ui_api.rs`。

## 通用约定

- 省略 `branch` 时用启动时的默认分支。时间都是纳秒整数（`*_ns`），序号都是整数。
- `*_ns` 超过 JavaScript 能精确表示的整数，只用来显示和画图，不要拿来做相等比较；判断先后用 `seq`。
- POST 必须带 `X-EpochFS-UI-Token`，并且同源；否则返回 403。`Host` 不是本机地址时，GET 也返回 403。
- 出错时的内容是 `{"ok": false, "error": "中文说明", "code": "…"}`，`code` 不一定有。

| 状态 | `code` | 含义 | 页面该做什么 |
|---|---|---|---|
| 400 | `PREVIEW_REQUIRED` | 恢复或裁决没带 `preview_token` | 页面的错误，先预览 |
| 400 | 无 | 参数或字段不合法 | 显示 `error` |
| 403 | 无 | 令牌无效、来自别的网站 | 提示刷新页面 |
| 404 | 无 | 检查点、冲突或分支不存在 | 重新读取列表 |
| 409 | `PREVIEW_STALE` | 用户看过之后内容变了，**什么都没有执行** | 停用确认键，重新读取，让用户再看一遍。不能自动重试 |
| 409 | `ACTIVE_WRITABLE_HANDLES` | 有程序正开着文件写 | 提示关闭，或让用户选择 `force` |
| 409 | `CONFLICT` | 其他冲突，例如已经裁决过 | 显示 `error`，重新读取 |
| 409 | `MERGE_BUSY` | 已有一次合并或预览在进行 | 等它结束 |

## 轮询：`GET /api/pulse?branch=`

每 2 秒问这个，不要再轮询 `/api/overview`（它每次都扫描整个历史和内容库）。

```json
{"branch":"main","head_seq":87,"workspace_head_seq":91,"daemon_online":true,"views":4,
 "open_conflicts":2,"checkpoints":3,"claims":4,"stale_claims":3,
 "merge":{"id":2,"action":"preview","state":"running"}}
```

- `head_seq` 变大：这个分支有新事件，用 `/api/timeline?after_seq=` 取。`workspace_head_seq` 是所有分支合起来的。
- 其余数字变了：重新读对应的列表。`merge` 没有时为 `null`。
- 新写入要等合并窗口结束（默认 200 毫秒）才会出现，这是有意的：轮询不能打断合并写入。
- `stale_claims` 等数字和 `/api/overview` 一致。存储和锁的数据仍在 `/api/overview`，打开那一页时读一次。

## 事件：`GET /api/timeline`

| 参数 | 含义 |
|---|---|
| `branch` | `*` 表示所有分支 |
| `session`、`actor`、`op` | 完全匹配；`op` 如 `write`、`rename`、`merge` |
| `file` | 一个文件的完整路径。包括改名的两端，以及动过它的恢复和合并。不跟踪改名前的旧名 |
| `before_seq` | 取它之前的事件 |
| `after_seq` | 取它之后的事件。不能和 `before_seq` 同时用 |
| `limit` | 默认 500，最多 2000 |

都不带时返回最新的一页。**事件总是按 `seq` 从小到大排列。**

```json
{"branch":"main","head_seq":87,"has_more":true,"next_before_seq":38,"next_after_seq":87,
 "events":[{"seq":77,"timestamp_ns":1798612860024000000,"branch_id":"main","op":"Write",
   "rel_path":"src/config.py","dst_path":null,"actor_id":"agent:claude-code",
   "session_id":"claude-payments","tool_name":"python3","trust_level":"L3","coalesced_count":1,
   "before_size":118,"after_size":131,"has_conflict":true,"conflict_id":"cfl-77","conflict_open":false}]}
```

- **往前翻**：把 `next_before_seq` 原样作为下一次的 `before_seq`，直到它是 `null`。带筛选时一次最多翻查 5 万条事件，所以**一页可能是空的却还有下一页**，只看 `next_before_seq`。
- **接新事件**：把 `next_after_seq` 原样作为下一次的 `after_seq`，`has_more` 为真就接着取。带筛选时，一页查看接下来的 `limit` 条事件，只返回其中符合的，也可能是空的。
- 有些事件多一个字段，说明它做了什么（`/api/history` 的事件也有）：

| 字段 | 内容 |
|---|---|
| `merge` | `source_branch`、`source_seq`、`target_seq`、`base_branch`、`base_seq`、`changed_paths`（个数）、`text_merged`（路径）、`resolved`（`[{rel_path, choice}]`）、`alerts`（个数）、`test`（`{command, exit_code}` 或 `null`，即没跑测试） |
| `restore` | `target_rev`、`target_branch`、`target_seq`、`paths`（空表示整体恢复）、`restored_files`、`deleted_files`、`changed_paths`（个数）。`target_seq` 之后、这个事件之前的改动就是被撤销的 |
| `resolution` | 裁决冲突：`conflict_id`、`conflict_seq`、`strategy`。它的 `op` 也是 `Restore`，但没有 `restore` 字段 |
| `fork` | `parent_branch`、`parent_seq` |
| `checkpoint` | `name` |

整体恢复和合并的 `rel_path` 是空字符串，改了哪些文件用 `/api/diff?seq=` 的 `restore_deltas`。

## 概览：`GET /api/timeline/summary?branch=&buckets=120`

决定画哪些会话、哪些文件，以及画整段历史的密度。覆盖最新的 2 万条事件。

```json
{"branch":"main","head_seq":87,"events_covered":87,"older_events_exist":false,
 "from_ns":1798606920024000000,"to_ns":1798614900030000000,"bucket_ns":66500000051,
 "buckets":[{"index":0,"start_ns":1798606920024000000,"events":3,"first_seq":1,"last_seq":3}],
 "sessions":[{"session_id":"claude-payments","branch_id":"main","actor_id":"agent:claude-code",
   "events":21,"first_seq":2,"last_seq":85,"first_ns":1798607640022000000,"last_ns":1798614180023000000}],
 "files":[{"path":"src/config.py","events":3,"first_seq":40,"last_seq":78,"first_ns":0,"last_ns":0}],
 "files_total":34}
```

- `buckets` 只列非空的格子，最多 500 格。要跳到某一格，用 `before_seq = last_seq + 1`。
- 同一个会话在两个分支上算两条。`files` 按最近改动排列，最多 500 个；改名算在新名字上，整体恢复和合并不计入。
- `older_events_exist` 为真时要告诉用户更早的没有算进来。

## 改动对比：`GET /api/diff`

参数不变：`seq=`（可加 `path=`），或 `from=&to=&path=`。改动在文件的哪个位置都会返回：先缩短很长的改动，再略去离改动远的未改动行。

- 最多 4000 行改动、1.2 万行未改动。改动分成很多处时名额均分，每处至少显示第一行；只有超过 4000 处时，最后那些才没有。每类行的文字约 4 MiB 封顶。
- 未改动的行不超过 1.2 万时全部返回，`omitted` 是空的。

| 新增字段 | 内容 |
|---|---|
| `omitted` | 没有返回的行。`row` 表示它们排在 `rows[row]` 之前，等于 `rows` 的长度时在最后；每个位置最多一条。例：`{"row":0,"changed":false,"left_start":1,"left_lines":7989,"right_start":1,"right_lines":7989}` |
| `omitted_changed_rows` | 已经比出来、但没有返回的改动行数 |
| `left_unread_bytes`、`right_unread_bytes` | 没有比较的字节数，里面有没有改动不知道 |

- `changed` 为假：略去的行两边完全相同。为真：其中有改动，或者没有比较过。
- `truncated` 只在可能漏掉改动时为真：`omitted_changed_rows` 或未比较的字节不为 0。只略去未改动的行时为假，但页面仍应写出略去了多少行。
- 首尾相同的部分不占名额。中间每边最多比较 8 MiB、20 万行，分块保存的文件（默认大于 64 MiB）只读开头 8 MiB。超出时 `added_lines` 等只算比较过的部分；分块文件的总行数也只算读到的部分。

## 改动行数：`GET /api/line-stats?seqs=77,78`

单独一个接口，因为要读出两个版本逐行比较。一次最多 200 个序号。先画图，再补行数。

```json
{"stats":[{"seq":77,"state":"ok","added":2,"deleted":0,"modified":1,"files":1},
          {"seq":80,"state":"binary","files":1}],
 "pending":[78]}
```

- `pending` 是这次没算完的，原样再问一次；每次至少算完一份比较，不会停在原地。
- 数字和 `/api/diff` 相同。`modified` 是成对的一删一增，总改动行数可以用三者之和。

| `state` | 含义 |
|---|---|
| `ok` | 有数字。改权限、改名、检查点是 0 |
| `partial` | 恢复或合并了多个文件，数字不含二进制、过大或读不到的那些 |
| `binary`、`too_large`、`unavailable` | 没有数字：二进制；文件超过 512 KiB 或一次改了超过 500 个文件；内容已被清理或从未保存 |
| `not_found` | 没有这个事件 |

没有数字时要画成“不知道”，不要当成 0 行。

## 冲突

`GET /api/conflicts` 新增参数 `texts=0`：不返回全文和差异，用来画列表和图。看某一条时再用 `conflict_id=` 取全文。每条新增：

| 字段 | 内容 |
|---|---|
| `preview_token` | 裁决时原样带回；已裁决的为 `null` |
| `current_is` | 文件现在是哪一份：`curr`、`prev`、`base`、`other`（冲突之后又被改过）、`deleted` |
| `current_hash`、`current_text` | `current_text` 只在未裁决且为 `other` 时有；二进制为 `null` |
| `omitted`、`truncated`、`added_lines` 等 | `sidecar_diff_rows` 的附加信息，含义和 `/api/diff` 相同。`sidecar_diff_rows` 也不再只有开头 4000 行 |
| `texts_truncated` | `{"base":false,"prev":false,"curr":false,"current":false}`。为真表示那份全文超过 2 MiB，只给了开头，不要拿它自己比较，改用 `sidecar_diff_rows` 或 `current_diff` |
| `current_diff` | 只在 `current_is` 为 `other`，且 `curr` 或 `current` 的全文被截断时有：左边是 `curr`，右边是文件现在的内容，格式同 `/api/diff` 的对比部分。其余为 `null` |
| `outcomes` | `{"prev": {"changes_file": true, "deletes_file": false}, "curr": …, "base": …}`；已裁决的为 `null` |
| `events` | 画两条线用：`base`、`prev` 是写出那一份的事件 `{seq, timestamp_ns, session_id}`；`prev_read_base`、`curr_read_base` 是两边第一次读到共同起点 `{after_seq, timestamp_ns}`。查不到为 `null`，v2 工作区的 `timestamp_ns` 也是 `null` |

**`current_is` 为 `other` 时，无论选哪一份都会丢掉冲突之后的改动，必须把 `current_text` 给用户看。**

`POST /api/conflicts/resolve`：

```json
{"branch":"main","conflict_id":"cfl-82","keep":"prev","force":false,"preview_token":"…"}
```

文件或冲突在用户查看之后变过，返回 409 `PREVIEW_STALE`。不带令牌返回 400 `PREVIEW_REQUIRED`。

## 恢复

**改动：`POST /api/restore` 现在必须带 `preview_token`**，否则返回 400 `PREVIEW_REQUIRED`。`paths` 不是由非空字符串组成的数组时返回 400，以前会被忽略而变成整体恢复。命令行和 MCP 不经过这个接口，不受影响。

整体恢复到检查点，沿用 `GET /api/checkpoints?preview_cp=<名称>`。恢复部分文件，或恢复到某个事件时，用：

```json
POST /api/restore/preview
{"branch":"main","rev":"@seq:41","paths":["src/config.py"]}

{"ok":true,"branch":"main","rev":"@seq:41","paths":["src/config.py"],"preview_token":"…",
 "affected_files":[{"rel_path":"src/config.py","delta_kind":"Modified","delta_kind_zh":"内容回退至检查点版本",
   "before_kind":"File","after_kind":"File","before_mode":420,"after_mode":420,
   "before_size":131,"after_size":118,"before_hash":"…","after_hash":"…","content":"ok"}]}
```

然后用**同样的 `branch`、`rev`、`paths`** 加上 `preview_token` 提交 `/api/restore`。

- `rev`：检查点名称、`@cp:名称`、`@seq:序号`，前面可以加分支名，如 `work@seq:41`。要撤销事件 N，恢复到 `@seq:N-1`（只对这个文件，要把 N 之后的改动一起撤掉时才合适）。
- `paths` 可以是目录，包含下面所有文件；省略或 `[]` 是整体恢复。
- 令牌对应这个目标、这些路径和当时的内容。别的文件变了不影响它。
- `delta_kind`：`RestoreDeleted` 找回、`DeleteExtra` 删除、`Modified` 退回、`ModeChanged` 改回权限、`TypeChanged` 换类型。
- `content`：`ok`；`purged` 内容已被清理，恢复时会跳过这个文件；`missing` 内容不在库里，多半会让整次恢复被拒绝。`GET /api/checkpoints` 的预览也有这个字段。
- `affected_files` 为空表示没有文件要变，应停用确认键。目录的增减不列出。

## 合并测试的输出

`GET /api/merge` 的 `job` 多了 `test_output`，测试运行中就能读到：

```json
{"test_command":"pytest -q","job":{"id":2,"action":"preview","state":"running","source":"work","target":"main",
  "test_output":{"text":"....F\n","truncated":false,"total_bytes":6}}}
```

- 没跑测试或还没有输出时为 `null`。标准输出和标准错误混在一起，只留最后 64 KiB，`truncated` 表示开头被省略。已去掉颜色控制符，已知格式的密钥会遮住。当纯文本显示，要转义。
- 是否通过看 `report.test`，不要从输出里猜。
- 测试命令仍然只能来自启动参数 `--merge-test`；请求里带命令会返回 400。

## 结论

`GET /api/claims` 的 `stale_reasons` 现在对每个变过的依赖各给一条，字段不变。以前只有最先让结论失效的那一条，它仍排在最前，也仍是 `stale_reason`。
