# EpochFS 中文图形工作台前端资源（`crates/epochfs-cli/assets/ui/`）

> 任务卡 **WHL-01**（王洪亮）交付的前端样式与页面原型；页面交互与 HTTP 服务端由 **WHT-06**（吴昊天）在 `cmd_ui.rs` / `app.js` 中接入。

## 文件说明

| 文件 | 内容 | 责任 |
| :--- | :--- | :--- |
| `styles.css` | 纯本地中文字体栈、顶部概览指标卡片、状态徽章（有效 / 已过期 / 待裁决冲突 / 已裁决）、响应式表格（≤720px 按 `data-label` 自动转卡片）、黄色断线重连告警横幅、并排差异高亮、打印友好样式 | 王洪亮（主）；Diff 样式与吴昊天共用 |
| `index.html` | 全中文工作台单页：顶部常驻概览栏与断线告警横幅（视图 1）+ 四个主标签页（视图 2 时间线与并排差异 / 视图 3 结论与过期溯源 / 视图 4 并发冲突与裁决 / 视图 5 检查点与自检）。文末内联演示脚本仅用于无后端的静态走查（样例数据、每 1 秒刷新、断线态模拟），不发起任何网络请求 | 王洪亮（顶部栏与样式）；页面骨架由吴昊天在接入 `app.js` 时接管 |
| `README.md` | 本说明 | 王洪亮 |

## 当前状态（2026-12-27）

- 已完成：CSS 全部样式 + 基于规划书 4.3 / 12 端点契约的静态页面原型，五视图中文文案、状态与线框均与《课程设计方案规划书》一致。
- 尚未接入：`epochfs ui` 子命令（`cmd_ui.rs`，含 `include_str!` 内嵌与 `--dev-assets` 热加载）及 `app.js` 真实数据绑定。后端合入后：
  1. `index.html` 保留结构与 class/id，移除文末「原型演示」内联脚本与页脚 `.demo-bar`，改由 `<script src="app.js"></script>` 驱动；
  2. `styles.css` 保持不变（`include_str!("../assets/ui/styles.css")` 内嵌）；
  3. 页面 `<meta name="epochfs-ui-token">` 可由服务端启动时注入 CSRF 令牌（预留，原型未使用）。

## 预览方式（无后端即可离线验收样式）

```bash
# 方式一：直接双击 index.html（file://，断网可用）
# 方式二：本地静态服务
python3 -m http.server 7878 --bind 127.0.0.1 --directory crates/epochfs-cli/assets/ui
# 浏览器：http://127.0.0.1:7878/        （#claims / #conflicts / #checkpoints 可直接定位标签页）
```

页面底部“原型演示”栏：点击【模拟查询服务中断】→ 顶部出现黄色断线横幅并冻结“上次成功刷新时间”；【恢复连接】或横幅内【重新连接】恢复在线态。浏览器本身断网（`offline` 事件）同样触发断线态。

## 页面元素与 `/api/*` 契约映射（供 `app.js` 对接）

| 区域 / 元素 | 数据来源 | 关键 id / class |
| :--- | :--- | :--- |
| 断线告警横幅 | `/api/overview` 请求失败 / 超时 | `#disconnect-banner`、`#banner-last-refresh`、`#btn-reconnect` |
| 概览栏（工作区/分支/状态/挂载入口/上次刷新） | `GET /api/overview`：`workspace_id`、`branch`、`daemon_online`、`views[]`、`stats`、`open_conflicts`、`stale_claims` | `#view-overview`、`#ov-workspace`、`#ov-branch`、`#ov-daemon-status`、`#ov-views`、`#ov-last-refresh` |
| 6 张指标卡片 | 同上 `stats.total_events / dedup_saving_pct / lock_wait_avg_us / lock_wait_max_us`、`open_conflicts`、`stale_claims` | `#m-total-events`、`#m-dedup-value`、`#m-lock-wait`、`#m-open-conflicts`、`#m-stale-claims`、`#m-active-views` |
| 时间线列表 + 筛选 | `GET /api/history`（`path/op/session/actor`、`seq` 降序） | `#event-list`、`#flt-path`、`#flt-op`、`#flt-session`、`#flt-actor`、`.event-card[data-seq]` |
| 事件详情 + 并排差异 | `GET /api/diff`：`is_binary`、`before_meta`、`after_meta`、`attribution`、`rows[]`（`left_lineno/left_text/right_lineno/right_text/change_kind`） | `#timeline-detail`、`.attr-grid`、`.diff-row--equal/modify/add/delete`、`.diff-cell--del/ins` |
| 结论列表 / 过期详情 / ReadSet | `GET /api/claims`、`GET /api/readsets`：`status`、`stale_reason`、`entries[]` | `#claims-table`、`#claim-detail`、`#btn-jump-stale-diff` |
| 冲突列表与并排对比 / 裁决 | `GET /api/conflicts`、`POST /api/conflicts/resolve`（`keep: prev|curr|base`） | `.conflict-list`、`#conflict-item-1`、`[data-resolve-keep]`、`#conflict-resolve-note` |
| 检查点 / 恢复 / 自检 | `GET/POST /api/checkpoints`、`POST /api/restore`、`POST /api/fsck`（`incremental`、`verify_content`） | `#checkpoint-form`、`#btn-restore-cp`、`#btn-fsck-incremental`、`#btn-fsck-full`、`#fsck-*` |

- 写操作（`POST /api/checkpoints`、`/api/restore`、`/api/conflicts/resolve`、`/api/fsck`）须带 `X-EpochFS-UI-Token` 请求头；原型内联脚本未发请求，可由 `app.js` 统一注入。
- 状态徽章类名：`.badge--fresh`（有效，绿）、`.badge--stale`（已过期，红）、`.badge--conflict` / `.badge--open`（待裁决冲突，黄）、`.badge--resolved`（已裁决，绿）。
- 断线约定：`/api/overview` 失败时不要把“上次刷新”改成当前时间；应冻结最后一次成功值并同步写入 `#banner-last-refresh`，同时给 `<body>` 加 `is-offline`。

## 断网与打印核验要点（WHL-01 DoD）

1. 浏览器 DevTools → Network：刷新后所有请求仅指向 `127.0.0.1:7878`，无外网字体 / CDN 请求，加载无报错；
2. 停止 `epochfs ui`（或原型里点【模拟查询服务中断】）：顶部出现黄色横幅，含“上次成功刷新时间：HH:MM:SS”与【重新连接】按钮，时间不再走秒；
3. 恢复服务并点击【重新连接】：横幅消失、状态回到“在线挂载”、刷新时间恢复每秒更新；
4. 窄屏（≤720 px）：指标卡片自动折叠、表格转卡片式（依赖 `td[data-label]`）、并排差异按行堆叠；
5. `Ctrl+P` 打印预览：自动隐藏页签/按钮/演示条并展开全部页签内容，表格边框清晰可附入说明书。
