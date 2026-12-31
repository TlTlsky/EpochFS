# EpochFS 中文图形工作台前端资源（`crates/epochfs-cli/assets/ui/`）

> 本目录融合了 **WHL-01**（王洪亮：纯本地中文设计体系、顶部概览监控栏、黄色断线告警横幅、无障碍与全页签打印样式）与 **WHT-06**（吴昊天：零外部依赖内嵌 HTTP/1.1 服务 `cmd_ui.rs`、五大视图实时状态机 `app.js` 与双栏行级并排 Diff 引擎）的完整成果。

## 文件说明

| 文件 | 作用 | 说明 |
| :--- | :--- | :--- |
| `index.html` | 中文图形工作台单页骨架 | 全部静态资源纯本地内嵌（**零外网请求、零 CDN 外链、零静态假数据**）；服务端启动时自动向 `<meta name="epochfs-ui-token">` 与 `<meta name="epochfs-default-branch">` 注入 64 位随机 CSRF 令牌与默认分支 |
| `styles.css` | 模块化纯本地样式表（模块 A ~ H） | 含纯本地 CJK 中文字体栈、`.skip-link` 无障碍跳转、状态指示圆点徽章（`.status-badge::before`）、双栏并排差异高亮（`.sbs-diff-table`）及 `@media print` 全页签自动展开打印样式 |
| `app.js` | 原生 JS 前端交互状态机 | 驱动 2 秒概览心跳轮询、断线时间冻结告警、键盘 `ArrowLeft`/`ArrowRight` 页签切换、时间线 `before_seq` 分页“加载更多历史”、过期结论跨页联动定位 `@culprit_seq` 并排差异、在线冲突裁决与检查点恢复/自检 |
| `README.md` | 前端资源与接口契约说明 | 记录样式模块划分、联调热加载方式及真实 DOM ID 与 15 个 `/api/*` 端点的对应关系 |

## 本地热加载联调命令

默认编译时 `cmd_ui.rs` 通过 `include_str!` 将 `index.html`、`styles.css`、`app.js` 直接内嵌进单一 `epochfs` 二进制文件（完全断网可用）。在前端样式与交互迭代期间，可通过 `--dev-assets` 开启免重编实时热加载：

```bash
epochfs ui --workspace <ws> --dev-assets crates/epochfs-cli/assets/ui
```

- 修改本目录下的 `index.html`、`styles.css` 或 `app.js` 后，浏览器刷新页面即可立即生效（服务端每次请求仍会自动注入最新 CSRF `<meta name="epochfs-ui-token">`）。

## `styles.css` 模块划分（A ~ H）

- **模块 A（WHL-01）**：`:root` 设计令牌、`color-scheme: light`、纯本地中文字体栈（`Noto Sans CJK SC` / `Noto Sans SC` / `WenQuanYi Zen Hei` / `SimHei` / `Noto Sans Mono CJK SC` 等）、键盘焦点环与 `.skip-link` 无障碍跳转链接。
- **模块 B（WHL-01）**：视图 1 顶部工作区概览监控栏（`#workspace-overview-bar`、分支切换器、活跃挂载视图标签条、5 张核心运行指标卡片）。
- **模块 C（WHL-01）**：黄色断线重连告警横幅（`#disconnect-banner`，仅在 `/api/overview` 轮询超时或服务断开时展示，严格冻结 `#disconnect-frozen-time`）。
- **模块 D（WHL-01）**：通用状态徽章（`.status-badge` 及其 `::before` 状态圆点：有效/在线绿、已过期/待裁决红、离线/已裁决灰、L3/L2/L1 可信等级）与数据表格（`.data-table`）。
- **模块 E（WHT-06）**：主功能页签导航栏（`.main-tabs-bar`、`.main-tab-btn`）、工作区主体容器（`#workbench-main`）、筛选工具栏、时间线列表（`#timeline-list` 与 `.timeline-more-bar` 分页栏）及六要素归因卡片（`.attribution-card`）。
- **模块 F（WHT-06）**：左右双栏行级并排差异对照表（`.sbs-diff-table`，对齐 `/api/diff` 与 `/api/conflicts` 的 `equal` / `modify` / `add` / `delete` 行状态）。
- **模块 G（WHT-06 + WHL-01）**：并发冲突一键裁决栏（`#conflict-actions-bar`）、检查点恢复前受影响文件核对面板（`#restore-preview-panel`）、`fsck` 一致性巡检卡片（`#fsck-result-card`）、全局吐司通知（`#toast-container`）、响应式断点与 `@media print` 全页签展开打印样式。
- **模块 H**：安全合并（`.merge-*`）：冲突内容、接口变化提醒、裁决选项和确认栏。

## 真实 DOM ID 与 `/api/*` 契约映射

| 视图区域 | 关联后端端点 | 关键 DOM ID |
| :--- | :--- | :--- |
| 顶部工作区概览栏（视图 1） | `GET /api/overview`、`GET /api/branches` | `#workspace-overview-bar`、`#ov-workspace-id`、`#branch-select`、`#ov-mount-status`、`#last-refresh-time`、`#btn-refresh-now`、`#ov-views-list` |
| 核心运行指标卡片（视图 1） | `GET /api/overview`（2 秒轻量轮询，仅刷齐 `FlushReadSets` 不打断写合并窗口） | `#ov-total-events`、`#ov-coalesce-sub`、`#ov-dedup-pct`、`#ov-cas-sub`、`#ov-lock-wait`、`#ov-lock-sub`、`#metric-card-conflicts`（`#ov-open-conflicts`）、`#metric-card-claims`（`#ov-stale-claims`、`#ov-claims-sub`） |
| 黄色断线告警横幅 | `/api/overview` 请求失败或超时触发 | `#disconnect-banner`、`#disconnect-frozen-time`、`#btn-reconnect` |
| 主页签导航与主体区 | 键盘 `ArrowLeft` / `ArrowRight` 或点击切换 | `#workbench-main`、`#tab-btn-timeline`、`#tab-btn-claims`（`#tab-badge-claims`）、`#tab-btn-conflicts`（`#tab-badge-conflicts`）、`#tab-btn-checkpoints` |
| 修改时间线与并排差异（视图 2） | `GET /api/history`（支持 `path`/`session`/`actor`/`op`/`before_seq`/`limit`）、`GET /api/diff` | `#panel-timeline`、`#tl-filter-path`、`#tl-filter-session`、`#tl-filter-actor`、`#tl-filter-op`、`#tl-sort-order`、`#timeline-list`、`#timeline-load-more-wrap`、`#btn-tl-load-more`、`#diff-attribution-card`、`#restore-delta-files-bar`、`#diff-sbs-container` |
| 测试结论过期溯源与 ReadSet（视图 3） | `GET /api/claims`、`GET /api/readsets` | `#panel-claims`、`#claims-filter-status`、`#claims-filter-session`、`#claims-tbody`（点击 `[data-jump-seq]` 自动跨页加载并定位时间线 `@culprit_seq`）、`#readsets-filter-session`、`#readsets-tbody` |
| 并发冲突检视与在线裁决（视图 4） | `GET /api/conflicts`、`POST /api/conflicts/resolve` | `#panel-conflicts`、`#cfl-filter-status`、`#conflicts-list`、`#conflict-header-card`、`#conflict-actions-bar`、`#btn-resolve-prev`、`#btn-resolve-curr`、`#btn-resolve-base`、`#cfl-diff-container` |
| 检查点恢复与一致性自检（视图 5） | `GET /api/checkpoints`（含 `preview_cp`）、`POST /api/checkpoints`、`POST /api/restore`、`POST /api/fsck` | `#panel-checkpoints`、`#form-create-checkpoint`、`#cp-name-input`、`#cp-note-input`、`#checkpoints-tbody`、`#restore-preview-panel`、`#restore-preview-tbody`、`#restore-error-box`、`#restore-force-checkbox`、`#btn-confirm-restore`、`#btn-fsck-incremental`、`#btn-fsck-full`、`#fsck-result-card` |
| 安全合并（视图 6） | `POST /api/merge/preview`、`POST /api/merge/execute`（必须带预览给出的 `plan_token`）、`GET /api/merge`（查询后台合并的进度和结果，同一时间只有一个） | `#panel-merge`、`#form-merge`、`#merge-source`、`#merge-target`、`#merge-run-test`、`#merge-reintroduce`、`#merge-result`、`#merge-status[data-status]`、`#merge-confirm-bar`、`#btn-merge-execute` |

- **安全约束**：全部 6 个修改/巡检端点（`POST /api/merge/preview`、`POST /api/merge/execute`、`POST /api/checkpoints`、`POST /api/restore`、`POST /api/conflicts/resolve`、`POST /api/fsck`）均强制常量时间校验请求头 `X-EpochFS-UI-Token`，缺失或不匹配一律返回 `HTTP 403`。
