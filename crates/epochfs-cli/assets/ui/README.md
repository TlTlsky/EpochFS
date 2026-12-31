# 工作台前端资源与接口约定

`epochfs ui` 的页面。没有构建步骤、不联网:文件由 `src/cmd_ui/assets.rs` 编进程序。脚本是普通 `<script>`,按 `index.html` 里的顺序加载,只有一个全局名 `UI`。

开发时不用重新编译,改完刷新浏览器即可:

```bash
epochfs ui --workspace <ws> --dev-assets crates/epochfs-cli/assets/ui
```

服务端接口见仓库的 `docs/ui-api.md`。

## 文件

| 文件 | 内容 | 谁改 |
| --- | --- | --- |
| `tokens.css` | 颜色、字号、间距、阴影、时长 | 公共,冻结 |
| `theme.js`、`core.js`、`components.js`、`shell.js` | 首帧主题;取数和共享状态;公共组件;导航、地址、轮询 | 公共,冻结 |
| `components.css`、`layout.css`、`shell.css` | 公共组件;上图下文和图线;外壳 | 公共,冻结 |
| `diff.js`、`diff.css` | 并排差异 `UI.diff` | 差异组件任务;`UI.diff.html` 有两个视图在用,改签名要兼容 |
| `branch-graph.js`、`branch-graph.css` | 时间刻度 `UI.timeAxis`(四个视图共用)和分支图 `UI.branchGraph` | 公共 |
| `view-<id>.js`、`view-<id>.css` | 五个视图:timeline、conflicts、claims、checkpoints、merge | 各视图任务 |

公共文件需要改动时,先找负责人合并一个最小改动,不要在自己的视图里复制一份公共组件。

视图样式一律写在 `#panel-<id>` 之内,不要写裸的全局选择器。视图内的 id 带自己的前缀,全页唯一。

新增文件要改两处:`assets.rs` 的 `ASSETS` 和 `index.html`。漏了哪一处,单元测试会失败。

## 硬规则(都有测试或 CSP 把关)

- html、css、js 里不能出现 `http://` 或 `https://`,SVG 命名空间也算。写内联 `<svg>` 时不加 `xmlns`,用 `innerHTML` 建节点,不用 `createElementNS`。
- 颜色只写在 `tokens.css`,其他文件用 `var(--…)`。需要混色时用 `color-mix`。
- 不能有内联脚本和 `onclick=`。CSP 只允许同源脚本;`style=""` 可以用。
- 接口返回的任何文字放进 `innerHTML` 之前都要过 `UI.esc`。
- 令牌只由 `UI.api` 放进请求头,不能写进地址、日志或页面。
- 会改数据的按键都加 `data-write`:断线时自动停用。
- 覆盖数据的操作,先预览再确认,确认时交回预览给的 `preview_token`;预览过期(`PREVIEW_STALE`)后重新预览,不能自动重试。

## 视图接口

```js
UI.view({
  id: "claims",              // 与 #panel-claims、#tab-btn-claims 对应
  title: "结论溯源",         // 标签页标题和读屏标题
  html: `…`,                 // 面板内容,启动时写入一次
  fill: true,                // 可选:桌面宽度下占满窗口高度,由内部滚动;窄屏恢复整页滚动
  mount(panel) {},           // 只调用一次:绑定事件
  async load({ reason, params }) {},
  reset() {},                // 换分支:作废在途请求、预览和选中项,清空画面
  pulse(now, before) {},     // 可选:本视图在前台时,每 2 秒调用一次
});
```

`reason` 的取值:

| 值 | 何时 |
| --- | --- |
| `open` | 首次打开,或切到本视图 |
| `branch` | 换了分支,`reset` 已先调用 |
| `refresh` | 点了“刷新” |
| `reconnect` | 断线后连上了。写过一半的输入和预览要保留 |
| `history` | 浏览器前进、后退,按 `params` 恢复位置 |

规则:

- 只有前台视图会收到 `load` 和 `pulse`。不要自己开定时器轮询;在 `pulse` 里比较 `now` 与 `before`(`/api/pulse` 的答复),哪一项变了再取哪一项。不要轮询 `/api/overview`,它每次扫描整个历史。
- `load` 可能重叠,每个请求都用 `UI.gate()` 丢弃迟到的答复。
- 工作台重启后,旧页面的令牌作废:外壳显示“重新载入”横条,`UI.state.expired` 为真,带 `data-write` 的按键和断线时一样停用。
- `load` 自己处理错误,不要向外抛。
- 视图之间不互相调用,跳转用 `UI.go("timeline", { seq })`。

## 地址

`?view=<id>&branch=<名>&…`,默认视图和默认分支不写。其余参数归当前视图,换视图或换分支时清空。

已在用的参数:timeline 的 `seq`、`culprit`(从过期结论跳来时标出的事件);conflicts 的 `id`。改名会让旧链接失效。

## `UI` 的函数

| 名称 | 用途 |
| --- | --- |
| `UI.$(id)` | `getElementById` |
| `UI.esc(文字)` | 转义 |
| `UI.fmt` | `hm`、`hms`、`datetime`(参数为 `Date` 或纳秒);`bytes`、`hash`(前 10 位)、`base`、`dir` |
| `UI.who(actor_id)` | 返回表示操作者的类名,配合 `--c` 取色 |
| `UI.api(路径, { method, body, timeoutMs })` | 返回 JSON。出错时抛 `err`:`message` 可直接显示,另有 `status`、`code`、`payload`;`offline` 为真表示没收到答复,此时 POST 可能已经执行,不能说成失败。默认 4.5 秒超时,慢操作自己加长 |
| `UI.query(路径, 参数)` | 拼查询串,跳过空值 |
| `UI.gate()` | `const turn = gate.next()`,等到答复后 `if (!turn.current) return` |
| `UI.store.get/set(键, 值)` | 本机偏好;值为 `null` 时删除 |
| `UI.state` | 只读:`branch`、`defaultBranch`、`branches`、`pulse`(换分支后到第一次答复前为 `null`)、`overview`(可能是旧的)、`connected`、`lastSuccess`、`view`、`params` |
| `UI.go(id, params)` | 切换视图,替换地址参数 |
| `UI.setParams(改动, { push })` | 记住看到哪了,不触发取数;`push` 会留下一条后退记录 |
| `UI.setBranch(名)`、`UI.loadBranches()` | 换分支;重新读取分支列表 |
| `UI.refreshStatus()` | 改了数据后调用,更新角标 |
| `UI.diff.html(payload, { left, right })` | 并排差异的 HTML |

`UI.go`、`setParams`、`setBranch`、`refreshStatus`、`loadBranches` 由最后加载的 `shell.js` 提供,只能在 `mount` 或之后使用。

## 组件

有行为的:

- `const r = UI.region(el)`:一块要取数的区域。先 `r.loading()`,然后 `r.ready()`、`r.empty({ title, hint, cmd, action: { label, run } })` 或 `r.error("历史记录", err, 重试函数)`;换分支时 `r.reset()`。内容照常写在 `el` 的子元素里,不要用 `el.innerHTML =`,会抹掉状态框。加载超过 0.3 秒才显示;已有内容时出错,旧内容保留并标出时刻。
- `UI.toast(文字, 是否出错)`:只报告离开当前位置后才完成的事。当场的结果写在原处。
- `const set = UI.segmented(el, onChange)`:`<div class="seg"><button data-value="a" aria-pressed="true">`。
- `UI.splitter(handle, { cssVar, initial, min, max, key, target, onResize })`:手柄是 `<div class="split" data-axis="x" aria-label="…">`,百分比写进 `target`(默认为父元素)的 `cssVar`;给 `key` 就记住位置。支持拖动、方向键、Home、End 和双击复位。
- `<details class="menu"><summary>…</summary><div class="menu-panel">`:点外面或按 Escape 收起。

只有样式的:

| 类 | 说明 |
| --- | --- |
| `.btn` | 加 `.go`(每屏一个主操作)、`.danger`(只用于会丢东西的确认)、`.quiet`、`.sm`、`.icon`;选中用 `aria-pressed`,进行中用 `aria-busy` |
| `.link`、`.link.need` | 正文里的动作 |
| `.badge` | `.need` 要处理,`.whole` 仍有效,`.broken` 已过期,`.unknown` 无法确认;不加时是一般状态 |
| `.count` | 数字角标 |
| `.field`、`.labeled`、`.check` | 输入框和下拉框;带标题的输入;勾选框 |
| `.pick` | 列表里可选的一行,选中用 `aria-current` 或 `aria-pressed` |
| `.table`,外面包 `.table-wrap` | 外层加 `tabindex="0" role="region" aria-label`,键盘才能横向滚动 |
| `.note`、`.said` | 要处理的说明;一般说明 |
| `.confirm`(`.confirm-text`、`.confirm-acts`) | 贴底的确认栏,后果在左,动作在右 |
| `.cmd` | 可整段选中的命令 |
| `.who`、`.muted`、`.small`、`.sr-only` | 操作者;次要文字;小字;只给读屏 |

版面和图线(`layout.css`):`.two` 上图下文,`.chart`、`.bar`、`.key`、`.plan.sheetof` 图纸,`.detail`、`.facts`、`.pane`、`.scroll` 下半部,`.path` 长路径。SVG 用 `.run`(`.br` 其他分支、`.un` 已撤销)、`.dot`、`.ring`、`.halo` 等。

## 令牌

只用第 2 层(按用途命名的,如 `--ink`、`--mute`、`--sheet`、`--red`、`--raise`)。第 1 层带数字的色阶不要直接引用,第 3 层只给公共组件。

- 字号 `--t-note/body/lead/title/code`,间距 `--s1` 至 `--s7`。
- 触感:`--raise` 平时、`--press` 按下、`--well` 凹陷、`--lift` 浮层;时长 `--d-down/hover/move`,曲线 `--out`。
- 红色只表示要处理或会丢东西。操作者靠颜色、线形和文字一起区分,不能只靠颜色。
- 暗色由 `light-dark()` 自动处理,视图里不写主题判断。
- 减弱动态已统一处理;脚本驱动的动画要自己检查 `prefers-reduced-motion`。

断点:1180、1080、820(上图下文改为顺排)、600(导航移到底部)。

## 测试

- `cargo test -p epochfs-cli --test ui_workbench` 与 `--test ui_api`:静态文件和接口。
- `cargo test -p epochfs-cli --test known_defects e02`:在简陋的假 DOM 里跑真实脚本,核对“确认的恢复就是屏幕上的预览”,共九个场景。需要装有 node。
  - 它依赖这些 id 和属性:`checkpoints-tbody`、`restore-preview-panel`、`restore-preview-tbody`、`btn-confirm-restore`、`branch-select`、`data-preview-cp`。重做检查点视图时可以改驱动,九个场景不能减少。
  - 假 DOM 的 `querySelector` 返回 `null`。`mount` 里按 id 取元素,新的浏览器接口先判断是否存在。
