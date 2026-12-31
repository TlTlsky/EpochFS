# 差异组件 `UI.diff`

文件是 `assets/ui/diff.js`、`diff.css`。所有画图函数都**返回 HTML 字符串，内容已转义**，放进 `innerHTML` 就能用。展开折叠、单双栏切换、键盘跳转由组件在 `document` 上统一处理，视图不用绑事件。

```js
el.innerHTML = UI.diff.html(await UI.api(UI.query("/api/diff", { branch, seq })), { left: "改动前", right: "改动后" });
```

## 函数

| 函数 | 用途 |
| --- | --- |
| `html(payload, 选项)` | 两方对比。`payload` 是 `/api/diff` 的返回，或 `lines()` 的返回，或 `{ rows, is_binary, truncated }` |
| `unified(payload, 选项)` | 同上，固定单栏、没有顶栏。350px 宽也不横滚 |
| `three({ base, a, b }, 选项)` | 三方对比。`a`、`b` 是 `{ text, label, who }`，`who` 用 `UI.who(actor_id)` 的结果 |
| `three({ marked, a, b }, 选项)` | 同上，用于合并接口的 `conflict_texts[].text`。`a` 是目标分支，`b` 是来源分支，不用给 `text`。没有共同起点，所以没有“看起点” |
| `text(内容, { path })` | 只显示一份内容，带行号和高亮 |
| `lines(旧文本, 新文本)` | 在浏览器里逐行比较，不画图 |
| `of(容器)` | 取已画出的差异：`{ hunks, next(), prev(), setLayout("split" 或 "unified") }`，没有则为 `null` |

`lines()` 返回 `{ rows, truncated, added_lines, deleted_lines, modified_lines, changed, eol_only, … }`，`rows` 与 `/api/diff` 同形。`changed` 是增、删、改之和，不受截断影响。最多返回 4000 行改动，超出时 `truncated` 为真；没改的行不受限，所以改动在文件后半段也看得到。`eol_only` 表示文字相同，只有换行不同。`null` 按空文本算：文件不存在、是二进制，要调用方先判断。

## 选项

| 选项 | 说明 |
| --- | --- |
| `left`、`right` | 两边的名字，默认“改动前”“改动后” |
| `path` | 按文件名选语法。`/api/diff` 的返回里已经有，不用给 |
| `layout` | `"split"` 或 `"unified"`，给了就固定，不显示切换键。不给时：组件宽度不足 720px 用单栏，其余按用户上次的选择 |
| `fold` | `false` 时全部展开；超过 8000 行的文件仍折叠离改动 300 行以外的部分 |
| `context` | 改动前后保留几行，默认 3 |
| `bar` | `false` 时不要顶栏 |
| `tone` | `UI.who()` 的结果：加上的行用这个人的身份色，去掉的行用灰字和删除线 |
| `highlight` | `false` 时不做语法高亮 |
| `equalNote` | `false` 时，两边相同也不写“两边内容相同” |
| `label` | 给读屏的名字，默认“改动对比” |
| `pick` | 只用于 `three`：`"a"`、`"b"`、`"base"`，把没选的一边划掉 |
| `truncated` | 只用于 `three`：传入的文本本身已被截断 |

## 各种情况怎么显示

`payload` 带有 `/api/diff` 的 `before_meta`、`after_meta`、`attribution` 时，自动写明下面这些情况：

- 改名：旧名和新名，“内容没有变”。改名时 `before_meta` 是**新名处原有的文件**；如果替换了它，另外显示前后对比。
- 权限变化：如“权限 0644 改为 0755，变为可执行”。内容也变了时写在差异上方。
- 二进制：大小变化和摘要。空文件、目录、被清空、换类型、只有换行不同：各有一句话。
- `truncated`：按 `omitted_changed_rows` 写有多少行改动没有显示；有没比较过的内容时另外写明。不会说成“内容相同”。
- `omitted`：服务端略去的行，写在原来的位置，注明行数。它们没有传到页面，不能展开。
- 超过 1200 个字符的行只显示开头和第一处改动附近，可以展开。
- 控制符、零宽字符、文字方向控制符写成 `U+202E` 这样的编号，复制出来的也是编号。

## 键盘

焦点在差异里，或在只装着一份差异的滚动区上时，`N`、`P` 跳到下一处、上一处改动。差异本身可以聚焦，外面不必再套 `tabindex`。

## 要注意

- 不要改动返回的 HTML，也不要把它拆开放。
- 一处改动里，相像的行会排在同一排，所以画出来的配对可能和 `modified_lines` 的算法不同；加上和去掉的行总数不变。
- `/api/diff` 只返回开头 4000 行，靠后的改动不在里面；`lines()` 没有这个限制。
- 冲突接口的三份全文最多 2 MiB，截断时没有标志。
- 三方对比是逐行比出来的，用来给人看。能不能自动合并以合并接口的结果为准。
