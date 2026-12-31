/* 差异组件。时间线、冲突、合并都用它显示差异,不要在视图里另写一份。
   所有入口都返回 HTML 字符串,内容已转义;放进 innerHTML 就能用,
   展开、切换单双栏、键盘跳转由这里在 document 上统一处理。用法见 docs/ui-diff.md。 */
(() => {
  "use strict";
  const { esc } = UI;

  const CONTEXT = 3; // 改动前后保留的行数
  const FOLD_MIN = 6; // 藏起来不到这么多行就不折叠
  const STEP = 20; // 每次多显示的行数
  const CHUNK = 120; // 每段的行数;看不见的段浏览器不排版
  const LONG = 1200; // 超过这么多字符的行只显示要紧的部分
  const MAX_ROWS = 4000; // 最多画多少行改动;没改的行可以折叠,不受限
  const NARROW = 720; // 组件窄于此宽度时自动用单栏
  const KEEP = 24; // 已离开页面的差异最多记住几份

  /* ---------------------------------------------------------------- 文字 */

  // 看不见却会改变含义的字符:控制符、零宽字符、文字方向控制。写出编号,不让它们混过去
  const HIDDEN = /[\u0000-\u0008\u000b-\u001f\u007f-\u009f\u061c\u200b\u200e\u200f\u2028-\u202e\u2060-\u2069\ufeff]/g;
  const safe = (text) =>
    esc(text).replace(HIDDEN, (c) => {
      const code = "U+" + c.charCodeAt(0).toString(16).toUpperCase().padStart(4, "0");
      return `<span class="ctl" title="看不见的字符">${code}</span>`;
    });
  const num = (n) => Number(n).toLocaleString("en-US");

  /* ------------------------------------------------------------ 语法高亮 */

  const words = (s) => new Set(s.split(" "));
  const HASH = "#.*";
  const DQ = '"(?:\\\\.|[^"\\\\])*"?';
  const SQ = "'(?:\\\\.|[^'\\\\])*'?";
  const C_LIKE = { line: "\\/\\/.*", block: [["/*", "*/"]], str: [DQ, SQ] };
  const JS_WORDS =
    "as async await break case catch class const continue debugger default delete do else enum export extends false finally for from function get if implements import in instanceof interface let new null of private public readonly return set static super switch this throw true try type typeof undefined var void while with yield";
  const LANGS = {
    py: {
      line: HASH,
      multi: [['"""', '"""'], ["'''", "'''"]],
      str: [DQ, SQ],
      words: words("False None True and as assert async await break case class continue def del elif else except finally for from global if import in is lambda match nonlocal not or pass raise return self try while with yield"),
    },
    js: { ...C_LIKE, multi: [["`", "`"]], words: words(JS_WORDS) },
    rs: {
      ...C_LIKE,
      str: [DQ, "'(?:\\\\[^']*|[^'\\\\])'"],
      words: words("Self as async await break const continue crate dyn else enum extern false fn for if impl in let loop match mod move mut pub ref return self static struct super trait true type unsafe use where while"),
    },
    c: {
      ...C_LIKE,
      words: words("abstract auto bool boolean break byte case catch chan char class const constexpr continue default defer delete do double else enum extends extern false final finally float for func fun go goto guard if implements import in include inline int interface internal let long map namespace new nil null nullptr override package private protected public range return select short signed sizeof static string struct super switch template this throw throws true try type typedef typename union unsigned using val var virtual void volatile when while"),
    },
    sh: {
      line: "(?<=^|\\s)#.*",
      str: [DQ, "'[^']*'?"],
      words: words("case do done elif else esac exit export fi for function if in local return set then unset until while"),
    },
    rb: { line: HASH, str: [DQ, SQ], words: words("alias and begin break case class def do else elsif end ensure false for if in module next nil not or redo rescue retry return self super then true undef unless until when while yield") },
    sql: {
      line: "--.*",
      block: [["/*", "*/"]],
      str: [DQ, SQ],
      anyCase: true,
      words: words("add all alter and as asc begin between by case check commit constraint create default delete desc distinct drop else end exists foreign from full group having in index inner insert into is join key left like limit not null offset on or order outer primary references returning right rollback select set table then transaction union unique update using values view when where with"),
    },
    toml: { line: HASH, multi: [['"""', '"""'], ["'''", "'''"]], str: [DQ, "'[^']*'?"], key: "^\\s*\\[.*?\\]+|^\\s*[\\w.\"-]+(?=\\s*=)", words: words("true false") },
    ini: { line: "^\\s*[;#].*", str: [DQ], key: "^\\s*\\[.*?\\]|^\\s*[\\w.-]+(?=\\s*[=:])", words: words("true false yes no on off") },
    yaml: { line: "(?<=^|\\s)#.*", str: [DQ, "(?<=^|[\\s\\[{,:])'[^']*'?"], key: "^[\\s-]*[\\w./-]+(?=:(?:\\s|$))", words: words("true false null yes no") },
    json: { line: "\\/\\/.*", str: [DQ], key: '"(?:\\\\.|[^"\\\\])*"(?=\\s*:)', words: words("true false null") },
    css: { block: [["/*", "*/"]], str: [DQ, SQ], key: "@[\\w-]+|--[\\w-]+|(?<=[{;\\s]|^)[a-z-]+(?=\\s*:\\s)", words: words("important") },
    html: { block: [["<!--", "-->"]], str: ['(?<==)"[^"]*"?', "(?<==)'[^']*'?"], key: "<\\/?[\\w:-]+|\\/?>", words: words(""), plain: true },
    md: { block: [["<!--", "-->"]], multi: [["```", "```"]], str: ["`[^`]+`"], key: "^#{1,6}\\s.*|^\\s*(?:[-*+]|\\d+\\.)(?=\\s)", words: words(""), plain: true },
  };
  const EXTENSIONS = {
    py: "py", pyi: "py", js: "js", mjs: "js", cjs: "js", jsx: "js", ts: "js", tsx: "js", vue: "html", svelte: "html",
    rs: "rs", c: "c", h: "c", cc: "c", cpp: "c", hpp: "c", cs: "c", java: "c", kt: "c", swift: "c", go: "c", dart: "c", php: "c", proto: "c", scala: "c",
    sh: "sh", bash: "sh", zsh: "sh", fish: "sh", rb: "rb", sql: "sql", toml: "toml", lock: "toml",
    ini: "ini", cfg: "ini", conf: "ini", env: "ini", properties: "ini", yaml: "yaml", yml: "yaml", json: "json", jsonc: "json", jsonl: "json",
    css: "css", scss: "css", less: "css", html: "html", htm: "html", xml: "html", svg: "html", md: "md", markdown: "md",
  };
  const FILENAMES = { dockerfile: "sh", makefile: "sh", justfile: "sh", gemfile: "rb", ".gitignore": "ini", ".env": "ini" };

  function langOf(path) {
    const name = UI.fmt.base(path || "").toLowerCase();
    const id = Object.hasOwn(FILENAMES, name) ? FILENAMES[name] : name.split(".").pop();
    const lang = Object.hasOwn(EXTENSIONS, id) ? EXTENSIONS[id] : id;
    return Object.hasOwn(LANGS, lang) ? compile(LANGS[lang]) : null;
  }

  function compile(lang) {
    if (lang.re) return lang;
    const quote = (s) => s.replace(/[.*+?^${}()|[\]\\/]/g, "\\$&");
    lang.spans = [...(lang.block || []).map((p) => [...p, "c"]), ...(lang.multi || []).map((p) => [...p, "s"])];
    const none = "(?!)";
    lang.re = new RegExp(
      [
        lang.spans.map((p) => quote(p[0])).join("|") || none,
        lang.line || none,
        lang.key || none,
        (lang.str || []).join("|") || none,
        lang.plain ? none : "(?<![\\w$])(?:0[xXbBoO][\\da-fA-F_]+|\\d[\\d_]*(?:\\.\\d+)?(?:[eE][+-]?\\d+)?)\\w*",
        lang.plain ? none : "[A-Za-z_$][\\w$]*",
      ].map((p) => `(${p})`).join("|"),
      "g",
    );
    return lang;
  }

  /* 一行切成 [起, 止, 类]。open 是上一行没有结束的注释或多行字符串,返回值里带着这一行结束时的状态。
     类:c 注释,k 关键字和键名,s 字符串和数字。 */
  function scan(lang, text, open) {
    const out = [];
    let at = 0;
    if (text.length > 4 * LONG) return [out, open]; // 压缩过的一整行,不上色
    const until = (span, from) => {
      const end = text.indexOf(span[1], from);
      return end < 0 ? -1 : end + span[1].length;
    };
    if (open) {
      const end = until(open, 0);
      out.push([0, end < 0 ? text.length : end, open[2]]);
      if (end < 0) return [out, open];
      at = end;
    }
    const re = lang.re;
    re.lastIndex = at;
    for (let m; (m = re.exec(text)); ) {
      const start = m.index;
      let end = re.lastIndex;
      if (end === start) {
        re.lastIndex++;
        continue;
      }
      if (m[1]) {
        const span = lang.spans.find((p) => p[0] === m[1]);
        const close = until(span, end);
        out.push([start, close < 0 ? text.length : close, span[2]]);
        if (close < 0) return [out, span];
        re.lastIndex = close;
      } else if (m[2]) out.push([start, end, "c"]);
      else if (m[3]) out.push([start, end, "k"]);
      else if (m[4] || m[5]) out.push([start, end, "s"]);
      else if (lang.words.has(lang.anyCase ? m[6].toLowerCase() : m[6])) out.push([start, end, "k"]);
    }
    return [out, null];
  }

  /* -------------------------------------------------------- 行与行内差异 */

  const splitLines = (text) => {
    if (!text) return [];
    const lines = text.split("\n");
    if (lines[lines.length - 1] === "") lines.pop();
    return lines.map((l) => (l.endsWith("\r") ? l.slice(0, -1) : l));
  };

  /* 返回相同行的配对 [[i, j], …],按顺序。先去掉相同的头尾,再用 Myers;
     差别太大时改用只出现一次的行定位,分段再比,所以最坏也不会卡住。 */
  function matchLines(a, b) {
    const pairs = [];
    const walk = (a0, a1, b0, b1, depth) => {
      while (a0 < a1 && b0 < b1 && a[a0] === b[b0]) pairs.push([a0++, b0++]);
      const tail = [];
      while (a0 < a1 && b0 < b1 && a[a1 - 1] === b[b1 - 1]) tail.push([--a1, --b1]);
      if (a0 < a1 && b0 < b1 && !myers(a0, a1, b0, b1) && depth < 12) {
        let i = a0;
        let j = b0;
        for (const [x, y] of anchors(a0, a1, b0, b1)) {
          walk(i, x, j, y, depth + 1);
          pairs.push([x, y]);
          i = x + 1;
          j = y + 1;
        }
        if (i > a0) walk(i, a1, j, b1, depth + 1);
      }
      for (let k = tail.length - 1; k >= 0; k--) pairs.push(tail[k]);
    };
    const myers = (a0, a1, b0, b1) => {
      const n = a1 - a0;
      const m = b1 - b0;
      const cap = Math.min(n + m, 600);
      const v = new Int32Array(2 * cap + 3);
      const mid = cap + 1;
      const trace = [];
      for (let d = 0; d <= cap; d++) {
        trace.push(v.slice(mid - d - 1, mid + d + 2));
        for (let k = -d; k <= d; k += 2) {
          let x = k === -d || (k !== d && v[mid + k - 1] < v[mid + k + 1]) ? v[mid + k + 1] : v[mid + k - 1] + 1;
          while (x < n && x - k < m && a[a0 + x] === b[b0 + x - k]) x++;
          v[mid + k] = x;
          if (x < n || x - k < m) continue;
          const found = [];
          let y = m;
          x = n;
          for (let e = d; e >= 0; e--) {
            const t = trace[e]; // t[i] 对应第 i - e - 1 条对角线
            const q = x - y;
            const down = q === -e || (q !== e && t[q + e] < t[q + e + 2]);
            const px = e === 0 ? 0 : down ? t[q + e + 2] : t[q + e];
            const py = e === 0 ? 0 : px - (down ? q + 1 : q - 1);
            while (x > px && y > py) found.push([a0 + --x, b0 + --y]);
            x = px;
            y = py;
          }
          for (let i = found.length - 1; i >= 0; i--) pairs.push(found[i]);
          return true;
        }
      }
      return false;
    };
    const anchors = (a0, a1, b0, b1) => {
      const seen = new Map();
      for (let i = a0; i < a1; i++) seen.set(a[i], seen.has(a[i]) ? null : { i, j: -1 });
      for (let j = b0; j < b1; j++) {
        const s = seen.get(b[j]);
        if (s) s.j = s.j === -1 ? j : -2;
      }
      const once = [...seen.values()].filter((s) => s && s.j >= 0);
      const tops = []; // 最长上升子序列
      for (const s of once) {
        let lo = 0;
        let hi = tops.length;
        while (lo < hi) {
          const c = (lo + hi) >> 1;
          if (tops[c].j < s.j) lo = c + 1;
          else hi = c;
        }
        s.prev = tops[lo - 1];
        tops[lo] = s;
      }
      const out = [];
      for (let s = tops[tops.length - 1]; s; s = s.prev) out.push([s.i, s.j]);
      return out.reverse();
    };
    walk(0, a.length, 0, b.length, 0);
    return pairs;
  }

  const WORD = /[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}]|[\p{L}\p{N}_]+|\s+|[^]/gu;
  const bag = (text) => {
    const counts = new Map();
    let size = 0;
    for (const w of text.slice(0, LONG).match(WORD) || []) {
      if (!w.trim()) continue;
      counts.set(w, (counts.get(w) || 0) + 1);
      size += w.length;
    }
    return { counts, size };
  };
  const alike = (x, y) => {
    let same = 0;
    for (const [w, n] of x.counts) same += Math.min(n, y.counts.get(w) || 0) * w.length;
    return x.size + y.size ? (2 * same) / (x.size + y.size) : 1;
  };

  /* 一处改动里,旧行和新行怎么配对:让相像的行落在同一排。返回 [[旧序号|null, 新序号|null], …] */
  function pairUp(dels, adds) {
    const n = dels.length;
    const m = adds.length;
    const out = [];
    const zip = (i, i1, j, j1) => {
      for (; i < i1 || j < j1; i++, j++) out.push([i < i1 ? i : null, j < j1 ? j : null]);
    };
    if (n && m && n * m <= 1600 && n * m > 1) {
      const x = dels.map(bag);
      const y = adds.map(bag);
      const best = Array.from({ length: n + 1 }, () => new Float64Array(m + 1));
      const score = (i, j) => {
        const s = alike(x[i], y[j]);
        return s >= 0.45 ? s : -1;
      };
      const table = x.map((_, i) => y.map((_, j) => score(i, j)));
      for (let i = n - 1; i >= 0; i--) {
        for (let j = m - 1; j >= 0; j--) {
          best[i][j] = Math.max(best[i + 1][j], best[i][j + 1], table[i][j] + best[i + 1][j + 1]);
        }
      }
      let i = 0;
      let j = 0;
      let i0 = 0;
      let j0 = 0;
      while (i < n && j < m) {
        if (table[i][j] > 0 && best[i][j] === table[i][j] + best[i + 1][j + 1]) {
          zip(i0, i, j0, j);
          out.push([i++, j++]);
          i0 = i;
          j0 = j;
        } else if (best[i][j] === best[i + 1][j]) i++;
        else j++;
      }
      zip(i0, n, j0, m);
    } else zip(0, n, 0, m);
    return out;
  }

  /* 两行之间到底改了哪几个词。返回 [旧行的区间, 新行的区间];几乎整行都不同则返回 null,不标,免得花 */
  function intraline(x, y) {
    if (x === y) return null;
    let a = x.match(WORD) || [];
    let b = y.match(WORD) || [];
    let p = 0;
    let headLen = 0;
    while (p < a.length && p < b.length && a[p] === b[p]) headLen += a[p++].length;
    let q = 0;
    let tailLen = 0;
    while (q < a.length - p && q < b.length - p && a[a.length - 1 - q] === b[b.length - 1 - q]) tailLen += a[a.length - 1 - q++].length;
    a = a.slice(p, a.length - q);
    b = b.slice(p, b.length - q);
    const keepA = new Uint8Array(a.length);
    const keepB = new Uint8Array(b.length);
    const n = a.length;
    const m = b.length;
    if (n && m && n * m <= 60000) {
      const w = m + 1;
      const t = new Uint16Array((n + 1) * w);
      for (let i = n - 1; i >= 0; i--) {
        for (let j = m - 1; j >= 0; j--) {
          t[i * w + j] = a[i] === b[j] ? t[(i + 1) * w + j + 1] + 1 : Math.max(t[(i + 1) * w + j], t[i * w + j + 1]);
        }
      }
      for (let i = 0, j = 0; i < n && j < m; ) {
        if (a[i] === b[j]) keepA[i++] = keepB[j++] = 1;
        else if (t[(i + 1) * w + j] >= t[i * w + j + 1]) i++;
        else j++;
      }
    }
    const ranges = (list, keep) => {
      const out = [];
      let at = headLen;
      list.forEach((word, i) => {
        const end = at + word.length;
        const last = out[out.length - 1];
        if (!keep[i]) {
          // 两处改动只隔着空白时连成一段
          if (last && (last[1] === at || !(list === a ? x : y).slice(last[1], at).trim())) last[1] = end;
          else out.push([at, end]);
        }
        at = end;
      });
      return out;
    };
    const ra = ranges(a, keepA);
    const rb = ranges(b, keepB);
    const solid = (s) => s.replace(/\s/g, "").length;
    const share = (text, rs) => {
      const all = solid(text);
      return all ? 1 - rs.reduce((n, [s, e]) => n + solid(text.slice(s, e)), 0) / all : 1;
    };
    return Math.max(share(x, ra), share(y, rb)) < 0.35 ? null : [ra, rb];
  }

  /* 两段文本比较,结果与 /api/diff 同形,可直接交给 html 和 unified。
     changed 是改动行数;eol_only 表示文字相同,只有换行符或文件末尾的换行不同。 */
  function lines(before, after) {
    const a = splitLines(before);
    const b = splitLines(after);
    const rows = [];
    const total = { added_lines: 0, deleted_lines: 0, modified_lines: 0 };
    let i = 0;
    let j = 0;
    // 只限制改动的行数:改动在文件后半段时也要看得到
    let left = MAX_ROWS;
    let truncated = false;
    let lost = 0;
    const add = (row) => {
      if (row.change_kind !== "equal" && left-- <= 0) {
        truncated = true;
        lost++;
      }
      if (!truncated) rows.push(row);
    };
    const flush = (i1, j1) => {
      for (; i < i1 || j < j1; ) {
        const l = i < i1 ? i++ : null;
        const r = j < j1 ? j++ : null;
        const kind = l === null ? "add" : r === null ? "delete" : "modify";
        total[{ add: "added_lines", delete: "deleted_lines", modify: "modified_lines" }[kind]]++;
        add({ change_kind: kind, left_lineno: l === null ? null : l + 1, left_text: l === null ? null : a[l], right_lineno: r === null ? null : r + 1, right_text: r === null ? null : b[r] });
      }
    };
    for (const [x, y] of matchLines(a, b)) {
      flush(x, y);
      add({ change_kind: "equal", left_lineno: ++i, left_text: a[x], right_lineno: ++j, right_text: b[y] });
    }
    flush(a.length, b.length);
    const changed = total.added_lines + total.deleted_lines + total.modified_lines;
    return {
      rows,
      truncated,
      omitted_changed_rows: lost,
      is_binary: false,
      left_total_lines: a.length,
      right_total_lines: b.length,
      ...total,
      changed,
      eol_only: changed === 0 && (before ?? "") !== (after ?? ""),
    };
  }

  /* ------------------------------------------------------------ 内部模型 */

  /* 一行:{ k, l, lt, r, rt, lc, rc, h, ref }
     k "=" 未改动,"x" 改动,"t" 小标题,"g" 服务端略去的一段;lc、rc 是左右格的类名;h 是第几处改动;
     ref 是行内差异的参照:缺省时左右互比,三方对比时各自和起点比。 */
  // 服务端没有传来的一段。不能展开,所以单独写明,不和可以展开的折叠混在一起
  function gapRow(o) {
    const n = Math.max(Number(o.left_lines) || 0, Number(o.right_lines) || 0);
    const small = !o.changed && n <= 20;
    const html = small
      ? `略去 ${num(n)} 行未改动`
      : o.changed
      ? `<b>这里有${n ? `约 ${num(n)} 行` : "一段"}没有显示，其中有改动，或者没有比较过。</b>`
      : `还有 ${num(n)} 行未改动，文件太长，没有传到页面。`;
    return { k: "g", l: null, lt: null, r: null, rt: null, html, small };
  }

  function fromPayload(rows, tone, omitted) {
    const out = [];
    const gaps = new Map((omitted || []).map((o) => [Number(o.row), o]));
    const [DEL, ADD] = tone ? ["gone", "mine"] : ["del", "add"];
    let h = -1;
    const gap = (i) => gaps.has(i) && out.push(gapRow(gaps.get(i)));
    for (let i = 0; i < rows.length; ) {
      const row = rows[i];
      gap(i);
      if ((row.change_kind || "equal") === "equal") {
        out.push({ k: "=", l: row.left_lineno, lt: row.left_text ?? "", r: row.right_lineno, rt: row.right_text ?? row.left_text ?? "" });
        i++;
        continue;
      }
      h++;
      const dels = [];
      const adds = [];
      for (const start = i; i < rows.length && (rows[i].change_kind || "equal") !== "equal" && (i === start || !gaps.has(i)); i++) {
        const { left_lineno: l, right_lineno: r, left_text: lt, right_text: rt } = rows[i];
        if (l !== null && l !== undefined) dels.push([l, lt ?? ""]);
        if (r !== null && r !== undefined) adds.push([r, rt ?? ""]);
      }
      for (const [d, a] of pairUp(dels.map((x) => x[1]), adds.map((x) => x[1]))) {
        out.push({
          k: "x", h,
          l: d === null ? null : dels[d][0], lt: d === null ? null : dels[d][1], lc: d === null ? "nil" : DEL,
          r: a === null ? null : adds[a][0], rt: a === null ? null : adds[a][1], rc: a === null ? "nil" : ADD,
        });
      }
    }
    gap(rows.length);
    return out;
  }

  let serial = 0;
  const models = new Map();

  function makeModel(rows, opts) {
    const m = {
      id: ++serial,
      rows,
      opts,
      lang: opts.highlight === false ? null : langOf(opts.path),
      oneSided: ["lc", "rc"].some((c) => rows.some((r) => r.k === "x") && rows.every((r) => r.k === "g" || (r.k === "x" && r[c] === "nil"))),
      shown: new Uint8Array(rows.length),
      long: new Set(), // 已经展开全文的长行
      hunks: 0,
      cursor: -1,
      toks: { l: [], r: [] },
      open: { l: null, r: null },
      sections: new Map(),
      layout: "",
    };
    // 要求全部展开,但文件实在太长时,仍折叠离改动很远的部分
    const context = opts.fold !== false ? opts.context ?? CONTEXT : rows.length > 2 * MAX_ROWS ? 300 : Infinity;
    let max = 1;
    rows.forEach((row, i) => {
      max = Math.max(max, row.l || 0, row.r || 0);
      if (row.k === "g") m.shown[i] = 1;
      if (row.k === "=" || row.k === "g") return;
      if (row.h !== undefined) m.hunks = Math.max(m.hunks, row.h + 1);
      for (let j = Math.max(0, i - context); j <= Math.min(rows.length - 1, i + context); j++) m.shown[j] = 1;
    });
    if (context === Infinity || !m.hunks) m.shown.fill(1, 0, m.hunks ? rows.length : 2 * MAX_ROWS);
    eachRun(m.shown, 0, rows.length, (i, j, on) => {
      if (!on && j - i < FOLD_MIN) m.shown.fill(1, i, j);
    });
    m.digits = String(max).length;
    // 记住这份差异,等用户来点;离开页面的旧差异只留最近几份
    models.set(m.id, m);
    const gone = [...models.values()].filter((x) => x !== m && !rootOf(x));
    gone.slice(0, Math.max(0, gone.length - KEEP)).forEach(forget);
    return m;
  }

  const rootOf = (m) => UI.$(`dv-${m.id}`);
  const forget = (m) => {
    m.watch?.disconnect();
    m.size?.disconnect();
    models.delete(m.id);
  };

  function eachRun(flags, from, to, fn) {
    for (let i = from; i < to; ) {
      let j = i + 1;
      while (j < to && !flags[j] === !flags[i]) j++;
      fn(i, j, Boolean(flags[i]));
      i = j;
    }
  }

  // 语法要从头扫,注释和多行字符串才不会认错;扫过的记下来,只往前补
  function tokens(m, side, i) {
    if (!m.lang) return [];
    const list = m.toks[side];
    const key = side + "t";
    while (list.length <= i) {
      const text = m.rows[list.length][key];
      if (text === null || text === undefined || m.rows[list.length].k === "t") {
        if (m.rows[list.length].k === "g") m.open[side] = null; // 中间缺了一段,不知道注释有没有结束
        list.push([]);
        continue;
      }
      const [toks, open] = scan(m.lang, text, m.open[side]);
      m.open[side] = open;
      list.push(toks);
    }
    return list[i];
  }

  function marksOf(row) {
    if (row.marks) return row.marks;
    const none = [[], []];
    if (row.k === "=") return none;
    const { ref } = row;
    if (ref) {
      row.marks = [
        (row.lt !== null && ref.l !== undefined && intraline(ref.l, row.lt)?.[1]) || [],
        (row.rt !== null && ref.r !== undefined && intraline(ref.r, row.rt)?.[1]) || [],
      ];
    } else row.marks = (row.l && row.r && intraline(row.lt, row.rt)) || none;
    return row.marks;
  }

  /* ---------------------------------------------------------------- 画行 */

  // 把 text 的 [from, to) 画出来:toks 上色,marks 标出改掉的词
  function paint(text, toks, marks, from, to) {
    let out = "";
    let at = from;
    let t = 0;
    let k = 0;
    let inMark = false;
    while (at < to) {
      while (t < toks.length && toks[t][1] <= at) t++;
      while (k < marks.length && marks[k][1] <= at) k++;
      const tok = t < toks.length && toks[t][0] <= at ? toks[t] : null;
      const mark = k < marks.length && marks[k][0] <= at;
      const end = Math.min(to, tok ? tok[1] : toks[t]?.[0] ?? to, mark ? marks[k][1] : marks[k]?.[0] ?? to);
      if (mark !== inMark) out += mark ? "<mark>" : "</mark>";
      inMark = mark;
      const piece = safe(text.slice(at, end));
      out += tok ? `<i class="${tok[2]}">${piece}</i>` : piece;
      at = end;
    }
    return inMark ? out + "</mark>" : out;
  }

  function code(m, i, side, color) {
    const row = m.rows[i];
    const text = row[side + "t"];
    if (text === null || text === undefined) return "";
    const toks = color ? tokens(m, side, i) : [];
    const marks = marksOf(row)[side === "l" ? 0 : 1];
    if (text.length <= LONG || m.long.has(i)) return paint(text, toks, marks, 0, text.length);
    // 很长的行:开头一段,加上第一处改动附近
    const whole = (n) => (/[\udc00-\udfff]/.test(text[n] || "") ? n - 1 : n);
    const first = marks[0]?.[0] ?? 0;
    const spans = first < 480 ? [[0, 600]] : [[0, 120], [whole(first - 80), Math.min(text.length, first + 400)]];
    let at = 0;
    let out = "";
    const gap = (n) => (n > 0 ? `<button type="button" class="dv-cut" data-dv="line:${i}">还有 ${num(n)} 个字符，显示</button>` : "");
    for (const [s, e] of spans) {
      const end = whole(e);
      out += gap(s - at) + paint(text, toks, marks, s, end);
      at = end;
    }
    return out + gap(text.length - at);
  }

  // 当前版式下要画的行:双栏时一行一排;单栏时每处改动先写去掉的,再写加上的
  function linesOf(m, from, to) {
    const out = [];
    if (m.layout === "split") {
      for (let i = from; i < to; i++) out.push([i, "b"]);
      return out;
    }
    let left = [];
    let right = [];
    let rest = [];
    const flush = () => {
      const names = m.opts.names;
      out.push(...rest);
      if (names && left.length && right.length) out.push([-1, names[0]], ...left, [-1, names[1]], ...right);
      else out.push(...left, ...right);
      left = [];
      right = [];
      rest = [];
    };
    let h;
    for (let i = from; i < to; i++) {
      const row = m.rows[i];
      if (row.h !== h) flush();
      h = row.h;
      if (row.k === "=") out.push([i, "r"]);
      else if (row.k === "t" || row.k === "g") out.push([i, "t"]);
      else if (row.same) right.push([i, "r"]);
      else {
        // 三方对比里只有一边改时,没动的那边就是原来的内容,先写,画成去掉的样子
        if (row.lt !== null) (row.lc === "rest" ? rest : left).push([i, "l"]);
        if (row.rt !== null) (row.rc === "rest" ? rest : right).push([i, "r"]);
      }
    }
    flush();
    return out;
  }

  const cls = (c) => (c ? ` ${c}` : "");
  const no = (n) => (n ? ` data-n="${Number(n)}"` : "");

  function rowHTML(m, [i, side], color) {
    if (i < 0) return `<tr class="name"><td colspan="3">${esc(side)}</td></tr>`;
    const row = m.rows[i];
    const hunk = row.h === undefined ? "" : ` data-h="${row.h}"`;
    if (row.k === "t" || row.k === "g") return `<tr class="${row.k === "g" ? `mark gap${row.small ? " slim" : ""}` : "mark"}"${hunk}><td colspan="${m.layout === "split" ? 4 : 3}">${row.html}</td></tr>`;
    if (side === "b") {
      return `<tr${hunk}><td class="n l${cls(row.lc)}"${no(row.l)}></td><td class="c l${cls(row.lc)}">${code(m, i, "l", color)}</td><td class="n r${cls(row.rc)}"${no(row.r)}></td><td class="c r${cls(row.rc)}">${code(m, i, "r", color)}</td></tr>`;
    }
    const own = side === "l" ? row.lc : row.rc;
    const c = own === "rest" ? "gone" : own;
    const both = row.k === "=" || row.same;
    return `<tr${hunk}><td class="n${cls(c)}"${no(both || side === "l" ? row.l : null)}></td><td class="n${cls(c)}"${no(both || side === "r" ? row.r : null)}></td><td class="c${cls(c)}">${code(m, i, side, color)}</td></tr>`;
  }

  function tableHTML(m, list, color) {
    const cols = m.layout === "split" ? '<col class="cn"><col><col class="cn"><col>' : '<col class="cn"><col class="cn"><col>';
    return `<table role="presentation"><colgroup>${cols}</colgroup><tbody>${list.map((x) => rowHTML(m, x, color)).join("")}</tbody></table>`;
  }

  // 折叠处写出后面那段代码属于哪个函数或小节
  const HEADS = /^\s*(?:(?:export|default|pub(?:\([^)]*\))?|async|static|public|private|protected|abstract|final)\s+)*(?:def|class|fn|func|function|impl|struct|enum|trait|interface|mod|module|namespace)\b|^#{1,6}\s|^\[[^\]]+\]\s*$/;
  function headingFor(m, j) {
    for (let i = j - 1; i >= Math.max(0, j - 400); i--) {
      const text = m.rows[i].rt;
      if (m.rows[i].k === "g") break; // 略去的那段里可能有更近的一个
      if (m.rows[i].k === "=" && text && HEADS.test(text)) return text.trim().replace(/\s*[{:]$/, "").slice(0, 80);
    }
    return "";
  }

  function foldHTML(m, i, j) {
    const n = j - i;
    const at = `${i}-${j}`;
    const head = j < m.rows.length && m.lang ? headingFor(m, j) : "";
    const more =
      n > 2 * STEP
        ? (i > 0 ? `<button type="button" data-dv="down:${at}">往下 ${STEP} 行</button>` : "") +
          (j < m.rows.length ? `<button type="button" data-dv="up:${at}">往上 ${STEP} 行</button>` : "")
        : "";
    return `<div class="dv-fold" data-fold="${at}"><button type="button" class="all" data-dv="all:${at}">${num(n)} 行未改动，展开</button>${more}${head ? `<span class="in">${safe(head)}</span>` : ""}</div>`;
  }

  // 画 rows 的 [from, to)。budget 里的行当场上色,其余滚到附近再上
  function sectionsHTML(m, from, to, budget = { rows: 2 * CHUNK }) {
    let out = "";
    eachRun(m.shown, from, to, (i, j, on) => {
      if (!on) {
        out += foldHTML(m, i, j);
        return;
      }
      const list = linesOf(m, i, j);
      for (let s = 0; s < list.length; s += CHUNK) {
        const part = list.slice(s, s + CHUNK);
        const color = Boolean(m.lang) && budget.rows > 0;
        budget.rows -= part.length;
        const id = ++serial;
        m.sections.set(id, part);
        out += `<div class="dv-sec" data-sec="${id}"${m.lang && !color ? " data-raw" : ""} style="--rows:${part.length}">${tableHTML(m, part, color)}</div>`;
      }
    });
    return out;
  }

  /* ------------------------------------------------------------ 外框与说明 */

  let preferred = UI.store.get("diff-layout") === "unified" ? "unified" : "split";
  const narrow = () => (globalThis.innerWidth || 1440) <= 820;
  const wanted = (m, width) => {
    if (m.opts.layout) return m.opts.layout;
    if (m.oneSided) return "unified"; // 整份新增或整份删除,另一栏全是空的
    if (width ? width < NARROW : narrow()) return "unified";
    return preferred;
  };

  function barHTML(m) {
    const { left, right, bar, keys } = m.opts;
    if (bar === false) return "";
    const hunks = m.hunks
      ? `<span class="dv-nav"><button type="button" class="btn quiet sm" data-dv="prev" title="上一处改动（P）" aria-label="上一处改动">↑</button><output aria-live="polite">${num(m.hunks)} 处改动</output><button type="button" class="btn quiet sm" data-dv="next" title="下一处改动（N）" aria-label="下一处改动">↓</button></span>`
      : "";
    const seg = m.opts.layout || m.oneSided
      ? ""
      : `<span class="seg" role="group" aria-label="版式">${[["split", "双栏"], ["unified", "单栏"]].map(([v, n]) => `<button type="button" data-dv="layout:${v}" aria-pressed="${m.layout === v}">${n}</button>`).join("")}</span>`;
    const name = (html, side) => `<span class="dv-name ${side}">${html}</span>`;
    return `<div class="dv-bar"><div class="dv-names">${name(keys?.[0] ?? esc(left || "改动前"), "l")}${name(keys?.[1] ?? esc(right || "改动后"), "r")}</div><div class="dv-tools">${hunks}${seg}</div></div>`;
  }

  function shell(m, before = "") {
    m.layout = wanted(m);
    const { opts } = m;
    const tone = opts.tone ? ` toned ${esc(opts.tone)}` : "";
    const html = `<div id="dv-${m.id}" class="dv ${COLS[m.layout]}${tone}${opts.className ? ` ${opts.className}` : ""}" data-diff tabindex="0" role="group" aria-label="${esc(opts.label || "改动对比")}" style="--digits:${m.digits}">${barHTML(m)}${before}<div class="dv-body">${sectionsHTML(m, 0, m.rows.length)}</div></div>`;
    later(() => attach(m));
    return html;
  }

  const COLS = { split: "cols-2", unified: "cols-1" }; // 公共样式里 .split 是分栏手柄

  const later = (fn) => (globalThis.queueMicrotask ? queueMicrotask(fn) : setTimeout(fn, 0));

  const say = (title, body = "") => `<div class="dv dv-say"><p class="lead">${title}</p>${body}</div>`;
  const strip = (html) => `<p class="dv-strip">${html}</p>`;

  const mode = (n) => (Number(n) & 0o7777).toString(8).padStart(4, "0");
  const KIND = { File: "文件", Dir: "目录", Symlink: "符号链接" };

  function modeText(before, after) {
    const run = (n) => (Number(n) & 0o111) !== 0;
    const what = run(before) === run(after) ? "" : run(after) ? "，变为可执行" : "，不再可执行";
    return `权限 <b>${mode(before)}</b> 改为 <b>${mode(after)}</b>${what}`;
  }

  const pathHTML = (path) => {
    const dir = UI.fmt.dir(path);
    return `<code>${dir ? `<span class="dir">${safe(dir)}/</span>` : ""}${safe(UI.fmt.base(path))}</code>`;
  };
  const renameHTML = (from, to) =>
    `<dl class="dv-ren"><dt>旧名</dt><dd>${pathHTML(from)}</dd><dt>新名</dt><dd>${pathHTML(to)}</dd></dl>`;

  function sizeText(before, after) {
    const { bytes } = UI.fmt;
    if (!before?.exists && !after?.exists) return "";
    if (!before?.exists) return `新文件，${bytes(after.size)}。`;
    if (!after?.exists) return `已删除，原来 ${bytes(before.size)}。`;
    return before.size === after.size ? `大小没有变，仍是 ${bytes(after.size)}。` : `大小从 ${bytes(before.size)} 变为 ${bytes(after.size)}。`;
  }
  const hashText = (before, after) => {
    const one = (name, s) => (s?.exists && s.hash ? `<dt>${name}</dt><dd><code>${esc(UI.fmt.hash(s.hash))}</code></dd>` : "");
    const rows = one("改动前摘要", before) + one("改动后摘要", after);
    return rows ? `<dl class="dv-ren">${rows}</dl>` : "";
  };

  /* payload 是 /api/diff 的返回,或 lines() 的返回,或自己拼的 { rows, is_binary, truncated }。
     rows: [{ change_kind: equal|add|delete|modify, left_lineno, left_text, right_lineno, right_text }]
     选项见 docs/ui-diff.md。 */
  function html(payload, opts = {}) {
    if (!payload) return say("没有可以对比的内容。");
    const { before_meta: b, after_meta: a, attribution: at } = payload;
    const rows = payload.rows || [];
    const path = opts.path ?? payload.selected_path ?? at?.dst_path ?? at?.rel_path ?? "";
    const notes = [];
    const hashes = Boolean(b?.exists && a?.exists && b.hash && a.hash);
    const same = hashes && b.hash === a.hash;
    const isDir = (a?.exists ? a : b)?.kind === "Dir";

    if (at?.op === "Rename" && at.dst_path) {
      const names = renameHTML(at.rel_path, at.dst_path);
      if (at.audit_reason === "rename_exchange") return say("两边互换了名字，内容都没有变。", names);
      // 改名时 before 是目标位置原来的东西,不是旧名的内容
      if (!b?.exists || b.kind === "Dir" || same) return say(isDir ? "目录改名，里面的内容没有变。" : "改名，内容没有变。", names);
      notes.push(`<div class="dv-strip">改名，并替换了新名处原有的文件。下面是新名处的前后对比。${names}</div>`);
    } else if (b?.exists && a?.exists) {
      const turned = b.kind !== a.kind;
      if (turned) notes.push(strip(`从${KIND[b.kind] || "未知类型"}变成了${KIND[a.kind] || "未知类型"}。`));
      const chmod = !turned && b.mode !== a.mode && b.mode !== undefined && a.mode !== undefined;
      if (chmod && (same || isDir)) return say(`${modeText(b.mode, a.mode)}。`, "<p>内容没有变。</p>");
      if (chmod) notes.push(strip(`${modeText(b.mode, a.mode)}。`));
    }

    if (payload.is_binary) return notes.join("") + say("二进制文件，不能逐行对比。", `<p>${same ? "内容没有变。" : sizeText(b, a)}</p>${hashText(b, a)}`);
    if (payload.truncated) {
      const lost = Number(payload.omitted_changed_rows) || 0;
      const unread = Number(payload.left_unread_bytes) > 0 || Number(payload.right_unread_bytes) > 0;
      if (lost) notes.push(strip(`改动太多，<b>有 ${num(lost)} 行改动没有显示。</b>`));
      if (unread || !lost) notes.push(strip("文件太大，<b>有一部分内容没有比较，里面可能还有改动。</b>"));
    }
    if (!rows.length) {
      if (isDir) return say(!b?.exists ? "新建了一个目录。" : !a?.exists ? "删除了一个目录。" : "这是一个目录，没有逐行内容。");
      if (a?.exists && !b?.exists) return notes.join("") + say(a.size ? "新文件，但内容没有读到。" : "新建了一个空文件。");
      if (b?.exists && !a?.exists) return notes.join("") + say(b.size ? "已删除，但原来的内容没有读到。" : "删除了一个空文件。");
      if (payload.eol_only) return notes.join("") + say("文字相同，只有换行不同。");
      if (hashes && !same) return notes.join("") + say("两个版本不同，但没有可以逐行显示的内容。");
      return notes.join("") + say(a?.exists || b?.exists ? "两边都是空文件。" : "没有逐行的内容改动。");
    }

    const m = makeModel(fromPayload(rows, opts.tone, payload.omitted), { ...opts, path });
    if (!m.hunks) {
      const text = payload.truncated
        ? "比较过的部分没有改动。"
        : payload.eol_only || (hashes && !same)
          ? "文字相同，只有换行符或文件末尾的换行不同。"
          : opts.equalNote === false ? "" : "两边内容相同。";
      if (text) notes.push(strip(text));
    } else if (b?.exists && b.size && a?.exists && a.size === 0) notes.push(strip("文件被清空了。"));
    return shell(m, notes.join(""));
  }

  const unified = (payload, opts = {}) => html(payload, { bar: false, ...opts, layout: "unified" });

  /* ------------------------------------------------------------ 三方对比 */

  /* 起点与两边逐段对齐。每段 { kind, o, a, b },后三项是 [起, 止):
     same 未改动,a / b 只有一边改,both 两边改得一样,clash 两边改得不同 */
  function regions(O, A, B) {
    const link = (X) => {
      const to = new Int32Array(O.length).fill(-1);
      for (const [i, j] of matchLines(O, X)) to[i] = j;
      return to;
    };
    const ma = link(A);
    const mb = link(B);
    const out = [];
    let o = 0;
    let a = 0;
    let b = 0;
    const equal = (X, x0, x1, Y, y0, y1) => {
      if (x1 - x0 !== y1 - y0) return false;
      for (let k = 0; k < x1 - x0; k++) if (X[x0 + k] !== Y[y0 + k]) return false;
      return true;
    };
    for (let i = 0; i <= O.length; i++) {
      const end = i === O.length;
      if (!end && (ma[i] < 0 || mb[i] < 0)) continue;
      const a1 = end ? A.length : ma[i];
      const b1 = end ? B.length : mb[i];
      if (i > o || a1 > a || b1 > b) {
        const kept = (X, x, x1) => equal(O, o, i, X, x, x1);
        const kind = kept(A, a, a1) ? "b" : kept(B, b, b1) ? "a" : equal(A, a, a1, B, b, b1) ? "both" : "clash";
        out.push({ kind, o: [o, i], a: [a, a1], b: [b, b1] });
      }
      if (end) break;
      const last = out[out.length - 1];
      if (last?.kind === "same") for (const k of ["o", "a", "b"]) last[k][1]++;
      else out.push({ kind: "same", o: [i, i + 1], a: [a1, a1 + 1], b: [b1, b1 + 1] });
      o = i + 1;
      a = a1 + 1;
      b = b1 + 1;
    }
    return out;
  }

  /* 合并接口给的文本带冲突标记,没有起点。拆成与 regions 同样的段。
     文本里本来就有的标记样的行也会被当成标记,所以只用于显示。 */
  function parseMarked(text) {
    const src = splitLines(text);
    const A = [];
    const B = [];
    const parts = [];
    let side = "";
    let a = 0;
    let b = 0;
    const close = (kind) => {
      if (A.length > a || B.length > b) parts.push({ kind, o: null, a: [a, A.length], b: [b, B.length] });
      a = A.length;
      b = B.length;
    };
    for (const line of src) {
      if (!side && line.startsWith("<<<<<<< ")) {
        close("same");
        side = "a";
      } else if (side === "a" && line === "=======") side = "b";
      else if (side && line.startsWith(">>>>>>> ")) {
        close("clash");
        side = "";
      } else {
        if (side !== "b") A.push(line);
        if (side !== "a") B.push(line);
      }
    }
    close(side ? "clash" : "same");
    return { O: null, A, B, parts };
  }

  /* 三方对比:左边 a,右边 b,各用自己的身份色;逐处写明是谁改的。
     { base, a: { text, label, who }, b: { … } },或 { marked, a: { label, who }, b: { … } }(合并接口的冲突文本)。 */
  function three({ base, marked, a, b }, opts = {}) {
    const given = marked === undefined || marked === null;
    let O;
    let A;
    let B;
    let parts;
    if (given) {
      [O, A, B] = [base, a.text, b.text].map(splitLines);
      parts = regions(O, A, B);
    } else ({ O, A, B, parts } = parseMarked(marked));
    const label = [a.label || "一边", b.label || "另一边"];
    const rows = [];
    let h = -1;
    const clashes = parts.filter((p) => p.kind === "clash").length;
    let nth = 0;
    let total = 0;
    let cut = false;
    for (const p of parts) {
      if (total > MAX_ROWS) {
        cut = true;
        break;
      }
      const [a0, a1] = p.a;
      const [b0, b1] = p.b;
      if (p.kind === "same") {
        for (let k = 0; k < a1 - a0; k++) rows.push({ k: "=", l: a0 + k + 1, lt: A[a0 + k], r: b0 + k + 1, rt: B[b0 + k] });
        continue;
      }
      h++;
      const o = p.o ? O.slice(...p.o) : null;
      if (Math.max(a1 - a0, b1 - b0) > 2 * MAX_ROWS) cut = true;
      const left = A.slice(a0, Math.min(a1, a0 + 2 * MAX_ROWS));
      const right = B.slice(b0, Math.min(b1, b0 + 2 * MAX_ROWS));
      total += Math.max(left.length, right.length);
      let title;
      if (p.kind === "clash") {
        const origin = !o ? "" : o.length
          ? `<details><summary>看起点</summary><pre>${o.map((t) => safe(t.length > LONG ? `${t.slice(0, LONG)}…` : t)).join("\n")}</pre></details>`
          : '<span class="muted">起点这里没有内容</span>';
        title = `<b>两边都改了这里${clashes > 1 ? `，${++nth}/${clashes}` : ""}</b>${origin}`;
      } else if (p.kind === "both") title = "两边改得一样";
      else {
        const [who, lost] = p.kind === "a" ? [label[0], !left.length] : [label[1], !right.length];
        title = `只有 ${esc(who)} ${lost ? "删了这里" : "改了这里"}`;
      }
      rows.push({ k: "t", h, html: `<div class="${p.kind}">${title}</div>` });
      // 行内标记:有起点就各自和起点比,没有起点就两边互比
      const refs = (list) => {
        const out = [];
        if (o) for (const [i, j] of pairUp(o, list)) if (i !== null && j !== null) out[j] = o[i];
        return out;
      };
      const ra = refs(left);
      const rb = refs(right);
      const same = p.kind === "both";
      const lc = p.kind === "b" ? "rest" : same ? "agreed" : "side-a";
      const rc = p.kind === "a" ? "rest" : same ? "agreed" : "side-b";
      for (const [i, j] of pairUp(left, right)) {
        const row = {
          k: "x", h, same,
          l: i === null ? null : a0 + i + 1, lt: i === null ? null : left[i], lc: i === null ? "nil" : lc,
          r: j === null ? null : b0 + j + 1, rt: j === null ? null : right[j], rc: j === null ? "nil" : rc,
        };
        if (o) row.ref = { l: lc === "rest" ? undefined : ra[i], r: rc === "rest" ? undefined : rb[j] };
        rows.push(row);
      }
    }
    if (!rows.length) return say("两边都是空文件。");
    const key = (side, i) => `<span class="who ${esc(side.who || "sys")}">${esc(label[i])}</span>`;
    const twins = (a.who || "sys") === (b.who || "sys") ? " twins" : "";
    const pickCls = { a: " pick-a", b: " pick-b", base: " pick-base" }[opts.pick] || "";
    const m = makeModel(rows, {
      ...opts,
      tone: null,
      className: `three a-${esc(a.who || "sys")} b-${esc(b.who || "sys")}${twins}${pickCls}`,
      keys: [key(a, 0), key(b, 1)],
      names: label,
      label: opts.label || `${label[0]} 与 ${label[1]} 的改动对比`,
    });
    const notes = [];
    if (opts.truncated || cut) notes.push(strip("文件太大，没有全部显示。<b>后面可能还有没显示出来的改动。</b>"));
    if (!total && !m.hunks) notes.push(strip(given ? "两边都和起点相同。" : "这里没有冲突的内容。"));
    return shell(m, notes.join(""));
  }

  // 只显示一份内容,带行号和高亮
  function text(content, opts = {}) {
    const rows = splitLines(content).map((t, i) => ({ k: "=", l: null, lt: t, r: i + 1, rt: t }));
    if (!rows.length) return say("空文件。");
    return shell(makeModel(rows, { label: "文件内容", ...opts, bar: false, layout: "unified", className: "one" }));
  }

  /* ---------------------------------------------------------------- 行为 */

  const modelOf = (el) => {
    const root = el?.closest?.("[data-diff]");
    return root ? models.get(Number(root.id.slice(3))) : undefined;
  };

  function scroller(el) {
    for (let p = el.parentElement; p && p !== document.body; p = p.parentElement) {
      if (/auto|scroll/.test(getComputedStyle(p).overflowY) && p.scrollHeight > p.clientHeight) return p;
    }
    return null;
  }

  // 放进页面以后:按实际宽度定单双栏;远处的段滚到附近再上色
  function attach(m, tries = 0) {
    const root = rootOf(m);
    if (!root) {
      // 调用方可能晚一点才放进页面
      if (tries < 5) setTimeout(() => attach(m, tries + 1), 50 << tries);
      return;
    }
    if (m.attached) return;
    m.attached = true;
    fit(m, root, false);
    colorLater(m, root);
    if (!m.opts.layout && globalThis.ResizeObserver) {
      m.size = new ResizeObserver(() => (root.isConnected ? fit(m, root) : m.size.disconnect()));
      m.size.observe(root);
    }
  }

  function fit(m, root, keep = true) {
    const width = root.clientWidth;
    if (!width) return; // 在没打开的视图里
    root.classList.toggle("tight", width < NARROW);
    const next = wanted(m, width);
    if (next !== m.layout) relayout(m, root, next, keep);
  }

  function colorLater(m, root) {
    m.watch?.disconnect();
    const raw = root.querySelectorAll("[data-raw]");
    if (!raw.length || !globalThis.IntersectionObserver) return;
    m.watch = new IntersectionObserver(
      (seen) => {
        for (const { isIntersecting, target } of seen) {
          if (!isIntersecting) continue;
          m.watch.unobserve(target);
          if (!target.hasAttribute("data-raw") || target.contains(document.activeElement) || selecting(target)) continue;
          redraw(m, target);
          light(m, target);
        }
      },
      { root: scroller(root), rootMargin: "800px 0px" },
    );
    raw.forEach((el) => m.watch.observe(el));
  }

  const selecting = (el) => {
    const s = document.getSelection?.();
    return Boolean(s && !s.isCollapsed && s.containsNode(el, true));
  };

  function redraw(m, el) {
    el.innerHTML = tableHTML(m, m.sections.get(Number(el.dataset.sec)) || [], true);
    el.removeAttribute("data-raw");
  }

  function relayout(m, root, layout, keep = true) {
    // 版式变了,眼前的那处改动留在原来的高度;刚画出来或改动不在视野里时不动滚动位置
    const box = scroller(root);
    const top = box ? box.getBoundingClientRect().top : 0;
    const bottom = Math.min(globalThis.innerHeight, box ? box.getBoundingClientRect().bottom : Infinity);
    const inView = (r) => r.getBoundingClientRect().top >= top && r.getBoundingClientRect().top < bottom;
    const anchor = keep ? [...root.querySelectorAll("tr[data-h]")].find(inView) : undefined;
    const y = anchor?.getBoundingClientRect().top;
    m.layout = layout;
    for (const [name, c] of Object.entries(COLS)) root.classList.toggle(c, name === layout);
    m.sections.clear();
    root.querySelector(".dv-body").innerHTML = sectionsHTML(m, 0, m.rows.length);
    root.querySelectorAll('[data-dv^="layout:"]').forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.dv === `layout:${layout}`)));
    if (anchor) {
      const now = root.querySelector(`tr[data-h="${anchor.dataset.h}"]`);
      if (now) (box || globalThis).scrollBy(0, now.getBoundingClientRect().top - y);
    }
    colorLater(m, root);
    light(m, root);
  }

  function expand(m, root, how, from, to) {
    const el = root.querySelector(`[data-fold="${from}-${to}"]`);
    if (!el) return;
    const [i, j] = how === "down" ? [from, from + STEP] : how === "up" ? [to - STEP, to] : [from, to];
    m.shown.fill(1, i, j);
    const box = document.createElement("div");
    box.innerHTML = sectionsHTML(m, from, to, { rows: CHUNK });
    const next = box.querySelector(`[data-dv^="${how}:"]`) || box.querySelector("button");
    el.replaceWith(...box.childNodes);
    (next || root).focus({ preventScroll: true });
    colorLater(m, root);
  }

  // 当前所在的那处改动:行号变色
  function light(m, scope) {
    scope.querySelectorAll("tr.at").forEach((r) => r.classList.remove("at"));
    if (m.cursor >= 0) scope.querySelectorAll(`tr[data-h="${m.cursor}"]`).forEach((r) => r.classList.add("at"));
  }

  function jump(m, root, step) {
    if (!m.hunks) return;
    let to = m.cursor + step;
    if (m.cursor < 0) to = step > 0 ? 0 : m.hunks - 1;
    m.cursor = (to + m.hunks) % m.hunks;
    light(m, root);
    const row = root.querySelector(`tr[data-h="${m.cursor}"]`);
    if (row) {
      // 先露出来,浏览器才会给没排过版的段算出真实高度;再停在顶栏下面三行处。只滚装着差异的那一层
      row.scrollIntoView({ block: "nearest" });
      const bar = root.querySelector(".dv-bar");
      const box = scroller(root);
      const top = bar ? bar.offsetHeight + (parseFloat(getComputedStyle(bar).top) || 0) : 0;
      const edge = box ? box.getBoundingClientRect().top : 0;
      (box || globalThis).scrollBy(0, row.getBoundingClientRect().top - edge - top - 64);
    }
    const out = root.querySelector(".dv-nav output");
    if (out) out.textContent = `${m.cursor + 1} / ${m.hunks}`;
  }

  function setLayout(m, root, layout) {
    preferred = layout;
    UI.store.set("diff-layout", layout);
    relayout(m, root, layout);
  }

  document.addEventListener("click", (e) => {
    const b = e.target.closest?.("[data-dv]");
    const m = b && modelOf(b);
    if (!m) return;
    const root = rootOf(m);
    const [what, arg = ""] = b.dataset.dv.split(":");
    if (what === "next" || what === "prev") jump(m, root, what === "next" ? 1 : -1);
    else if (what === "layout") {
      if (arg !== m.layout) setLayout(m, root, arg);
    } else if (what === "line") {
      m.long.add(Number(arg));
      const sec = b.closest(".dv-sec");
      redraw(m, sec);
      light(m, sec);
      root.focus({ preventScroll: true });
    } else expand(m, root, what, ...arg.split("-").map(Number));
  });

  // N、P 在改动之间跳。焦点在差异里,或在只装着一份差异的滚动区上才有效,不抢别处的按键
  document.addEventListener("keydown", (e) => {
    const step = { n: 1, p: -1 }[e.key];
    if (!step || e.ctrlKey || e.metaKey || e.altKey || e.isComposing) return;
    const t = e.target;
    if (!t.closest || t === document.body || t.closest("input,select,textarea,[contenteditable]")) return;
    let root = t.closest("[data-diff]");
    if (!root) {
      const inside = t.querySelectorAll("[data-diff]");
      if (inside.length === 1) root = inside[0];
    }
    const m = modelOf(root);
    if (!m) return;
    e.preventDefault();
    jump(m, root, step);
  });

  // 双栏时只选中按下的那一栏,复制出来不会两边混在一起
  document.addEventListener("pointerdown", (e) => {
    const cell = e.target.closest?.(".dv.cols-2 td.c");
    if (cell) cell.closest(".dv").dataset.pick = cell.classList.contains("l") ? "l" : "r";
  });

  // 视图想用自己的按键时:UI.diff.of(容器)?.next()
  function of(el) {
    const root = el?.matches?.("[data-diff]") ? el : el?.querySelector?.("[data-diff]");
    const m = modelOf(root);
    if (!m) return null;
    return {
      hunks: m.hunks,
      next: () => jump(m, root, 1),
      prev: () => jump(m, root, -1),
      setLayout: (layout) => setLayout(m, root, layout === "unified" ? "unified" : "split"),
    };
  }

  UI.diff = { html, unified, three, text, lines, of };
})();
