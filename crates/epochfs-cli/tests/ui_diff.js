// 差异组件的检查。由 ui_diff.rs 用 node 运行:node ui_diff.js <assets/ui>。不联网,不需要浏览器。
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const document = { querySelector: () => null, getElementById: () => null, addEventListener() {} };
const window = {};
const context = vm.createContext({ document, window, console, setTimeout: () => 0 });
context.window.document = document;
for (const name of ["core.js", "diff.js"]) {
  vm.runInContext(fs.readFileSync(path.join(process.argv[2], name), "utf8"), context, { filename: name });
}
const { diff } = vm.runInContext("UI", context);

const file = (o) => ({ exists: true, kind: "File", size: 9, mode: 0o644, hash: "aa".repeat(32), ...o });
const none = { exists: false, kind: null, size: 0, mode: 0, hash: null };
const plain = (html) => html.replace(/<[^>]*>/g, "").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, "&");

// 组件自己会写的标签和属性。别的都说明有外来文字变成了 HTML
const TAGS = new Set("table colgroup col tbody tr td mark i span div p b dl dt dd code button output details summary pre".split(" "));
const ATTRS = new Set("class id style role title type data-n data-h data-dv data-fold data-sec data-raw data-diff tabindex colspan aria-label aria-live aria-pressed".split(" "));
function onlyOurTags(html, what) {
  const rest = html.replace(/<(\/?)([a-z]+)((?:\s+[a-z-]+(?:="[^"<>]*")?)*)\s*>/g, (all, close, tag, attrs) => {
    assert(TAGS.has(tag), `${what}: <${tag}>`);
    for (const [, name] of attrs.matchAll(/\s+([a-z-]+)(?:="[^"]*")?/g)) assert(ATTRS.has(name), `${what}: ${name}`);
    return "";
  });
  assert(!/[<>]/.test(rest), `${what}: ${rest.match(/.{0,40}[<>].{0,40}/)?.[0]}`);
}

const EVIL = [
  `<img src=x onerror=alert(1)>`,
  `"><script>alert(1)</script>`,
  `' onmouseover='alert(1)`,
  `</td></tr></table><h1>x`,
  `<!-- "${"`"} /* '''`,
  `&lt;b&gt; &amp; &#60;`,
];

const checks = {
  "repository text never becomes HTML"() {
    const before = ["def a():", ...EVIL, "end"].join("\n");
    const after = ["def a():", ...EVIL.map((t) => t.replace(/x|1/g, "yy")), "end"].join("\n");
    const evil = EVIL.join("");
    const paths = ["a.py", "a.js", "a.html", "a.md", "a.css", "a.yaml", "a.toml", "a.json", "a.rs", "a.sh", "a.sql", "a.unknown", evil, "__proto__", "x.constructor"];
    for (const p of paths) {
      for (const layout of ["split", "unified"]) {
        const names = { left: evil, right: evil, label: evil, path: p, layout };
        const html = diff.html(diff.lines(before, after), names);
        onlyOurTags(html, `html ${p} ${layout}`);
        for (const line of EVIL) assert(plain(html).includes(line), `${p} lost ${line}`);
        onlyOurTags(diff.html(diff.lines(before, after), { ...names, tone: evil }), `tone ${p}`);
        const a = { text: after, label: evil, who: evil };
        onlyOurTags(diff.three({ base: before, a, b: { ...a, text: "z" } }, { path: p, layout }), `three ${p}`);
        const marked = `<<<<<<< x\n${before}\n=======\n${after}\n>>>>>>> y\n`;
        onlyOurTags(diff.three({ marked, a, b: a }, { path: p, layout }), `marked ${p}`);
      }
      onlyOurTags(diff.text(before, { path: p }), `text ${p}`);
    }
    for (const attribution of [{ op: "Rename", rel_path: evil, dst_path: `${evil}/b` }, { op: "Write", rel_path: evil }]) {
      for (const after_meta of [file(), file({ mode: 0o755 }), file({ kind: evil, hash: evil })]) {
        for (const before_meta of [none, file({ hash: "bb".repeat(32) })]) {
          for (const is_binary of [true, false]) onlyOurTags(diff.html({ rows: [], is_binary, before_meta, after_meta, attribution }), "notes");
        }
      }
    }
  },
  "long lines and folds stay escaped"() {
    const long = "<b>".repeat(4000);
    const same = Array.from({ length: 80 }, (_, i) => (i === 60 ? "def <b>x</b>():" : `<i>${i}`));
    const html = diff.html(diff.lines([long, ...same, "a"].join("\n"), [`${long}!`, ...same, "b"].join("\n")), { path: "a.py", layout: "split" });
    onlyOurTags(html, "long");
    assert.match(html, /个字符，显示/);
    assert.match(html, /74 行未改动，展开/);
  },
  "invisible characters are spelled out"() {
    const html = diff.html(diff.lines("ok", "ok\u202e\u200b\u0007"), { layout: "split" });
    for (const code of ["U+202E", "U+200B", "U+0007"]) assert(html.includes(code), code);
    assert(!/[\u202e\u200b\u0007]/.test(html));
  },
  "line comparison rebuilds both sides"() {
    let seed = 7;
    const rnd = (n) => (seed = (seed * 16807) % 2147483647) % n;
    for (let t = 0; t < 400; t++) {
      const a = Array.from({ length: rnd(40) }, () => `w${rnd(6)}`);
      const b = [...a];
      for (let i = rnd(12); i--; ) b.splice(rnd(b.length + 1), rnd(3), `w${rnd(6)}`);
      const { rows } = diff.lines(a.join("\n"), b.join("\n"));
      assert.equal(rows.filter((r) => r.left_lineno).map((r) => r.left_text).join(), a.join());
      assert.equal(rows.filter((r) => r.right_lineno).map((r) => r.right_text).join(), b.join());
      assert(rows.every((r) => r.change_kind !== "equal" || r.left_text === r.right_text));
    }
  },
  "a change late in a long file is shown"() {
    const a = Array.from({ length: 20000 }, (_, i) => `line ${i}`);
    const b = [...a];
    b[17000] = "late change";
    const r = diff.lines(a.join("\n"), b.join("\n"));
    assert.equal(r.truncated, false);
    assert.equal(r.changed, 1);
    assert(plain(diff.unified(r)).includes("late change"));
    assert(plain(diff.three({ base: a.join("\n"), a: { text: b.join("\n") }, b: { text: a.join("\n") } }, { layout: "split" })).includes("late change"));
  },
  "too many changes are reported as truncated"() {
    const many = Array.from({ length: 9000 }, (_, i) => `x${i}`).join("\n");
    const r = diff.lines("", many);
    assert.deepEqual([r.truncated, r.changed, r.rows.length], [true, 9000, 4000]);
    assert.match(plain(diff.html(r)), /有 5,000 行改动没有显示/);
  },
  "a truncated payload is never called identical"() {
    const rows = [{ change_kind: "equal", left_lineno: 1, left_text: "a", right_lineno: 1, right_text: "a" }];
    const html = diff.html({ rows, truncated: true, before_meta: file(), after_meta: file({ hash: "bb" }) });
    assert(!html.includes("相同"));
    assert.match(html, /可能还有/);
  },
  "lines the server left out are counted where they belong"() {
    const line = (n, kind = "equal", right = `t${n}`) => ({ change_kind: kind, left_lineno: n, left_text: `t${n}`, right_lineno: n, right_text: right });
    const rows = [...Array.from({ length: 40 }, (_, i) => line(8000 + i)), line(8040, "modify", "late change"), line(8041)];
    const omitted = [{ row: 0, changed: false, left_start: 1, left_lines: 7999, right_start: 1, right_lines: 7999 }];
    const quiet = plain(diff.html({ rows, omitted, truncated: false }));
    assert.match(quiet, /还有 7,999 行未改动，文件太长，没有传到页面.*37 行未改动，展开.*late change/s);
    assert(!/可能还有|没有显示/.test(quiet));
    const lost = [{ row: 41, changed: true, left_start: 8041, left_lines: 12, right_start: 8041, right_lines: 15 }];
    const loud = plain(diff.html({ rows, omitted: [...omitted, ...lost], truncated: true, omitted_changed_rows: 27, left_unread_bytes: 0, right_unread_bytes: 0 }));
    assert.match(loud, /有 27 行改动没有显示.*late change.*约 15 行没有显示/s);
    assert.match(plain(diff.html({ rows, truncated: true, omitted_changed_rows: 0, left_unread_bytes: 9, right_unread_bytes: 0 })), /有一部分内容没有比较/);
    onlyOurTags(diff.html({ rows, omitted: [{ row: 0, changed: false, left_lines: "<b>", right_lines: 1 }] }), "omitted");
  },
  "renames, modes, binary and empty files each say what happened"() {
    const add = [{ change_kind: "add", right_lineno: 1, right_text: "body" }];
    const rename = { op: "Rename", rel_path: "docs/old.md", dst_path: "docs/new.md" };
    const seen = (payload) => plain(diff.html(payload));
    const moved = seen({ rows: add, before_meta: none, after_meta: file(), attribution: rename });
    assert.match(moved, /内容没有变.*docs\/old\.md.*docs\/new\.md/s);
    assert(!moved.includes("body"));
    const over = seen({ rows: add, before_meta: file({ hash: "bb" }), after_meta: file(), attribution: rename });
    assert.match(over, /替换了新名处原有的文件.*body/s);
    assert.match(seen({ rows: [], before_meta: file(), after_meta: file({ mode: 0o755 }) }), /0644 改为 0755，变为可执行.*内容没有变/s);
    assert.match(seen({ rows: [], is_binary: true, before_meta: file(), after_meta: file({ hash: "bb", size: 2048 }) }), /二进制.*从 9 B 变为 2\.0 KiB/s);
    assert.match(seen({ rows: [], before_meta: none, after_meta: file({ size: 0 }) }), /新建了一个空文件/);
    assert.match(seen({ rows: [], before_meta: file({ size: 0 }), after_meta: none }), /删除了一个空文件/);
    assert.match(seen(diff.lines("a\nb\n", "a\r\nb\r\n")), /只有换行符/);
  },
  "three-way tells whose change it is"() {
    const base = "1\n2\n3\n4\n5\n6\n7\n";
    const html = diff.three(
      { base, a: { text: base.replace("2", "A").replace("6", "both"), label: "甲" }, b: { text: base.replace("4", "B").replace("6", "both"), label: "乙" } },
      { layout: "split" },
    );
    assert.match(plain(html), /只有 甲 改了这里.*只有 乙 改了这里.*两边改得一样/s);
    const clash = diff.three({ base, a: { text: base.replace("4", "A") }, b: { text: base.replace("4", "B") } }, { layout: "split" });
    assert.match(plain(clash), /两边都改了这里看起点4/);
    for (const other of ["add", "del"]) assert(!new RegExp(`class="[cn] [lr] ${other}"`).test(html + clash), "three-way must not use add/del colours");
    const marked = diff.three({ marked: "x\n<<<<<<< main\n1\n=======\n2\n>>>>>>> dev\ny\n", a: { label: "main" }, b: { label: "dev" } });
    assert(!/[<>=]{7}/.test(plain(marked)));
  },
};

for (const [name, run] of Object.entries(checks)) {
  try {
    run();
  } catch (e) {
    console.error(`FAILED: ${name}\n${e.stack}`);
    process.exitCode = 1;
  }
}
console.log(`${Object.keys(checks).length} checks`);

// 复用现有的 Node 测试入口，保证 cargo test 也运行视图交互检查。
require("./ui_views.js");
