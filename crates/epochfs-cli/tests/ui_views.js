// node tests/ui_views.js [assets/ui]。只模拟 DOM、时间和本地接口，走实际视图入口和事件处理器。
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { test } = require("node:test");
const flush = () => new Promise((resolve) => setImmediate(resolve));
const noop = () => {};

function workbench(api) {
  const nodes = new Map();
  const timers = new Map();
  let now = 0;
  function $(id) {
    if (!nodes.has(id)) {
      const listeners = {};
      nodes.set(id, {
        id, dataset: {}, parentElement: {}, classList: { toggle: noop, add: noop, remove: noop },
        addEventListener(type, f) { listeners[type] = f; },
        fire(type, target = this, key) { return listeners[type]({ target, key, preventDefault: noop }); },
        click() { return this.fire("click"); },
        setAttribute: noop, replaceChildren: noop, contains: () => false, focus: noop,
        getBoundingClientRect: () => ({ top: 0 }), closest() { return this; },
        querySelectorAll: () => [],
        querySelector(selector) {
          const seq = this.innerHTML?.match(/data-seq="(\d+)"/);
          return selector === "[data-seq]" && seq ? { dataset: { seq: seq[1] } } : null;
        },
      });
    }
    return nodes.get(id);
  }
  const document = { ...$("document"), body: $("body"), documentElement: $("html"), getElementById: $ };
  const window = { ...$("window"), location: { pathname: "/", search: "" },
    history: { pushState: noop, replaceState: noop }, matchMedia: () => ({ matches: false }) };
  const context = vm.createContext({
    document, window, URLSearchParams, console, performance: { now: () => now },
    setTimeout(f, ms) { timers.set(f, ms); return f; },
    clearTimeout(f) { timers.delete(f); }, setInterval: noop,
  });
  const run = (name) => vm.runInContext(fs.readFileSync(path.join(process.argv[2] || path.join(__dirname, "../assets/ui"), name + ".js"), "utf8"), context, { filename: name });
  run("core");
  const ui = vm.runInContext("UI", context);
  Object.assign(ui, {
    api: async (url, opts) => {
      const [route, query] = url.split("?");
      return api(route, new URLSearchParams(query), opts) ?? {};
    },
    splitter: noop, segmented: () => noop, setParams: noop, refreshStatus: noop,
    region: () => ({
      loading: noop, ready: noop, reset: noop, empty: noop,
      error(what, err) { throw err; },
    }),
    branchGraph: { data: async () => ({}), render: noop },
    diff: { html: (data) => data.text || "" },
  });
  function view(id) {
    run("view-" + id);
    ui.state.view = id;
    const v = ui.views.get(id);
    v.mount($("panel-" + id));
    return v;
  }
  async function tick(ms) {
    now += ms;
    for (const [f, delay] of [...timers]) {
      if (delay <= ms && timers.delete(f)) f();
    }
    await flush();
  }
  return { $, ui, run, view, tick };
}

const report = {
  status: "ready", plan_token: "preview-token", changed_paths: ["a"], base: {},
  source: { branch: "work", seq: 2 }, target: { branch: "main", seq: 1 },
  conflicts: [], resolved: [], alerts: [], notices: [], reintroduced: [],
  not_brought_back: [], kept_dirs: [], alerts_not_checked: [], text_merged: [],
};

async function merge(conflict = false) {
  let job;
  const posts = [];
  const w = workbench((route, q, opts) => {
    if (route === "/api/branches") return { branches: [{ branch_id: "work" }, { branch_id: "main" }] };
    if (route === "/api/timeline") return { events: [] };
    if (opts?.method === "POST") {
      posts.push({ route, body: opts.body });
      job = { id: posts.length, action: "preview", source: "work", target: "main", state: "running" };
      return { job };
    }
    const first = conflict && job?.id === 1;
    const result = first
      ? { ...report, status: "conflict", conflicts: [{ kind: "text", path: "a", token: "original", source: { path: "a", kind: "File" } }] }
      : { ...report, resolved: conflict ? [{ rel_path: "a", choice: "source" }] : [] };
    return { test_command: "test", job: job && { ...job, state: "done", report: result } };
  });
  await w.view("merge").load({ reason: "open", params: { from: "work", into: "main" } });
  const { $ } = w;
  $("merge-source").value = "work";
  $("merge-target").value = "main";
  const check = (id, checked) => { $(id).checked = checked; $(id).fire("change"); };
  const preview = async () => { $("btn-merge-preview").click(); await flush(); };
  return { ...w, check, preview, posts };
}

test("预览发出后立即锁定分支和选项，完成后仍可提交原计划", async () => {
  const { $, check, preview, tick, posts } = await merge();
  check("merge-reintroduce", true);
  check("merge-run-test", true);
  const pending = preview();
  const locked = ["merge-source", "merge-target", "merge-reintroduce", "merge-run-test"].map((id) => $(id).disabled);
  await pending;
  await tick(120);
  assert.deepEqual(locked, [true, true, true, true]);
  assert.equal($("btn-merge-execute").disabled, false);
  $("btn-merge-execute").click();
  assert.equal(posts.length, 1);
  await tick(700);
  $("btn-merge-execute").click();
  assert.equal(posts[1].route, "/api/merge/execute");
  assert.equal(posts[1].body.allow_reintroduce, true);
  assert.equal(posts[1].body.plan_token, "preview-token");
  assert.equal(posts[1].body.run_test, undefined);
});

for (const option of ["merge-reintroduce", "merge-run-test"]) {
  test(option + " 在等待期间收到延迟的选项变更，旧结果不能执行", async () => {
    const { $, check, preview, tick, posts } = await merge();
    check(option, true);
    await preview();
    check(option, false);
    await tick(120);
    await tick(700);
    $("btn-merge-execute").click();
    assert.equal(posts.length, 1);
    assert.equal($("btn-merge-execute").disabled, true);
    assert.equal($("btn-merge-preview").disabled, false);
  });
}

test("执行前核对勾选值，未收到 change 也不能执行旧请求", async () => {
  const { $, check, preview, tick, posts } = await merge();
  check("merge-reintroduce", true);
  await preview();
  await tick(120);
  await tick(700);
  $("merge-reintroduce").checked = false;
  $("btn-merge-execute").click();
  assert.equal(posts.length, 1);
});

test("冲突重新预览期间不能用旧按钮更改选择或交换分支", async () => {
  const { $, preview, tick, posts } = await merge(true);
  const click = (dataset) => $("panel-merge").fire("click", Object.assign($("choice"), { dataset }));
  await preview();
  await tick(120);
  click({ pick: "0:source" });
  await preview();
  assert.match($("merge-body").innerHTML, /data-pick="0:target"[^>]* disabled/);
  click({ pick: "0:target" });
  click({ swap: "" });
  await tick(120);
  await tick(700);
  $("btn-merge-execute").click();
  assert.equal(posts[2]?.body.resolve[0].choice, "source");
  assert.match($("merge-result-0").textContent, /work 的版本/);
});

const event = (seq) => ({ seq, timestamp_ns: 1e6 * seq, branch_id: "main", session_id: "s", actor_id: "a", rel_path: "a", op: "Write" });

test("同一版本再次与 @work 比较时，重新读取现在的内容", async () => {
  let text = "Gamma";
  const { $, view, tick } = workbench((route) => {
    if (route === "/api/timeline") return { events: [event(2)], head_seq: 2 };
    if (route === "/api/diff") return { text, changed_files: ["a"], files: [] };
  });
  await view("timeline").load({ reason: "open", params: { seq: "2", vs: "@work" } });
  await tick(0);
  assert.match($("tl-diff").innerHTML, /Gamma/);
  text = "Delta";
  $("tl-facts").fire("change", { id: "tl-vs", value: "" });
  await flush();
  $("tl-facts").fire("change", { id: "tl-vs", value: "@work" });
  await flush();
  assert.match($("tl-diff").innerHTML, /Delta/);
});

test("带筛选往前翻，连续空页后仍能找到更早的记录", async () => {
  const { $, view } = workbench((route, q) => {
    if (route !== "/api/timeline") return;
    const before = Number(q.get("before_seq") || 300002);
    return before > 2 ? { events: [], next_before_seq: before - 50000, head_seq: 300001 }
      : { events: [event(1)], head_seq: 300001 };
  });
  await view("timeline").load({ reason: "open", params: { actor: "a" } });
  assert.equal($("tl-facts").dataset.seq, "1");
});

test("向右跨过没有命中的一页，用服务器的下一页游标", async () => {
  const { $, view } = workbench((route, q) => {
    if (route !== "/api/timeline") return;
    const after = q.get("after_seq");
    if (after === "1") return { events: [], next_after_seq: 1500, has_more: true, head_seq: 2000 };
    return { events: [event(q.has("before_seq") ? 1 : 2000)], head_seq: 2000 };
  });
  await view("timeline").load({ reason: "open", params: { actor: "a", seq: "1" } });
  $("tl-plot").fire("keydown", $("tl-plot"), "ArrowRight");
  await flush();
  assert.equal($("tl-facts").dataset.seq, "2000");
});

test("读取溯源跨过无关事件，选中最后一次改动并只展示最近 50 项", async () => {
  const { $, view } = workbench((route, q) => {
    if (route === "/api/readsets") return { entries: [{ session_id: "s", rel_path: "a", first_seq: 1, last_read_ns: 5000000, status: "Stale" }] };
    if (route !== "/api/timeline" || q.get("file") !== "a") return;
    if (q.get("after_seq") === "1") return { events: [event(3)], next_after_seq: 2001, has_more: true, head_seq: 4052 };
    if (q.get("after_seq") === "2001") return { events: [], next_after_seq: 4001, has_more: true, head_seq: 4052 };
    return { events: Array.from({ length: 51 }, (_, i) => event(4002 + i)), head_seq: 4052 };
  });
  await view("claims").load({ reason: "open", params: { tab: "reads" } });
  await flush();
  assert.match($("claims-diff").innerHTML, /data-open-seq="4052"/);
  assert.match($("claims-later").innerHTML, /共 51 次/);
  assert.doesNotMatch($("claims-later").innerHTML, /data-seq="4002"/);
});

test("迟到的检查点列表不能改写已切回时间线的 URL", async () => {
  let deliver;
  const list = new Promise((resolve) => { deliver = resolve; });
  const { ui, view, run } = workbench((route, q) => {
    if (route === "/api/checkpoints") {
      if (!q.has("preview_cp")) return list;
      return { branch: "main", affected_files: [], preview_cp: "sample-a", preview_token: "token" };
    }
    if (route === "/api/timeline") return { events: [event(2)] };
  });
  view("checkpoints");
  view("timeline");
  run("shell");
  await flush();
  const pending = ui.go("checkpoints");
  await ui.go("timeline", { seq: 2 });
  deliver({ checkpoints: [{ name: "sample-a", seq: 1 }] });
  await pending;
  assert.equal(ui.state.params.seq, "2");
  assert.equal(ui.state.params.cp, undefined);
});

async function fsck(rep) {
  const { $, view } = workbench(() => ({ branch: "main", errors: [], warnings: [], ...rep }));
  view("checkpoints");
  await $("btn-fsck-incremental").click();
  return $("fsck-result-card").innerHTML;
}

test("快速自检区分实际存在、仅存哈希和主动清除的内容", async () => {
  const text = await fsck({ ok: true, cas: { referenced_hashes: 7, unstored_refs: 2 }, tombstoned_refs: 1 });
  assert.doesNotMatch(text, /7 份都在/);
  assert.match(text, /4 份/);
  assert.match(text, /2 份[^<]*哈希/);
});

test("只有工作目录漂移时不提示历史损坏或修复，真正缺失仍报警", async () => {
  const drift = { ok: false, lower_sync: { drifted_paths: 1 }, warnings: ["工作目录不一致"] };
  const text = await fsck(drift);
  assert.match(text, /工作目录/);
  assert.doesNotMatch(text, /历史记录本身有问题|epochfs fsck|通过，没有发现问题/);
  assert.match(await fsck({ ...drift, dangling_refs: 1, errors: ["missing"] }), /1 处用到的内容找不到/);
});
