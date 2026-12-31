/* 分支合并:图上看从哪合到哪,左边是合并前的清单,右边一项项处理,底栏说清按下去会怎样。
   只执行屏幕上这份预览:own.plan 里的请求和 plan_token 总是一起存、一起交,任何改动都先作废它。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, query, state } = UI;

  const own = {
    branches: [],
    src: "",
    dst: "",
    runTest: false,
    reintroduce: false,
    testCommand: null,
    // 路径 -> { choice, token }；choice 为 "union" 时表示两边的行都留
    choices: new Map(),
    // 见过的冲突 [{ c, text }]。选好并重新预览后，报告里不再有它们，这里留着才能改主意
    conflicts: [],
    report: null,
    body: null, // 得到 report 的那次请求；null 表示不是这个页面发出的
    plan: null, // 可以执行的预览 { body, token }
    readyAt: 0,
    dirty: false, // 预览以后改过选项或选择
    stale: null, // 预览以后分支又有改动 { source, target, refused }
    running: null, // 正在进行的任务
    output: null, // 测试输出
    problem: null, // 请求本身失败 { text, watch }
    asked: null, // 发出了请求但没收到答复 { action, after }
    lastJob: 0,
    part: "cf",
  };
  const loadGate = UI.gate();
  const jobGate = UI.gate();
  const graphGate = UI.gate();
  const movedGate = UI.gate();
  const compareGate = UI.gate();
  let root = null; // 整个视图的区域状态
  let plan = null; // 图纸的区域状态
  let graphData = null;
  let headSeq = 0; // 图和过期判断已经看到的工作区序号

  // 与 core 的 ConflictKind::can_be_resolved_by_choice 一致
  const NO_CHOICE = ["same_path", "not_a_directory", "ignore_rules"];
  const KIND_TEXT = {
    binary: "两边都改了，不能按文本合并，要选一个。",
    both_added: "两边都新建了它，内容不同。",
    type: "它在两边变成了不同的类型，要选一个。",
    mode: "两边改成了不同的权限，要选一个。",
    symlink_target: "两边把符号链接指向了不同的地方，要选一个。",
    both_renamed: "两边给它改了不同的名字，要选一个。",
    same_path: "两个不同的文件会落在同一个位置。",
    not_a_directory: "一边是文件，另一边是有内容的目录。",
    ignore_rules: "两边的 .epochfsignore 对它的规则不同。",
    invalid_json: "两边都是有效的 JSON，合并后却不是，要选一个。",
  };

  /* ---- 文字 ---- */
  function conflictText(c) {
    if (c.kind === "text") {
      return c.only_insertions ? "两边都只是新增了行，可以都留下。" : "两边改了相同的行，要选一个。";
    }
    if (c.kind === "deleted_and_changed") {
      return c.deleted_by_source ? `${own.src} 删除了它，${own.dst} 改了它。` : `${own.dst} 删除了它，${own.src} 改了它。`;
    }
    if (c.kind === "content_unavailable") return `内容取不回来：${c.reason}`;
    return KIND_TEXT[c.kind] || c.kind;
  }

  const canChoose = (c) => !NO_CHOICE.includes(c.kind);
  const nameOf = (side) => (side === "source" ? own.src : own.dst);

  function choiceLabel(c, k) {
    if (k === "union") return "两边的行都留";
    if (k === "base") return c.base ? "退回共同版本" : "两边都不要";
    return c[k] ? `用 ${nameOf(k)}` : `按 ${nameOf(k)} 删除`;
  }

  // 选了以后会丢什么。选一边是整个文件都用那一边，不只是冲突的几行
  function choiceResult(c, k) {
    const { src, dst } = own;
    if (k === "union") return `冲突的地方先放 ${dst} 的行，再放 ${src} 的行，其他地方照常合并。`;
    if (k === "base") return c.base ? "退回两边分开之前的版本，两边对这个文件的改动都不要。" : "两边新建的都不要，合并后没有这个文件。";
    if (k === "target") {
      return c.target ? `整个文件用 ${dst} 的版本，${src} 对它的改动不合进来。` : `${dst} 里仍然没有这个文件，${src} 对它的改动不合进来。`;
    }
    return c.source ? `整个文件换成 ${src} 的版本，${dst} 对它的改动会丢掉。` : `从 ${dst} 删除这个文件，${dst} 对它的改动会丢掉。`;
  }

  function refusalText(r) {
    switch (r && r.code) {
      case "needs_v3":
        return "这个工作区是旧格式，要先用 epochfs migrate 转成 v3 才能合并。";
      case "same_branch":
        return "来源和目标是同一个分支。";
      case "criss_cross":
        return "两个分支互相合并过，有多个共同起点，无法确定各自改了什么。";
      case "unrelated":
        return "两个分支没有共同的起点。";
      case "open_conflicts_in_source":
        return `${own.src} 还有没裁决的并发冲突，要先裁决：`;
      case "open_files_in_source":
        return `${own.src} 有文件正开着、还没写完，请先关闭：`;
      case "reintroduces":
        return `${own.dst} 曾用恢复撤掉下面这些改动，合并会把它们带回来：`;
      case "target_not_ready":
        return r.reason;
      default:
        return (r && r.code) || "原因未知";
    }
  }

  function noticeText(n) {
    switch (n.kind) {
      case "left_in_old_directory":
        return `${n.path} 留在 ${n.old_dir}，另一边已把这个目录改名为 ${n.new_dir}`;
      case "regenerate_lock_file":
        return `两边都改了 ${n.path}，合并后请重新生成它`;
      case "unknown_merge_driver":
        return `${n.path} 指定的合并方式“${n.driver}”这里没有，已按文本合并`;
      case "stale_resolution":
        return `${n.path} 的内容变了，之前的选择没有采用`;
      case "unused_resolution":
        return `${n.path} 已经没有冲突，之前的选择没有用到`;
      default:
        return `${n.kind} ${n.path || ""}`;
    }
  }

  /* ---- 状态 ---- */
  const covered = (c) => own.choices.has(c.path) && canChoose(c);
  const unchosen = () => own.conflicts.filter(({ c }) => !covered(c)).length;
  const blocked = () => own.conflicts.filter(({ c }) => !canChoose(c)).length;
  // 报告里有没有合并计划可看；拒绝和无需合并时没有
  const hasPlan = () => Boolean(own.report && own.report.base && !["refused", "up_to_date"].includes(own.report.status));
  const finished = () => ["merged", "up_to_date"].includes(own.report?.status);

  function forget() {
    jobGate.next();
    movedGate.next();
    compareGate.next();
    Object.assign(own, { conflicts: [], report: null, body: null, plan: null, dirty: false, stale: null, running: null, output: null, problem: null, asked: null, part: "cf" });
    own.choices.clear();
    save();
  }

  // 改了选项或选择：屏幕上的预览作废，在重新预览之前不能合并
  function touch() {
    own.plan = null;
    if (own.report || own.running || own.asked) own.dirty = true;
    save();
  }

  /* 刷新页面后接着看。只存在这个标签页里；执行时服务端仍会核对 plan_token，存错了也只会被拒绝 */
  const SAVED = "epochfs-merge";
  function save() {
    try {
      const { lastJob: id, src, dst, body, conflicts, runTest, reintroduce, dirty } = own;
      const kept = own.report || own.running ? { id, src, dst, body, conflicts, runTest, reintroduce, dirty, choices: [...own.choices] } : null;
      if (kept) window.sessionStorage.setItem(SAVED, JSON.stringify(kept));
      else window.sessionStorage.removeItem(SAVED);
    } catch (_err) {
      // 存不下或被禁用：刷新后重新预览即可
    }
  }
  function saved() {
    try {
      return JSON.parse(window.sessionStorage.getItem(SAVED));
    } catch (_err) {
      return null;
    }
  }

  /* ---- 取数 ---- */
  async function load({ reason, params }) {
    const turn = loadGate.next();
    root.loading();
    let info;
    try {
      const [list, merge] = await Promise.all([api("/api/branches"), api("/api/merge")]);
      if (!turn.current) return;
      own.branches = list.branches || [];
      own.testCommand = merge.test_command || null;
      info = merge.job;
      if (own.branches.length > 1) await choosePair(params, info);
      if (!turn.current) return;
    } catch (err) {
      if (turn.current) root.error("分支", err, () => load({ reason, params }));
      return;
    }
    if (own.branches.length < 2) {
      root.empty({
        title: "只有一个分支，没有可以合并的",
        hint: `从 ${own.branches[0]?.branch_id || "main"} 分出一个分支，在里面改好、测好，再回到这里合并。`,
        cmd: "epochfs fork @head --name branch-a",
      });
      return;
    }
    root.ready();
    if (state.view === "merge") UI.setParams({ from: own.src, into: own.dst });
    resume(info);
    render();
    drawGraph();
    checkMoved();
  }

  async function choosePair(params, job) {
    const names = own.branches.map((b) => b.branch_id);
    const running = job && job.state === "running";
    // 正在进行的合并优先：刷新或换个标签页打开都要能看到它
    let src = running ? job.source : params.from || own.src;
    let dst = running ? job.target : params.into || own.dst;
    const row = own.branches.find((b) => b.branch_id === state.branch);
    if (!names.includes(dst)) {
      dst = state.branch === state.defaultBranch || !names.includes(row?.parent_branch) ? state.defaultBranch : row.parent_branch;
      if (!names.includes(dst)) dst = names[0];
    }
    if (!names.includes(src) || src === dst) {
      src = state.branch !== dst && names.includes(state.branch) ? state.branch : await latestBranch(dst);
    }
    if (src === own.src && dst === own.dst) return;
    if (own.src) forget();
    own.src = src;
    own.dst = dst;
  }

  // 默认来源：除目标外最近改过的分支。刚分出来、还没改过的不算
  async function latestBranch(dst) {
    const others = own.branches.map((b) => b.branch_id).filter((b) => b !== dst);
    const recent = await api(query("/api/timeline", { branch: "*", limit: 1000 }));
    const last = recent.events.findLast((e) => others.includes(e.branch_id) && e.op !== "Fork");
    return last ? last.branch_id : others.at(-1);
  }

  // 接上服务端的任务：正在进行的、没收到答复的那次、或刷新前这个标签页做的那次
  function resume(job) {
    if (!job || own.running) return;
    const same = job.source === own.src && job.target === own.dst;
    const asked = own.asked;
    if (asked && same && job.action === asked.action && job.id > asked.after) {
      own.problem = null;
      // 没有收到启动答复，不能确认找到的预览就是这个页面发出的。
      follow(job, null);
      return;
    }
    const kept = saved();
    const mine = kept && kept.id === job.id && kept.src === own.src && kept.dst === own.dst && same;
    if (!own.report && mine) {
      Object.assign(own, { conflicts: kept.conflicts, runTest: kept.runTest, reintroduce: kept.reintroduce, dirty: kept.dirty });
      own.choices = new Map(kept.choices);
      if (job.state === "running") follow(job, kept.body);
      else finish(job, kept.body);
    } else if (job.state === "running") {
      follow(job, null);
    }
  }

  // 预览以后两边有没有新事件。令牌里有两边的版本，所以检查点这类事件也算
  async function checkMoved() {
    const rep = own.report;
    if (!rep || !hasPlan() || rep.status === "merged" || own.running) return;
    const turn = movedGate.next();
    const count = { source: 0, target: 0 };
    try {
      let after = Math.min(rep.source.seq, rep.target.seq);
      for (let more = true; more; ) {
        const page = await api(query("/api/timeline", { branch: "*", after_seq: after, limit: 2000 }));
        if (!turn.current || own.report !== rep || own.running) return;
        for (const e of page.events) {
          for (const side of ["source", "target"]) {
            if (e.branch_id === rep[side].branch && e.seq > rep[side].seq) count[side] += 1;
          }
        }
        more = page.has_more;
        after = page.next_after_seq;
      }
    } catch (_err) {
      return; // 没查到不要紧：执行时服务端还会核对一次
    }
    if (!count.source && !count.target) return;
    if (own.stale && own.stale.source === count.source && own.stale.target === count.target) return;
    own.stale = { ...count, refused: own.stale?.refused };
    own.plan = null;
    renderNotes();
    renderTodo();
    renderBar();
    paintGraph();
  }

  function pulse(now) {
    if (now.workspace_head_seq === headSeq) return;
    headSeq = now.workspace_head_seq;
    drawGraph();
    checkMoved();
  }

  /* ---- 预览和执行 ---- */
  function requestBody() {
    const union = [];
    const resolve = [];
    // 两边都留的选择没有绑定内容。分支变过以后先不带上，看过新内容再用
    const trusted = !own.stale;
    own.choices.forEach(({ choice, token }, path) => {
      if (choice !== "union") resolve.push({ path, choice, token });
      else if (trusted) union.push(path);
    });
    return { source: own.src, target: own.dst, union, resolve, allow_reintroduce: own.reintroduce, run_test: own.runTest && Boolean(own.testCommand) };
  }

  // 请求按固定顺序从选项和冲突选择构造。预览期间即使改了又改回，也要重新核对。
  const matchesPreview = (body) => !own.dirty && JSON.stringify(body) === JSON.stringify(requestBody());

  function preview() {
    if (own.running) return;
    const body = requestBody();
    start("preview", body, body);
  }

  function execute() {
    // 只提交屏幕上这份预览。刚出现的按键不接受连点，免得双击“预览”变成合并
    const ready = own.plan;
    if (!ready || own.running || performance.now() - own.readyAt < 700) return;
    const { run_test, ...body } = ready.body; // 执行时服务端按配置运行测试，不接受 run_test
    if (!matchesPreview(ready.body) || $("merge-source").value !== body.source || $("merge-target").value !== body.target ||
        $("merge-run-test").checked !== run_test || $("merge-reintroduce").checked !== body.allow_reintroduce) {
      touch();
      render();
      return;
    }
    start("execute", { plan_token: ready.token, ...body }, ready.body);
  }

  async function start(action, payload, body) {
    const turn = jobGate.next();
    const before = own.lastJob;
    Object.assign(own, { plan: null, problem: null, asked: null, output: null, dirty: false });
    own.running = { action, test: action === "execute" ? Boolean(own.testCommand) : payload.run_test };
    render();
    try {
      const started = await api(`/api/merge/${action}`, { method: "POST", body: payload, timeoutMs: 15000 });
      if (turn.current) follow(started.job, body);
    } catch (err) {
      if (!turn.current) return;
      own.running = null;
      if (own.report) own.dirty = true; // 这份预览已经用掉，要重新预览
      if (err.offline) {
        own.asked = { action, after: before };
        own.problem = {
          text: `没有收到工作台的答复，不能确定${action === "execute" ? "合并" : "预览"}是否已经开始。连上以后会自动接着看；也可以重新预览，显示“不用合并”就说明已经合进去了。`,
        };
      } else {
        own.problem = { text: err.message, watch: err.code === "MERGE_BUSY" };
      }
      render();
    }
  }

  async function follow(job, body) {
    const turn = jobGate.next();
    own.running = { action: job.action, test: Boolean(job.test_output) || (job.action === "execute" && Boolean(own.testCommand)) || Boolean(own.running?.test) };
    own.asked = null;
    own.lastJob = job.id;
    own.body = body;
    own.plan = null;
    save();
    if (own.running.test) own.part = "ts";
    let current = job;
    // 任务是自己等着的，且总会结束：先问得勤，之后每 2 秒一次
    for (let wait = 120; current?.state === "running" && current.id === job.id; wait = Math.min(2000, wait * 1.6)) {
      own.output = current.test_output;
      if (wait > 300) renderRunning();
      await new Promise((resolve) => setTimeout(resolve, wait));
      if (!turn.current) return;
      if (document.hidden) continue;
      try {
        current = (await api("/api/merge")).job;
      } catch (_err) {
        // 断线由顶部的横条说明；连上以后继续问
      }
      if (!turn.current) return;
    }
    own.running = null;
    if (!current || current.id !== job.id) {
      own.problem = {
        text: job.action === "execute" ? "合并的结果已经查不到了。请重新预览，显示“不用合并”就说明已经合进去了。" : "这次预览的结果已经查不到了，可能有人又开始了一次预览。请重新预览。",
      };
      if (own.report) own.dirty = true;
      render();
      return;
    }
    const again = finish(current, body);
    if (again) return;
    render(true);
    if (current.action === "execute") {
      UI.refreshStatus();
      if (own.report?.status === "merged") celebrate();
      if (state.view !== "merge") {
        const ok = own.report?.status === "merged" && !own.problem;
        UI.toast(ok ? `${own.src} 已经合进 ${own.dst}。` : `${own.src} 没有合进 ${own.dst}，原因在“分支合并”里。`, !ok);
      }
    }
    if (state.view === "merge") drawGraph();
    checkMoved();
  }

  // 收下结果。返回 true 表示已经自动开始下一次预览
  function finish(job, body) {
    const executed = job.action === "execute";
    own.lastJob = job.id;
    own.output = job.test_output;
    own.plan = null;
    if (job.state === "failed") {
      own.problem = { text: `${executed ? "合并" : "预览"}时出错：${job.error}` };
      if (own.report) own.dirty = true;
      save();
      return false;
    }
    const rep = job.report;
    if (rep.status === "refused" && rep.refusal?.code === "plan_changed" && own.report) {
      // 旧预览还在屏幕上，说明它过期了，比换成一句拒绝更有用
      own.stale = { source: 0, target: 0, refused: true };
      own.part = own.conflicts.length ? "cf" : "fs";
      save();
      return false;
    }
    const wasStale = own.stale;
    Object.assign(own, { report: rep, body, stale: null, problem: null });
    keepConflicts(rep, body);
    const union = [...own.choices.values()].some((v) => v.choice === "union");
    if (!own.dirty && wasStale && union && rep.status === "conflict" && !unchosen()) {
      // 内容核对过，还是用户看过的那份：把“两边都留”带上，再预览一次
      save();
      preview();
      return true;
    }
    if (!executed && rep.status === "ready" && rep.plan_token && body) {
      if (matchesPreview(body)) own.plan = { body, token: rep.plan_token };
      else own.dirty = true;
    }
    own.readyAt = performance.now();
    if (rep.status === "conflict") own.part = "cf";
    else if (rep.status === "test_failed") own.part = "ts";
    else own.part = alertGroups(rep).length && rep.status !== "merged" ? "al" : "fs";
    save();
    return false;
  }

  function keepConflicts(rep, body) {
    const texts = new Map((rep.conflict_texts || []).map((t) => [t.path, t]));
    const now = rep.conflicts.map((c) => ({ c, text: texts.get(c.path) || null }));
    const open = new Map(rep.conflicts.map((c) => [c.path, c.token]));
    const used = new Set([...rep.resolved.map((r) => r.rel_path), ...(body?.union || [])]);
    const settled = own.conflicts.filter(({ c }) => !open.has(c.path) && used.has(c.path) && own.choices.has(c.path));
    own.conflicts = settled.concat(now).sort((a, b) => (a.c.path < b.c.path ? -1 : a.c.path > b.c.path ? 1 : 0));
    // 内容变过的，之前的选择不再算数
    own.choices.forEach((v, path) => {
      const token = open.get(path);
      if (token ? token !== v.token : !settled.some(({ c }) => c.path === path)) own.choices.delete(path);
    });
  }

  /* ---- 画面 ---- */
  function render(moveFocus = false) {
    renderFacts();
    renderNotes();
    renderTodo();
    renderBody();
    renderBar();
    paintGraph();
    if (!moveFocus) return;
    $("merge-scroll").scrollTop = 0;
    // 焦点离开按键，免得连按回车把“预览”变成“合并”
    if (state.view === "merge" && (document.activeElement === document.body || $("merge-bar").contains(document.activeElement))) {
      $("merge-scroll").focus({ preventScroll: true });
    }
  }

  function renderRunning() {
    renderTodo();
    renderBar();
    if (own.part !== "ts" && own.report) return;
    const out = $("merge-output");
    if (!out) {
      renderBody();
      return;
    }
    const atEnd = out.scrollHeight - out.scrollTop - out.clientHeight < 24;
    out.textContent = own.output?.text || "还没有输出。";
    if (atEnd) out.scrollTop = out.scrollHeight;
  }

  function renderFacts() {
    const busy = Boolean(own.running);
    for (const [id, now] of [["merge-source", own.src], ["merge-target", own.dst]]) {
      $(id).innerHTML = own.branches
        .map(({ branch_id: b }) => `<option value="${esc(b)}"${b === now ? " selected" : ""}>${esc(b)}</option>`)
        .join("");
      $(id).disabled = busy;
    }
    $("merge-run-test").checked = own.runTest && Boolean(own.testCommand);
    $("merge-run-test").disabled = busy || !own.testCommand;
    $("merge-reintroduce").checked = own.reintroduce;
    $("merge-reintroduce").disabled = busy;
    $("merge-reintroduce-text").textContent = `把 ${own.dst} 用恢复撤掉的改动也带回来`;
    $("merge-title").textContent = `把 ${own.src} 合进 ${own.dst}`;
    $("merge-key").innerHTML = `<span class="m-t">${esc(own.dst)}，接收改动</span><span class="m-s">${esc(own.src)}，带来改动</span>`;
  }

  const list = (paths) => `<ul class="m-list">${paths.map((p) => `<li><code>${pathHtml(p)}</code></li>`).join("")}</ul>`;
  const pathHtml = (p) => `<span class="muted">${esc(fmt.dir(p) ? `${fmt.dir(p)}/` : "")}</span>${esc(fmt.base(p))}`;

  function notesHtml() {
    const { report: rep, stale, problem, src, dst } = own;
    const note = (html, act = "") => `<div class="note" role="alert"><div>${html}</div>${act}</div>`;
    if (own.running) return "";
    if (problem) return note(`<p>${esc(problem.text)}</p>`, problem.watch ? '<button type="button" class="btn sm" data-watch>看它的进度</button>' : "");
    if (!rep) return "";
    if (stale) {
      const who = [[src, stale.source], [dst, stale.target]].filter(([, n]) => n).map(([b, n]) => `${b} 有 ${n} 次新改动`);
      return note(
        `<p><b>这份预览过期了，不能再用。</b>${stale.refused ? `没有执行合并，${esc(dst)} 没有变化。` : ""}${who.length ? `预览以后 ${esc(who.join("，"))}。` : "预览以后分支有了新改动。"}</p>${own.choices.size ? "<p>内容没变的文件，选择会保留。</p>" : ""}`
      );
    }
    if (rep.status === "refused") {
      const back = rep.refusal?.code === "reintroduces" && !own.reintroduce;
      const go = rep.refusal?.code === "open_conflicts_in_source" ? '<button type="button" class="btn sm" data-settle>去裁决</button>' : "";
      return note(
        `<p><b>现在不能合并。</b>${esc(refusalText(rep.refusal))}</p>${rep.refusal?.paths ? list(rep.refusal.paths) : ""}<p>${esc(dst)} 没有变化。</p>`,
        back ? '<button type="button" class="btn sm" data-bring>带回这些改动，重新预览</button>' : go
      );
    }
    if (rep.status === "test_failed") return note(`<p><b>测试没有通过，没有合并。</b>${esc(dst)} 没有变化。</p>`);
    if (rep.status === "target_busy") return note(`<p><b>没有合并。</b>分支一直在变化，试了 ${rep.attempts} 次后停下。${esc(dst)} 没有变化。</p>`);
    if (rep.status === "merged") {
      const test = rep.test?.passed ? "测试通过。" : "没有配置测试，所以没有跑测试。";
      return `<div class="said" role="status"><p><b>${esc(src)} 已经合进 ${esc(dst)}。</b>改动了 ${rep.changed_paths.length} 个文件。${test}</p>
        <p>要撤销这次合并，在终端运行下面的命令。${esc(dst)} 在合并之后的新改动也会一起撤掉。</p>
        <code class="cmd">epochfs restore ${esc(rep.undo_revision)} --branch ${esc(dst)}</code></div>`;
    }
    return "";
  }

  // 内容没变就不重写，免得读屏软件重复念
  const written = new Map();
  function put(id, html) {
    if (written.get(id) === html) return;
    written.set(id, html);
    $(id).innerHTML = html;
  }
  const renderNotes = () => put("merge-notes", notesHtml());

  function alertGroups(rep) {
    const groups = new Map();
    for (const a of rep.alerts) {
      // 用到它的文件已选成去掉它的那一边：合并后就没有这处用法了
      if (own.choices.get(a.used_in)?.choice === (a.removed_by_source ? "source" : "target")) continue;
      const key = `${a.removed_by_source} ${a.name}`;
      const g = groups.get(key) || { name: a.name, bySource: a.removed_by_source, gone: new Set(), used: new Map(), elsewhere: false, unverified: false };
      g.gone.add(a.removed_in);
      g.used.set(a.used_in, [...new Set([...(g.used.get(a.used_in) || []), ...a.lines])].sort((x, y) => x - y));
      g.elsewhere ||= a.still_elsewhere === true;
      g.unverified ||= a.language_unverified;
      groups.set(key, g);
    }
    return [...groups.values()];
  }
  const others = (rep) => rep.notices.length + rep.reintroduced.length + rep.not_brought_back.length + rep.kept_dirs.length;

  function testState() {
    const t = own.report?.test;
    if (own.running?.test) return ["正在跑", ""];
    if (!own.testCommand && !t) return ["没有配置", ""];
    if (!t) return ["还没跑", ""];
    return t.passed ? ["通过", ""] : ["没通过", "need"];
  }

  function renderTodo() {
    const rep = own.report;
    $("merge-todo").hidden = !hasPlan();
    if (!hasPlan()) return;
    const left = unchosen();
    const names = alertGroups(rep).length;
    const more = others(rep);
    const items = [
      ["cf", "冲突", !own.conflicts.length ? "没有" : left ? `还有 ${left} 处没选` : "都选好了", left ? "need" : ""],
      ["al", "接口变化", names ? `${names} 个名字` : rep.alerts_not_checked.length ? "有文件没查" : "没有发现", ""],
      ["ts", "测试", ...testState()],
      ["fs", rep.status === "merged" ? "改动的文件" : "会改动的文件", `${rep.changed_paths.length} 个${own.report.conflicts.length ? "，不含冲突" : ""}`, ""],
    ];
    if (more) items.push(["no", "其他提醒", `${more} 条`, ""]);
    const focused = document.activeElement?.dataset?.part;
    put(
      "merge-todo",
      items
        .map(([k, name, text, cls]) => `<li><button type="button" class="pick" data-part="${k}"${own.part === k ? ' aria-current="true"' : ""}><span>${name}</span><span class="count ${cls}">${text}</span></button></li>`)
        .join("")
    );
    if (focused) $("merge-todo").querySelector(`[data-part="${focused}"]`)?.focus({ preventScroll: true });
  }

  // 逐行对照。标记由差异组件去掉；没选的一边划掉
  function threeHtml({ c, text }) {
    const sides = { marked: text.text, a: { label: own.dst, who: "claude" }, b: { label: own.src, who: "codex" } };
    const picked = { target: "a", source: "b", base: "base" }[own.choices.get(c.path)?.choice];
    return UI.diff.three(sides, { path: c.path, truncated: text.truncated, pick: picked, label: `${c.path} 两边的内容` });
  }

  function sidesHtml(c) {
    const { src, dst } = own;
    const head = `<div class="m-pair m-hd"><p class="m-t">${esc(dst)}，接收改动</p><p class="m-s">${esc(src)}，带来改动</p></div>`;
    const kinds = { File: "文件", Dir: "目录", Symlink: "符号链接" };
    const facts = (e) => {
      if (!e) return "没有这个文件";
      const moved = e.path !== c.path ? `<br><code>${esc(e.path)}</code>` : "";
      return `${kinds[e.kind] || esc(e.kind)}，${fmt.bytes(e.size)}，权限 ${(e.mode & 0o7777).toString(8)}${moved}`;
    };
    return `<div class="m-vs">${head}<div class="m-pair m-hunk"><div class="m-t"><span class="m-nm">${esc(dst)}</span><p>${facts(c.target)}</p></div><div class="m-s"><span class="m-nm">${esc(src)}</span><p>${facts(c.source)}</p></div></div></div>`;
  }

  // 没有逐行内容时可以按需比较的两个版本
  function comparable(c, text) {
    const v = (side) => ({ side, rev: `${own.report[side].branch}@seq:${own.report[side].seq}`, name: side === "base" ? "共同版本" : nameOf(side) });
    const at = (side) => c[side]?.kind === "File" && c[side].path === c.path;
    if (c.kind === "content_unavailable" || c.kind === "binary") return null;
    if (c.kind === "deleted_and_changed") {
      const alive = c.deleted_by_source ? "target" : "source";
      return at("base") && at(alive) ? { from: v("base"), to: v(alive), label: `看 ${nameOf(alive)} 改了什么` } : null;
    }
    if (text && !text.truncated) return null;
    return at("target") && at("source") ? { from: v("target"), to: v("source"), label: "比较两边的全文" } : null;
  }

  async function compare(button) {
    const { c, text } = own.conflicts[Number(button.dataset.compare)];
    const pair = comparable(c, text);
    const box = button.nextElementSibling;
    if (!pair) return;
    const turn = compareGate.next();
    button.setAttribute("aria-busy", "true");
    try {
      const diff = await api(query("/api/diff", { from: pair.from.rev, to: pair.to.rev, path: c.path }), { timeoutMs: 15000 });
      if (!turn.current) return;
      box.innerHTML = UI.diff.html(diff, { left: pair.from.name, right: pair.to.name, label: `${c.path} 的改动对比` });
    } catch (err) {
      if (turn.current) box.innerHTML = `<p class="d">没能比较：${esc(err.message)}</p>`;
    }
    button.removeAttribute("aria-busy");
  }

  function conflictsHtml() {
    if (!own.conflicts.length) return "<p>没有冲突。两边都改过的文件已经自动合并，列在“会改动的文件”里。</p>";
    const locked = own.report.status === "merged" || own.running;
    const items = own.conflicts.map(({ c, text }, i) => {
      const picked = own.choices.get(c.path)?.choice;
      const keys = ["target", "source", ...(c.kind === "text" ? ["union"] : []), "base"];
      const pair = comparable(c, text);
      const options = canChoose(c)
        ? `<div class="m-opt" role="group" aria-label="${esc(fmt.base(c.path))} 怎么处理">${keys
            .map((k) => `<button type="button" class="btn sm" data-pick="${i}:${k}" aria-pressed="${picked === k}"${locked ? " disabled" : ""}>${esc(choiceLabel(c, k))}</button>`)
            .join("")}</div><p class="m-result" id="merge-result-${i}" role="status">${picked ? esc(choiceResult(c, picked)) : ""}</p>`
        : `<p class="m-result">这种冲突选一边解决不了。请在 ${esc(own.src)} 或 ${esc(own.dst)} 里改好，再重新预览。</p>`;
      return `<li class="m-clash" data-choice="${picked || ""}"><h3><code>${pathHtml(c.path)}</code></h3><p class="d">${esc(conflictText(c))}</p>
        <div class="m-look">${text ? threeHtml({ c, text }) : sidesHtml(c)}</div>${c.kind === "text" && !text ? '<p class="d">冲突较多，这个文件的内容没有取来。</p>' : ""}
        ${pair ? `<button type="button" class="link" data-compare="${i}">${esc(pair.label)}</button><div class="m-diff"></div>` : ""}${options}</li>`;
    });
    const rewrite = own.report.status === "merged" ? "" : `<p class="d m-foot">想自己改写内容，可以<button type="button" class="link" data-swap>先把 ${esc(own.dst)} 合进 ${esc(own.src)}</button>，在那边改好、测好，再回来合并。</p>`;
    return `<ul class="m-clashes">${items.join("")}</ul>${rewrite}`;
  }

  function alertsHtml(rep) {
    const complete = rep.readset_coverage === "complete";
    const groups = alertGroups(rep);
    const items = groups.map((g) => {
      const remover = nameOf(g.bySource ? "source" : "target");
      const user = nameOf(g.bySource ? "target" : "source");
      const sessions = new Map();
      for (const r of rep.stale_reads) {
        if (r.branch !== user || !g.gone.has(r.path)) continue;
        const s = sessions.get(r.session_id) || { ...r, files: [] };
        s.files.push(fmt.base(r.path));
        if (r.first_read_ns > 0 && (s.first_read_ns <= 0 || r.first_read_ns < s.first_read_ns)) s.first_read_ns = r.first_read_ns;
        sessions.set(r.session_id, s);
      }
      const reads = [...sessions.values()].map(
        (s) => `<li><span class="who ${UI.who(s.actor_id)}">${esc(s.session_id)}</span> 读过旧的 ${esc(s.files.join("、"))}，${s.first_read_ns > 0 ? `最早在 ${esc(fmt.datetime(s.first_read_ns))}` : "时间未知"}${s.shared_session ? "。多个 Claude 共用这个会话名，分不清是哪一个" : ""}</li>`
      );
      return `<li><h3><code>${esc(g.name)}</code> 在 ${esc(remover)} 里没有了，${esc(user)} 还有 ${g.used.size} 个文件在用</h3>
        <p>${esc(user)} 新写的代码用到了它：</p>
        <ul class="m-list">${[...g.used].map(([p, l]) => `<li><code>${pathHtml(p)}</code> 第 ${l.slice(0, 5).join("、")} 行${l.length > 5 ? "等" : ""}</li>`).join("")}</ul>
        <p>${esc(remover)} 的 ${[...g.gone].map((p) => `<code>${esc(fmt.base(p))}</code>`).join("、")} 里去掉了这个名字。${g.elsewhere ? `${esc(remover)} 的其他文件里还有，可能只是移动了。` : ""}${g.unverified ? "这项检查没有在这种语言上试验过。" : ""}</p>
        ${reads.length ? `<p>可能按旧版本写代码的会话：</p><ul class="m-list">${reads.join("")}</ul>` : ""}</li>`;
    });
    return `${rep.conflicts.length ? '<p class="d">这是选冲突之前查的结果，重新预览时会再查一遍。</p>' : ""}
      ${items.length ? `<ul class="m-names">${items.join("")}</ul>` : "<p>没有发现一边去掉、另一边还在用的名字。</p>"}
      ${rep.alerts_not_checked.length ? `<p>这些文件没能检查：</p>${list(rep.alerts_not_checked)}` : ""}
      <p class="m-foot">${complete ? '<span class="badge whole">读取记录完整</span> ' + (groups.length ? "除了上面列出的，没有别的写过代码的会话读过旧版本。" : "") : '<span class="badge unknown">无法确认</span> 读取记录不完整，可能还有别的会话读过旧版本，这里看不到。'}</p>
      <p class="d">名字没变、行为变了的情况，这里查不出来，只有测试能发现。</p>`;
  }

  function outputHtml(live) {
    const out = own.output;
    if (!out && !live) return '<p class="d">测试没有输出任何内容。</p>';
    return `${out?.truncated ? '<p class="d">输出较长，只保留了最后一部分。</p>' : ""}<pre id="merge-output" class="m-output" tabindex="0" role="region" aria-label="测试输出">${esc(out?.text || "还没有输出。")}</pre>`;
  }

  function testHtml(rep) {
    const t = rep?.test;
    const command = t?.command || own.testCommand;
    const fixed = '<p class="d m-foot">测试命令在启动工作台时用 <code>--merge-test</code> 指定，这里不能改。</p>';
    if (!command) {
      return `<p><span class="badge unknown">没有跑测试</span></p><p>${rep?.status === "merged" ? "这次合并没有经过测试。" : "没有配置测试，合并前不会检查代码能不能用。"}</p>
        <p class="d">要让合并前先跑测试，用下面的方式启动工作台。出于安全考虑，网页里不能填命令。</p><code class="cmd">epochfs ui --merge-test "&lt;命令&gt;"</code>`;
    }
    const cmd = `<p><code class="cmd">${esc(command)}</code></p>`;
    if (own.running?.test) return `${cmd}<p>正在跑，还没有结果。${esc(own.dst)} 没有变化。离开这一页，它也会继续跑。</p>${outputHtml(true)}${fixed}`;
    if (!t) return `${cmd}<p><span class="badge unknown">还没有跑</span></p><p>确认合并后会先跑它，通过才合并。想提前知道结果，勾选左边的“预览时也跑一遍测试”。</p>${fixed}`;
    if (t.passed) return `${cmd}<p><span class="badge whole">通过</span></p><p>${rep.status === "merged" ? "跑的是合并后的内容。" : "跑的是合并后的内容。确认合并时还会再跑一遍。"}</p>${outputHtml(false)}${fixed}`;
    const how = t.exit_code !== null ? `退出码 ${t.exit_code}` : t.timed_out ? "超时" : "被终止";
    return `${cmd}<p><span class="badge need">没通过</span> ${esc(how)}</p>${outputHtml(false)}
      ${t.copy ? `<p class="d">测试用的副本保留到下次合并，可以进去查：</p><code class="cmd">${esc(t.copy)}</code>` : ""}${fixed}`;
  }

  const SHOWN = 200;
  function filesHtml(rep) {
    if (!rep.changed_paths.length) return "<p>没有文件要改动。</p>";
    const resolved = new Map(rep.resolved.map((r) => [r.rel_path, r.choice]));
    const union = new Set(own.body?.union || []);
    const merged = new Set(rep.text_merged);
    const groups = { both: [], chosen: [], one: [] };
    for (const p of rep.changed_paths) {
      const choice = resolved.get(p) || (union.has(p) ? "union" : "");
      if (choice) groups.chosen.push([p, { source: `用 ${own.src}`, target: `用 ${own.dst}`, base: "退回共同版本", union: "两边的行都留" }[choice] || choice]);
      else groups[merged.has(p) ? "both" : "one"].push([p, ""]);
    }
    const rows = (all) => all.map(([p, how]) => `<li><code>${pathHtml(p)}</code>${how ? `<span class="d">${esc(how)}</span>` : ""}</li>`).join("");
    const block = (title, all) =>
      all.length
        ? `<h3>${esc(title)}，${all.length} 个</h3><ul class="m-files">${rows(all.slice(0, SHOWN))}</ul>${all.length > SHOWN ? `<details class="m-fold"><summary>还有 ${all.length - SHOWN} 个</summary><ul class="m-files">${rows(all.slice(SHOWN))}</ul></details>` : ""}`
        : "";
    return (
      block("两边都改过，已自动合并", groups.both) + block("按你的选择处理", groups.chosen) + block(`只有 ${own.src} 改过`, groups.one) +
      (rep.conflicts.length ? '<p class="d m-foot">有冲突的文件不在这里，选好并重新预览后才会算进来。</p>' : "")
    );
  }

  function othersHtml(rep) {
    const block = (title, html) => `<h3>${esc(title)}</h3>${html}`;
    return (
      (rep.notices.length ? block("合并时要留意", `<ul class="m-list">${rep.notices.map((n) => `<li>${esc(noticeText(n))}</li>`).join("")}</ul>`) : "") +
      (rep.reintroduced.length ? block(`${own.dst} 用恢复撤掉过，这次会带回来`, list(rep.reintroduced)) : "") +
      (rep.not_brought_back.length ? block(`${own.dst} 在以前合并后单独恢复过，这次不会再带进来`, list(rep.not_brought_back)) : "") +
      (rep.kept_dirs.length ? block(`${own.src} 删除了，但里面有被忽略的文件，所以保留的目录`, list(rep.kept_dirs)) : "")
    );
  }

  function idleHtml() {
    if (own.report?.status === "up_to_date") {
      return `<h3 class="m-big">不用合并</h3><p>${esc(own.dst)} 已经包含 ${esc(own.src)} 的全部改动。</p>`;
    }
    if (own.report) return ""; // 被拒绝：原因在上面的说明里
    return `<h3 class="m-big">先预览，再决定</h3>
      <p>预览会算出哪些文件要改、有没有冲突、有没有名字一边去掉另一边还在用。它不会改动 ${esc(own.dst)}。</p>
      <p class="d">${own.testCommand ? `确认合并时会先跑测试：<code>${esc(own.testCommand)}</code>` : "没有配置测试，合并前不会检查代码能不能用。"}</p>`;
  }

  function renderBody() {
    const rep = own.report;
    compareGate.next();
    const html = own.running?.test && own.part === "ts" ? testHtml(rep)
      : !hasPlan() ? idleHtml()
      : own.part === "cf" ? conflictsHtml()
      : own.part === "al" ? alertsHtml(rep)
      : own.part === "ts" ? testHtml(rep)
      : own.part === "no" ? othersHtml(rep)
      : filesHtml(rep);
    $("merge-body").innerHTML = html;
    const swap = $("merge-body").querySelector("[data-swap]");
    if (swap) swap.disabled = Boolean(own.running);
    const out = $("merge-output");
    if (out) out.scrollTop = out.scrollHeight;
  }

  // 底栏：[说明, 主按键 "preview" | "execute", 按键文字, 能不能按]
  function bar() {
    const { report: rep, running, dst, src } = own;
    if (running) {
      if (running.action === "preview") return [`正在预览${running.test ? "并跑测试" : ""}。${dst} 不会变化。`, "preview", "正在预览", false];
      return running.test
        ? [`正在跑测试，通过后才合并。${dst} 还没有变化。`, "execute", "正在测试", false]
        : [`正在把 ${src} 合进 ${dst}。`, "execute", "正在合并", false];
    }
    if (!rep) return [`预览只计算结果，不会改动 ${dst}。`, "preview", "预览合并", true];
    const left = unchosen() - blocked();
    if (own.stale || own.problem) return [`${rep.status === "merged" ? "" : `现在 ${dst} 没有变化。`}重新预览后才能合并。`, "preview", "重新预览", true];
    if (rep.status === "merged") return [`${src} 又有新改动时，可以再合并一次。`, "preview", "再预览一次", true];
    if (hasPlan() && left) return [`还有 ${left} 处冲突没选。现在 ${dst} 没有变化。`, "preview", "按这些选择重新预览", false];
    if (hasPlan() && blocked()) return [`有 ${blocked()} 处冲突要先在分支里改好。现在 ${dst} 没有变化。`, "preview", "重新预览", true];
    if (own.conflicts.length && (own.dirty || rep.status === "conflict")) return ["冲突都选好了，再预览一次就能合并。", "preview", "按这些选择重新预览", true];
    if (own.dirty) return ["选项变了，重新预览后才能合并。", "preview", "重新预览", true];
    if (own.plan) {
      const n = `将改动 ${dst} 的 ${rep.changed_paths.length} 个文件。`;
      return own.testCommand ? [`${n}按下后先跑测试，通过才合并。`, "execute", "测试并合并", true] : [`${n}没有配置测试，会直接合并。`, "execute", `合进 ${dst}`, true];
    }
    if (rep.status === "ready") return ["这次预览不是在这个页面做的，重新预览后才能合并。", "preview", "重新预览", true];
    if (rep.status === "up_to_date") return [`${src} 有新改动时再来合并。`, "preview", "重新预览", true];
    return [`${rep.status === "test_failed" ? "改好以后" : "处理好以后"}重新预览。现在 ${dst} 没有变化。`, "preview", "重新预览", true];
  }

  function renderBar() {
    const [text, act, label, enabled] = bar();
    if ($("merge-confirm-text").textContent !== text) $("merge-confirm-text").textContent = text;
    for (const name of ["preview", "execute"]) {
      const b = $(`btn-merge-${name}`);
      b.hidden = name !== act;
      b.disabled = name !== act || !enabled;
      b.setAttribute("aria-busy", String(Boolean(own.running)));
      if (name === act) b.textContent = label;
    }
    // 已经做完时，再来一次不是主要操作
    $("btn-merge-preview").classList.toggle("go", !finished() || Boolean(own.stale || own.problem));
  }

  /* ---- 分支图 ---- */
  function graphState() {
    const rep = own.report;
    if (own.running) return ["checking", own.running.test ? "正在跑测试" : own.running.action === "execute" ? "正在合并" : "正在预览"];
    if (!rep) return ["idle", "还没有预览"];
    if (rep.status === "merged") return ["merged", "已合并"];
    if (rep.status === "up_to_date") return ["merged", "不用合并"];
    if (own.stale || own.dirty || own.problem) return ["idle", "要重新预览"];
    if (rep.status === "conflict") return ["conflict", `${rep.conflicts.length} 处冲突`];
    if (rep.status === "ready") return ["ready", "可以合并"];
    if (rep.status === "test_failed") return ["failed", "测试没通过"];
    return ["idle", rep.status === "refused" ? "不能合并" : "没有合并"];
  }

  async function drawGraph() {
    const turn = graphGate.next();
    plan.loading("正在读取历史…");
    try {
      const data = await UI.branchGraph.data();
      if (!turn.current) return;
      graphData = data;
      headSeq = state.pulse?.workspace_head_seq ?? headSeq;
      plan.ready();
      paintGraph();
    } catch (err) {
      if (turn.current) plan.error("分支图", err, drawGraph);
    }
  }

  function paintGraph() {
    if (!graphData || !own.src) return;
    const [kind, note] = graphState();
    UI.branchGraph.render($("merge-graph"), {
      ...graphData,
      source: own.src,
      target: own.dst,
      state: kind,
      note,
      conflicts: own.report?.conflicts.length || 0,
      base: own.report?.base || null,
      onSelect: (name) => {
        if (name !== own.dst && !own.running) setPair(name, own.dst);
      },
    });
  }
  const celebrate = () => UI.branchGraph.join?.($("merge-graph"));

  /* ---- 操作 ---- */
  function setPair(src, dst) {
    if (own.running) return renderFacts();
    if (src === own.src && dst === own.dst) return;
    forget();
    // 两个选成一样的：另一个让到原来的位置，等于换个方向
    if (src === dst) [src, dst] = [own.dst, own.src];
    own.src = src;
    own.dst = dst;
    if (state.view === "merge") UI.setParams({ from: src, into: dst });
    render();
  }

  function pick(button) {
    const [i, choice] = button.dataset.pick.split(":");
    const { c } = own.conflicts[Number(i)];
    if (own.choices.get(c.path)?.choice === choice) own.choices.delete(c.path);
    else own.choices.set(c.path, { choice, token: c.token });
    touch();
    // 只改这一条，焦点不动；对照重画后高度可能变，把按下的键留在原来的位置
    const top = button.getBoundingClientRect().top;
    own.conflicts.forEach((item, j) => {
      const other = item.c;
      if (other.path !== c.path || !canChoose(other)) return;
      const now = own.choices.get(c.path)?.choice || "";
      const clash = $(`merge-result-${j}`).closest(".m-clash");
      clash.dataset.choice = now;
      if (item.text) clash.querySelector(".m-look").innerHTML = threeHtml(item);
      clash.querySelectorAll("[data-pick]").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.pick === `${j}:${now}`)));
      $(`merge-result-${j}`).textContent = now ? choiceResult(other, now) : "";
    });
    const moved = button.getBoundingClientRect().top - top;
    if (moved) (window.matchMedia("(max-width:820px)").matches ? window : $("merge-scroll")).scrollBy(0, moved);
    renderNotes();
    renderTodo();
    renderBar();
    paintGraph();
  }

  function onClick(e) {
    const b = e.target.closest("button");
    if (!b) return;
    const d = b.dataset;
    if (own.running && !d.part && !d.compare) return;
    if (d.part) {
      own.part = d.part;
      renderTodo();
      renderBody();
      $("merge-scroll").scrollTop = 0;
      if (window.matchMedia("(max-width:820px)").matches) $("merge-pane").scrollIntoView({ block: "start" });
    } else if (d.pick) pick(b);
    else if (d.compare) compare(b);
    else if ("swap" in d) setPair(own.dst, own.src);
    else if ("settle" in d) UI.setBranch(own.src).then(() => UI.go("conflicts"));
    else if ("watch" in d) watch();
    else if ("bring" in d) {
      own.reintroduce = true;
      preview();
    }
  }

  // 别的页面开始的任务：转过去看
  async function watch() {
    try {
      const { job } = await api("/api/merge");
      if (own.running) return;
      if (job?.state === "running") {
        setPair(job.source, job.target);
        follow(job, null);
        render();
      } else {
        own.problem = null;
        render();
      }
    } catch (err) {
      own.problem = { text: err.message };
      renderNotes();
    }
  }

  function mount(panel) {
    root = UI.region($("merge-root"));
    plan = UI.region($("merge-plan"));
    UI.splitter($("merge-split"), { target: $("merge-two"), cssVar: "--top", initial: 38, min: 24, max: 64, key: "merge", onResize: paintGraph });
    panel.addEventListener("click", onClick);
    $("merge-source").addEventListener("change", (e) => setPair(e.target.value, own.dst));
    $("merge-target").addEventListener("change", (e) => setPair(own.src, e.target.value));
    const option = (id, key) =>
      $(id).addEventListener("change", (e) => {
        own[key] = e.target.checked;
        touch();
        renderNotes();
        renderBar();
        paintGraph();
      });
    option("merge-run-test", "runTest");
    option("merge-reintroduce", "reintroduce");
    $("btn-merge-preview").addEventListener("click", preview);
    $("btn-merge-execute").addEventListener("click", execute);
  }

  // 换分支：默认的来源会跟着变，旧预览和选择作废。正在进行的任务不受影响，接着显示
  function reset() {
    loadGate.next();
    if (own.running) return;
    forget();
    own.src = "";
    own.dst = "";
    root?.reset();
  }

  const HTML = `
    <div id="merge-root" class="m-root"><div id="merge-two" class="two">
      <section class="chart" aria-labelledby="merge-title">
        <div class="bar"><h2 id="merge-title">分支合并</h2><div id="merge-key" class="key"></div></div>
        <div id="merge-plan" class="plan sheetof"><div id="merge-graph" class="m-graph"></div></div>
      </section>
      <section class="detail" aria-label="合并前的检查">
        <div id="merge-split" class="split" data-axis="y" aria-label="调整分支图的高度"></div>
        <div class="facts">
          <div class="m-ends">
            <label for="merge-source">来源</label><select id="merge-source" class="field"></select>
            <label for="merge-target">合进</label><select id="merge-target" class="field"></select>
          </div>
          <ul id="merge-todo" class="m-todo" hidden></ul>
          <div class="m-options">
            <label class="check"><input id="merge-run-test" type="checkbox" disabled><span>预览时也跑一遍测试</span></label>
            <label class="check"><input id="merge-reintroduce" type="checkbox"><span id="merge-reintroduce-text">把用恢复撤掉的改动也带回来</span></label>
          </div>
        </div>
        <div id="merge-pane" class="pane">
          <div id="merge-scroll" class="scroll" tabindex="0" role="region" aria-label="合并内容">
            <div id="merge-notes"></div>
            <div id="merge-body"></div>
          </div>
          <div id="merge-bar" class="confirm">
            <p id="merge-confirm-text" class="confirm-text" role="status"></p>
            <div class="confirm-acts">
              <button id="btn-merge-preview" type="button" class="btn go" data-write>预览合并</button>
              <button id="btn-merge-execute" type="button" class="btn go" data-write hidden disabled>合并</button>
            </div>
          </div>
        </div>
      </section>
    </div></div>
  `;

  UI.view({ id: "merge", title: "分支合并", html: HTML, fill: true, mount, load, reset, pulse });
})();
