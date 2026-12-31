/* 结论溯源:每条结论是一条线,从登记那刻画起,依赖的文件一改就断在那一刻。
   另一半是读取记录:文件 × 会话。没有记录只能说“无法确认”,不能说没有读过。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, query, gate, region, state } = UI;

  const EVENT_LIMIT = 2000;
  const LOOKUP_LIMIT = 40; // 最近一页里没有的改动,最多单独查这么多条的时刻
  const PAGE = 200; // 一次最多画多少行
  const OPS = {
    Write: "改写", Create: "新建", Unlink: "删除", Rename: "改名", Chmod: "改权限", Truncate: "截断",
    Restore: "恢复时改动", Merge: "合并时改动",
  };
  const SOURCES = [[1, "直接打开"], [2, "搜索"], [4, "git"], [8, "编译或测试"], [16, "epochfs 命令"], [32, "其他程序"]];

  let chartRegion;
  let factsRegion;
  let diffRegion;
  let setMode;
  const listGate = gate();
  const sideGate = gate();
  const diffGate = gate();
  const own = {
    mode: "claims", // claims | reads
    claims: [],
    reads: [],
    times: new Map(), // 事件序号 → 时刻(纳秒)
    last: 0, // 最近一次改动的时刻
    filter: "",
    limit: PAGE,
    claim: null, // 选中的结论编号
    dep: null, // 选中的依赖路径
    read: null, // 选中的读取记录 { session, file }
  };

  /* ---- 小工具 ---- */
  const visible = (s) =>
    String(s).replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u2028-\u202e\u2060-\u206f\ufeff]/g, (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`);
  const pathHTML = (p) => {
    const dir = fmt.dir(p);
    return `<bdi class="path" title="${esc(visible(p))}"><span class="dir">${esc(visible(dir ? `${dir}/` : ""))}</span><span class="file">${esc(visible(fmt.base(p)))}</span></bdi>`;
  };
  const ms = (ns) => Number(ns) / 1e6;
  const when = (ns) => {
    if (!(Number(ns) > 0)) return "时间未知";
    const [a, b] = [new Date(ms(ns)), new Date(ms(own.last))];
    return !own.last || a.toDateString() === b.toDateString() ? fmt.hm(ns) : `${a.getMonth() + 1}月${a.getDate()}日 ${fmt.hm(ns)}`;
  };
  const opName = (op) => OPS[op] || "改动";
  const glyph = (whole) =>
    `<svg viewBox="0 0 20 20" aria-hidden="true">${whole ? '<path class="run" d="M1 10H19"/>' : '<path class="run" d="M1 10H7M13 10H19"/><path class="run thin" d="M6 14L9 6M11 14L14 6"/>'}</svg>`;

  /* 一个依赖现在的状况。原因来自服务端的 stale_reasons,没有对应原因时不猜是谁改的 */
  function depState(claim, dep) {
    const reason = (claim.stale_reasons || []).find((r) => r.path === dep.rel_path);
    if (!reason && !dep.is_stale) return { whole: true, text: "没有变" };
    const seq = reason?.culprit_seq || null;
    if (!seq) return { reason, text: dep.current_hash ? "内容和登记时不同，查不到是哪次改动" : "文件已经不在了，查不到是哪次改动" };
    const at = own.times.get(seq);
    const act = `${at ? when(at) : `第 ${seq} 号改动`} 被 ${reason.culprit_session || "未知会话"} ${opName(reason.op)}`;
    return { reason, seq, at, act, text: dep.is_stale ? act : `${act}，后来又改回了登记时的内容` };
  }
  const breaks = (claim) =>
    claim.deps
      .map((dep) => ({ dep, ...depState(claim, dep) }))
      .filter((s) => !s.whole)
      .sort((a, b) => (a.seq ?? Infinity) - (b.seq ?? Infinity));
  const isStale = (c) => c.status === "Stale";
  const has = (text) => String(text ?? "").toLowerCase().includes(own.filter);
  const shownClaims = () => own.claims.filter((c) => !own.filter || has(c.summary) || has(c.session_id) || c.deps.some((d) => has(d.rel_path)));

  /* ---- 取数 ---- */
  async function loadList() {
    const turn = listGate.next();
    const branch = state.branch;
    const reads = own.mode === "reads";
    chartRegion.loading(reads ? "正在读取读取记录…" : "正在读取结论…");
    try {
      // 时刻只影响画图,查不到时结论照样显示
      const recent = api(query("/api/timeline", { branch, limit: EVENT_LIMIT })).catch(() => null);
      const data = await api(query(reads ? "/api/readsets" : "/api/claims", { branch }), { timeoutMs: 30000 });
      const events = (await recent)?.events || [];
      if (!turn.current) return;
      for (const e of events) own.times.set(e.seq, e.timestamp_ns);
      own.last = Math.max(own.last, events.at(-1)?.timestamp_ns || 0);
      if (reads) own.reads = data.entries || [];
      else {
        own.claims = (data.claims || []).sort((a, b) => isStale(b) - isStale(a) || b.created_ns - a.created_ns);
        await findTimes(branch);
        if (!turn.current) return;
      }
      $("claims-fresh").hidden = true;
      render();
    } catch (err) {
      if (!turn.current) return;
      chartRegion.error(reads ? "读取记录" : "结论", err, loadList);
      if (!(reads ? own.reads : own.claims).length) clearSide();
    }
  }

  // 很早的改动不在最近一页里,逐条补查
  async function findTimes(branch) {
    const missing = new Set();
    for (const c of own.claims) {
      for (const r of c.stale_reasons || []) if (r.culprit_seq && !own.times.has(r.culprit_seq)) missing.add(r.culprit_seq);
    }
    await Promise.all(
      [...missing].slice(0, LOOKUP_LIMIT).map(async (seq) => {
        try {
          const { events = [] } = await api(query("/api/timeline", { branch, after_seq: seq - 1, limit: 1 }));
          if (events[0]?.seq === seq) own.times.set(seq, events[0].timestamp_ns);
        } catch (_err) {
          // 查不到时刻就写改动编号
        }
      })
    );
  }

  /* ---- 上半部 ---- */
  function renderKey() {
    const reads = own.mode === "reads";
    $("claims-key").innerHTML = reads
      ? `<span>${glyph(true)}读的是现在这一版</span><span>${glyph(false)}读过以后又改了</span><span>空白：没有记录，无法确认有没有读过</span>`
      : `<span>${glyph(true)}仍然有效</span><span>${glyph(false)}断在依赖被改的那一刻</span>`;
    $("claims-lanes").hidden = reads;
    $("claims-matrix").hidden = !reads;
    showOffline();
  }

  function render() {
    renderKey();
    if (own.mode === "reads") renderMatrix();
    else renderLanes();
  }

  // 上半部没有内容时,下半部也不留旧的
  function nothing(options) {
    chartRegion.empty(options);
    clearSide();
  }
  function clearSide() {
    sideGate.next();
    diffGate.next();
    $("claims-facts").innerHTML = "";
    $("claims-diff").innerHTML = "";
    factsRegion.empty({ title: "" });
    diffRegion.empty({ title: "" });
  }
  const noMatch = () => nothing({ title: "没有符合筛选的内容", hint: `筛选的是“${own.filter}”。`, action: { label: "清除筛选", run: clearFilter } });

  function clearFilter() {
    $("claims-filter").value = "";
    own.filter = "";
    render();
  }

  const moreHTML = (total) =>
    total > own.limit ? `<div class="more"><button type="button" class="btn sm" data-more>还有 ${total - own.limit} 行，接着显示</button></div>` : "";

  function renderLanes() {
    if (!own.claims.length) {
      nothing({
        title: "还没有登记过结论",
        hint: "agent 跑完测试或读完代码后，可以把结论登记下来。之后它依赖的文件一变，这里就会标出来。",
        cmd: "epochfs claim add --help",
      });
      return;
    }
    const list = shownClaims();
    if (!list.length) return noMatch();
    if (!list.some((c) => c.claim_id === own.claim)) {
      own.claim = list[0].claim_id;
      own.dep = null;
    }
    const at = list.findIndex((c) => c.claim_id === own.claim);
    if (at >= own.limit) own.limit = at + 1;
    $("claims-lanes").innerHTML =
      `<svg class="axis" aria-hidden="true"></svg>` +
      list
        .slice(0, own.limit)
        .map(
          (c) => `<button type="button" class="lane ${UI.who(c.actor_id)}" data-claim="${esc(c.claim_id)}">
            <span><b>${esc(c.summary)}</b><span class="d">${esc(c.session_id)}，<span class="badge ${isStale(c) ? "broken" : "whole"}">${isStale(c) ? "已过期" : "仍有效"}</span></span></span>
            <svg aria-hidden="true"></svg></button>`
        )
        .join("") +
      moreHTML(list.length);
    chartRegion.ready();
    markLane();
    drawLanes();
    showClaim();
  }

  const lanes = () => [...$("claims-lanes").querySelectorAll(".lane")];
  function markLane() {
    for (const b of lanes()) {
      const on = b.dataset.claim === own.claim;
      b.setAttribute("aria-pressed", String(on));
      b.tabIndex = on ? 0 : -1;
    }
  }

  const STEPS = [1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600, 43200, 86400, 172800, 604800, 2592000].map((s) => s * 1000);
  function ticks(t0, t1, width) {
    const step = STEPS.find((s) => (width * s) / (t1 - t0) >= 110) || STEPS.at(-1) * Math.ceil((110 * (t1 - t0)) / width / STEPS.at(-1));
    const zone = new Date(t0).getTimezoneOffset() * 60000;
    const out = [];
    for (let t = Math.ceil((t0 - zone) / step) * step + zone; t <= t1; t += step) {
      const d = new Date(t);
      const day = step >= 86400000 || d.getHours() + d.getMinutes() + d.getSeconds() === 0;
      const strong = day || (step < 3600000 && d.getMinutes() + d.getSeconds() === 0);
      out.push({ t, strong, text: day ? `${d.getMonth() + 1}月${d.getDate()}日` : step < 60000 ? fmt.hms(d) : fmt.hm(d) });
    }
    return out;
  }

  function drawLanes() {
    const rows = lanes();
    const first = rows[0]?.querySelector("svg");
    const W = first?.clientWidth;
    if (own.mode !== "claims" || !W) return;
    const small = W < 520;
    const [L, R, H] = [10, small ? 10 : 24, small ? 52 : 64];
    const claims = new Map(own.claims.map((c) => [c.claim_id, c]));
    const starts = rows.map((b) => ms(claims.get(b.dataset.claim).created_ns)).filter((t) => t > 0);
    const stops = rows.flatMap((b) => breaks(claims.get(b.dataset.claim)).map((s) => ms(s.at || 0)));
    const t1 = Math.max(ms(own.last), ...starts, ...stops);
    const t0 = Math.min(...starts, t1 - 1000);
    const pad = (t1 - t0) * 0.02;
    const X = (t) => L + ((t - t0 + pad) / (t1 - t0 + pad)) * (W - L - R);
    const marks = ticks(t0 - pad, t1, W - L - R);
    const grid = marks.map((m) => `<path class="tick${m.strong ? " strong" : ""}" d="M${X(m.t).toFixed(1)} 0V${H}"/>`).join("");

    const axis = $("claims-lanes").querySelector(".axis");
    const shift = first.getBoundingClientRect().left - axis.getBoundingClientRect().left;
    axis.innerHTML = `<g transform="translate(${shift} 0)">${marks
      .map((m) => `<text class="${m.strong ? "" : "m"}" x="${X(m.t).toFixed(1)}" y="17" text-anchor="middle"${m.strong ? ' font-weight="600"' : ""}>${m.text}</text>`)
      .join("")}</g>`;
    rows.forEach((b) => {
      b.querySelector("svg").innerHTML = grid + laneSVG(claims.get(b.dataset.claim), X, W, W - R, H);
    });
  }

  function laneSVG(claim, X, W, end, H) {
    const y = H === 52 ? 34 : 38;
    const a = claim.created_ns > 0 ? X(ms(claim.created_ns)) : 10;
    const all = breaks(claim);
    const timed = all.filter((s) => s.at).sort((p, q) => p.at - q.at);
    const text = (x, right, words) => `<text class="halo" x="${x}" y="${y - 13}" text-anchor="${right ? "end" : "start"}">${esc(words)}</text>`;
    const dot = `<circle class="sh" cx="${a + 0.8}" cy="${y + 1.6}" r="5"/><circle class="dot" cx="${a}" cy="${y}" r="4.4"/><circle class="hi" cx="${a - 1.3}" cy="${y - 1.4}" r="1.4"/>`;
    if (!isStale(claim)) return `<path class="bleed" d="M${a} ${y}H${end}"/><path class="run" d="M${a} ${y}H${end}"/>${dot}`;
    if (!timed.length) {
      // 已经过期,但不知道断在哪一刻:整条画成点线,不假装知道
      return `<path class="run un" d="M${a} ${y}H${end}"/>${text(a, a > W * 0.6, all[0] ? `${fmt.base(all[0].dep.rel_path)} ${all[0].text}` : "已过期，查不到原因")}${dot}`;
    }
    const x = Math.min(Math.max(X(ms(timed[0].at)), a + 14), end - 2);
    const right = x > W * 0.6;
    return (
      `<path class="bleed" d="M${a} ${y}H${x - 5}"/><path class="run" d="M${a} ${y}H${x - 5}"/>` +
      `<path class="run cut" d="M${x - 7} ${y + 7}L${x - 2} ${y - 7}M${x + 2} ${y + 7}L${x + 7} ${y - 7}"/>` +
      (end > x + 9 ? `<path class="run un" d="M${x + 8} ${y}H${end}"/>` : "") +
      timed.slice(1).map((s) => `<path class="run cut" d="M${Math.max(X(ms(s.at)), x + 11).toFixed(1)} ${y - 5}v10"/>`).join("") +
      text(right ? Math.min(x + 8, W - 2) : Math.max(x - 6, 2), right, `${fmt.base(timed[0].dep.rel_path)} ${timed[0].act}`) +
      dot
    );
  }

  /* ---- 下半部 ---- */
  function remember() {
    const reads = own.mode === "reads";
    UI.setParams({
      tab: reads ? "reads" : null,
      claim: reads ? null : own.claim,
      file: reads ? own.read?.file : own.dep,
      session: reads ? own.read?.session : null,
    });
  }

  function showClaim() {
    const claim = own.claims.find((c) => c.claim_id === own.claim);
    const broken = breaks(claim);
    if (!claim.deps.some((d) => d.rel_path === own.dep)) own.dep = (broken[0]?.dep || claim.deps[0])?.rel_path ?? null;
    const now = broken.filter((s) => s.dep.is_stale).length;
    let verdict = "它依赖的文件都没有变过，结论仍然有效。";
    if (isStale(claim)) {
      verdict = `登记以后，它依赖的 ${claim.deps.length} 个文件里有 ${broken.length} 个改过${now < broken.length ? `，其中 ${broken.length - now} 个又改回来了` : ""}。这条结论不能再直接采用。`;
    }
    const order = [...broken.map((s) => s.dep), ...claim.deps.filter((d) => !broken.some((s) => s.dep === d))];
    $("claims-facts").innerHTML = `<h2>${esc(claim.summary)}</h2>
      <p class="line"><b>${esc(claim.session_id)}</b> 在 ${when(claim.created_ns)} 登记，${esc(claim.kind_zh || claim.kind)}，编号 ${esc(claim.claim_id)}</p>
      <p class="line">${verdict}</p>
      ${order.length ? `<h3>它依赖的文件</h3><ul class="deps">${order
        .map((d) => {
          const s = depState(claim, d);
          return `<li><button type="button" class="pick ${s.reason?.culprit_actor ? UI.who(s.reason.culprit_actor) : "sys"}" data-dep="${esc(d.rel_path)}">${glyph(s.whole)}${pathHTML(d.rel_path)}<span class="d">${esc(s.text)}</span></button></li>`;
        })
        .join("")}</ul>` : '<p class="line">登记时没有绑定文件，所以无法判断它是否过期。</p>'}`;
    factsRegion.ready();
    showDep();
  }

  function showDep() {
    const claim = own.claims.find((c) => c.claim_id === own.claim);
    const dep = claim.deps.find((d) => d.rel_path === own.dep);
    $("claims-facts").querySelectorAll("[data-dep]").forEach((b) => current(b, b.dataset.dep === own.dep));
    remember();
    if (!dep) return showDiff(null, "没有可以对照的文件。");
    const s = depState(claim, dep);
    if (s.whole) return showDiff(null, `${visible(fmt.base(dep.rel_path))} 和登记时一样，没有差异。`);
    if (!s.seq) return showDiff(null, `${visible(fmt.base(dep.rel_path))} ${s.text}。它可能是在没有挂载时被改的。`);
    return showDiff({ seq: s.seq, path: dep.rel_path, lead: `让结论过期的改动：${s.act}` });
  }

  const current = (b, on) => (on ? b.setAttribute("aria-current", "true") : b.removeAttribute("aria-current"));

  // change: { seq, path, lead };没有对应改动时只写一句话
  async function showDiff(change, words = "") {
    const turn = diffGate.next();
    diffRegion.reset();
    if (!change) {
      $("claims-diff").innerHTML = `<p class="say">${esc(words)}</p>`;
      diffRegion.ready();
      return;
    }
    diffRegion.loading("正在读取这次改动…");
    try {
      const data = await api(query("/api/diff", { branch: state.branch, seq: change.seq, path: change.path }), { timeoutMs: 15000 });
      if (!turn.current) return;
      const a = data.attribution || {};
      const note = a.op === "Rename" ? `<p class="say">文件改了名：${pathHTML(a.rel_path)} 变成 ${pathHTML(a.dst_path || "")}。</p>` : a.op === "Unlink" ? '<p class="say">文件被删除，下面是删除前的内容。</p>' : "";
      $("claims-diff").innerHTML = `<div class="why"><p>${esc(change.lead)}</p><button type="button" class="link" data-open-seq="${change.seq}">在时间线里看</button></div>${note}
        ${a.op === "Rename" ? "" : `<div class="body">${UI.diff.html(data, { left: "改之前", right: "改之后" })}</div>`}`;
      diffRegion.ready();
      $("claims-diff-region").scrollTop = 0;
    } catch (err) {
      if (turn.current) diffRegion.error("这次改动", err, () => showDiff(change));
    }
  }

  /* ---- 读取记录 ---- */
  const isFresh = (r) => r.status === "Fresh";
  const same = (r, k) => k && r.session_id === k.session && r.rel_path === k.file;
  const sourceText = (bits) => SOURCES.filter(([b]) => (bits || 0) & b).map(([, t]) => t).join("、") || "未知";

  function renderMatrix() {
    if (!own.reads.length) {
      nothing({
        title: "没有读取记录",
        hint: "这不等于没有人读过，只能说无法确认。agent 通过自己的视图读文件时，这里才会记下读的是哪一版。",
        cmd: "epochfs view create --help",
      });
      return;
    }
    const list = own.reads.filter((r) => !own.filter || has(r.rel_path) || has(r.session_id));
    if (!list.length) return noMatch();
    if (!list.some((r) => same(r, own.read))) {
      const r = list.find((x) => !isFresh(x)) || list[0];
      own.read = { session: r.session_id, file: r.rel_path };
    }
    const sessions = [...new Map(list.map((r) => [r.session_id, r.actor_id]))];
    const files = new Map();
    for (const r of list) {
      if (!files.has(r.rel_path)) files.set(r.rel_path, new Map());
      files.get(r.rel_path).set(r.session_id, r);
    }
    const paths = [...files.keys()].sort((a, b) => fmt.dir(a).localeCompare(fmt.dir(b)) || a.localeCompare(b));
    const at = paths.indexOf(own.read.file);
    if (at >= own.limit) own.limit = at + 1;
    $("claims-matrix").innerHTML = `<table><thead><tr><th scope="col">文件</th>${sessions
      .map(([s, a]) => `<th scope="col"><span class="who ${UI.who(a)}">${esc(s)}</span></th>`)
      .join("")}</tr></thead><tbody>${paths
      .slice(0, own.limit)
      .map(
        (p) => `<tr><th scope="row">${pathHTML(p)}</th>${sessions
          .map(([s, a]) => {
            const r = files.get(p).get(s);
            if (!r) return '<td><span class="sr-only">没有记录，无法确认</span></td>';
            return `<td><button type="button" class="${UI.who(a)}" data-session="${esc(s)}" data-file="${esc(p)}" aria-label="${esc(`${visible(fmt.base(p))}，${s}，${isFresh(r) ? "读的是现在这一版" : "读过以后又改了"}`)}">${glyph(isFresh(r))}</button></td>`;
          })
          .join("")}</tr>`
      )
      .join("")}</tbody></table>${moreHTML(paths.length)}`;
    chartRegion.ready();
    showRead();
  }

  const cells = () => [...$("claims-matrix").querySelectorAll("[data-file]")];
  async function showRead() {
    const turn = sideGate.next();
    const r = own.reads.find((x) => same(x, own.read));
    for (const b of cells()) {
      const on = b.dataset.file === own.read.file && b.dataset.session === own.read.session;
      b.setAttribute("aria-pressed", String(on));
      b.tabIndex = on ? 0 : -1;
    }
    remember();
    const fresh = isFresh(r);
    const status = fresh ? "内容没有再变" : r.current_hash ? "之后又改了" : "文件已经不在了";
    $("claims-facts").innerHTML = `<p class="d wrap">${esc(visible(fmt.dir(r.rel_path)))}${fmt.dir(r.rel_path) ? "/" : ""}</p><h2>${esc(visible(fmt.base(r.rel_path)))}</h2>
      <p class="line"><b>${esc(r.session_id)}</b> 读过它，<span class="badge ${fresh ? "whole" : "broken"}">${status}</span></p>
      <dl class="kv"><dt>第一次读</dt><dd>${r.first_read_ns ? when(r.first_read_ns) : "没有记下"}</dd><dt>最近一次</dt><dd>${when(r.last_read_ns)}</dd>
      <dt>怎么读的</dt><dd>${esc(sourceText(r.sources))}${r.last_tool_name ? `（${esc(r.last_tool_name)}）` : ""}</dd>
      ${r.trust_level === "L3" ? "" : `<dt>可信等级</dt><dd>${esc(r.trust_level)}，会话身份不能完全确定</dd>`}</dl>
      <div id="claims-later"></div>`;
    factsRegion.ready();
    if (fresh) return showDiff(null, "读到的内容和现在一样，没有差异。");
    // 读过以后的改动。改动列表和差异各自取,互不影响
    diffGate.next();
    diffRegion.reset();
    diffRegion.loading("正在找它读过以后的改动…");
    try {
      const data = await api(query("/api/timeline", { branch: state.branch, file: r.rel_path, after_seq: r.first_seq, limit: EVENT_LIMIT }), { timeoutMs: 15000 });
      if (!turn.current) return;
      const later = (data.events || []).filter((e) => e.timestamp_ns >= r.last_read_ns);
      const last = later.at(-1);
      if (!last) return showDiff(null, "内容已经不是它读到的那一版，但查不到是哪次改动。");
      $("claims-later").innerHTML = `<h3>它读过以后的改动</h3><ul class="deps">${later
        .slice(-50)
        .reverse()
        .map((e) => `<li><button type="button" class="pick ${UI.who(e.actor_id)}" data-seq="${e.seq}" data-lead="${esc(`${when(e.timestamp_ns)} ${e.session_id} ${opName(e.op)}`)}"><svg viewBox="0 0 20 20" aria-hidden="true"><circle class="dot" cx="10" cy="10" r="4"/></svg><span>${esc(`${when(e.timestamp_ns)} ${e.session_id} ${opName(e.op)}`)}</span></button></li>`)
        .join("")}</ul>${later.length > 50 ? `<p class="d">只列出最近 50 次，共 ${later.length} 次。</p>` : ""}`;
      pickLater($("claims-later").querySelector("[data-seq]"));
    } catch (err) {
      if (turn.current) diffRegion.error("读过以后的改动", err, showRead);
    }
  }

  function pickLater(button) {
    $("claims-later").querySelectorAll("[data-seq]").forEach((b) => current(b, b === button));
    showDiff({ seq: button.dataset.seq, path: own.read.file, lead: button.dataset.lead });
  }

  /* ---- 事件 ---- */
  function onClick(e) {
    const b = e.target.closest("button");
    if (!b) return;
    const { claim, dep, file, session, seq, openSeq } = b.dataset;
    if (claim) {
      if (claim !== own.claim) own.dep = null;
      own.claim = claim;
      markLane();
      showClaim();
    } else if (dep) {
      own.dep = dep;
      showDep();
    } else if (file) {
      own.read = { session, file };
      showRead();
    } else if (seq) pickLater(b);
    else if (openSeq) UI.go("timeline", { seq: openSeq, culprit: own.mode === "claims" ? 1 : null });
    else if ("more" in b.dataset) {
      own.limit += PAGE;
      render();
    }
  }

  // 上下键换结论;读取记录里四个方向都能走,跳过没有记录的格子
  function onKey(e) {
    const lane = e.target.closest(".lane");
    const cell = e.target.closest("[data-file]");
    let next = null;
    if (lane) {
      const all = lanes();
      const i = all.indexOf(lane);
      next = { ArrowDown: all[i + 1], ArrowUp: all[i - 1], Home: all[0], End: all.at(-1) }[e.key];
    } else if (cell) {
      const all = cells();
      const i = all.indexOf(cell);
      const column = all.filter((c) => c.dataset.session === cell.dataset.session);
      const j = column.indexOf(cell);
      next = { ArrowRight: all[i + 1], ArrowLeft: all[i - 1], ArrowDown: column[j + 1], ArrowUp: column[j - 1], Home: all[0], End: all.at(-1) }[e.key];
    }
    if (!next) return;
    e.preventDefault();
    next.focus();
    next.click();
  }

  function mount(panel) {
    chartRegion = region($("claims-region"));
    factsRegion = region($("claims-facts-region"));
    diffRegion = region($("claims-diff-region"));
    setMode = UI.segmented($("claims-mode"), (mode) => {
      own.mode = mode;
      own.limit = PAGE;
      own.dep = null;
      own[mode] = []; // 重新取,不留切走之前的
      chartRegion.reset();
      renderKey();
      clearSide();
      loadList();
    });
    for (const id of ["claims-region", "claims-facts-region", "claims-diff-region"]) $(id).addEventListener("click", onClick);
    $("claims-region").addEventListener("keydown", onKey);
    $("claims-fresh").addEventListener("click", loadList);
    $("claims-filter").addEventListener("input", (e) => {
      own.filter = e.target.value.trim().toLowerCase();
      own.limit = PAGE;
      if ((own.mode === "reads" ? own.reads : own.claims).length) render();
    });
    if (window.ResizeObserver) new ResizeObserver(drawLanes).observe($("claims-lanes"));
    const handle = panel?.querySelector?.(".split");
    if (handle) UI.splitter(handle, { target: panel.querySelector(".two"), cssVar: "--top", initial: 48, min: 20, max: 75, key: "claims" });
  }

  async function load({ reason, params }) {
    if (reason !== "reconnect" && Object.keys(params).length) {
      const mode = params.tab === "reads" ? "reads" : "claims";
      if (mode !== own.mode) chartRegion.reset();
      own.mode = mode;
      setMode(mode);
      if (mode === "reads") own.read = params.session && params.file ? { session: params.session, file: params.file } : null;
      else {
        own.claim = params.claim || null;
        own.dep = params.file || null;
      }
    }
    renderKey();
    await loadList();
  }

  function reset() {
    listGate.next();
    sideGate.next();
    diffGate.next();
    Object.assign(own, { claims: [], reads: [], times: new Map(), last: 0, limit: PAGE, claim: null, dep: null, read: null });
    for (const r of [chartRegion, factsRegion, diffRegion]) r.reset();
    for (const id of ["claims-lanes", "claims-matrix", "claims-facts", "claims-diff"]) $(id).innerHTML = "";
    $("claims-fresh").hidden = true;
  }

  // 没有挂载时直接改的文件还没进历史,这时的“仍然有效”和“没有变”只到最后一次记录为止
  function showOffline() {
    $("claims-unmounted").hidden = state.pulse?.daemon_online !== false;
  }

  // 有变化只提示,不打断正在看的内容
  function pulse(now, before) {
    showOffline();
    const changed = own.mode === "reads" ? now.head_seq !== before.head_seq : now.claims !== before.claims || now.stale_claims !== before.stale_claims;
    if (!changed) return;
    $("claims-fresh").textContent = own.mode === "reads" ? "文件有新改动，更新" : "结论有变化，更新";
    $("claims-fresh").hidden = false;
  }

  const HTML = `
  <div class="two">
    <section class="chart">
      <div class="bar">
        <div id="claims-mode" class="seg" role="group" aria-label="看结论还是读取记录"><button type="button" data-value="claims" aria-pressed="true">结论</button><button type="button" data-value="reads" aria-pressed="false">读取记录</button></div>
        <div id="claims-key" class="key sys" aria-hidden="true"></div>
        <input id="claims-filter" class="field end" type="search" placeholder="按文件、会话或内容筛选" aria-label="按文件、会话或内容筛选" autocomplete="off" spellcheck="false">
      </div>
      <button id="claims-fresh" type="button" class="btn fresh" hidden>结论有变化，更新</button>
      <div class="plan sheetof"><div id="claims-region">
        <div id="claims-lanes" class="lanes"></div>
        <div id="claims-matrix" class="matrix" tabindex="0" role="region" aria-label="读取记录表" hidden></div>
      </div></div>
    </section>
    <section class="detail">
      <div class="split" data-axis="y" aria-label="调整图的高度"></div>
      <div class="facts" id="claims-facts-region"><p id="claims-unmounted" class="said" hidden>现在没有挂载。直接改过的文件要等下次挂载才会记下来，下面的状态可能不包括这些改动。</p><div id="claims-facts" aria-live="polite"></div></div>
      <div class="pane"><div class="diff" id="claims-diff-region" tabindex="0" role="region" aria-label="改动内容"><div id="claims-diff"></div></div></div>
    </section>
  </div>`;

  UI.view({ id: "claims", title: "结论溯源", fill: true, html: HTML, mount, load, reset, pulse });
})();
