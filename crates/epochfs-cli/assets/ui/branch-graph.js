/* 时间刻度 UI.timeAxis 和分支图 UI.branchGraph。时间线与合并页共用,都只画图,不改数据。 */
(() => {
  "use strict";
  const { esc, fmt, api, query, who } = UI;
  const MIN = 6e4;
  const ms = (ns) => Number(ns) / 1e6;

  /* ---- 时间刻度 ----
     长时间没人动文件的空档会压成一小段,否则隔一夜的历史全挤在两头。
     scale(times, t0, t1, x0, x1):times 是画出来的事件时刻(毫秒),不必排序。 */
  const IDLE_MS = 30 * MIN;
  const IDLE_SHARE = 0.08; // 空档要超过“有人在干活的时间”的这个比例才压缩
  function scale(times, t0, t1, x0, x1) {
    const inside = times.filter((t) => t > t0 && t < t1).sort((a, b) => a - b);
    const edges = [t0, ...inside, t1];
    const gaps = [];
    for (let i = 1; i < edges.length; i += 1) {
      if (edges[i] - edges[i - 1] > IDLE_MS) gaps.push([edges[i - 1], edges[i]]);
    }
    gaps.sort((a, b) => b[1] - b[0] - (a[1] - a[0]));
    // 取尽可能多的空档,只要其中最短的一个仍明显长于剩下的活动时间
    let idle = gaps.reduce((sum, [a, b]) => sum + b - a, 0);
    while (gaps.length) {
      const last = gaps.at(-1);
      if (last[1] - last[0] > (t1 - t0 - idle) * IDLE_SHARE) break;
      idle -= last[1] - last[0];
      gaps.pop();
    }
    gaps.sort((a, b) => a[0] - b[0]);
    const width = x1 - x0;
    const gapPx = gaps.length ? Math.min(52, (width * 0.3) / gaps.length) : 0;
    const busy = t1 - t0 - idle || 1;
    const perMs = (width - gapPx * gaps.length) / busy;
    const parts = [];
    let t = t0;
    let x = x0;
    const add = (end, w, isIdle) => {
      if (end > t || isIdle) parts.push({ t0: t, t1: end, x0: x, x1: x + w, idle: isIdle });
      x += w;
      t = end;
    };
    for (const [a, b] of gaps) {
      // 空档两边各留一点活动时间的边距,事件点不会贴在断口上
      add(a, (a - t) * perMs, false);
      add(b, gapPx, true);
    }
    add(t1, (t1 - t) * perMs, false);
    const at = (p, v, from, to, out0, out1) => out0 + ((v - from) / (to - from || 1)) * (out1 - out0);
    return {
      t0, t1, x0, x1, perMs,
      breaks: parts.filter((p) => p.idle),
      x(v) {
        const p = parts.find((q) => v <= q.t1) || parts.at(-1);
        return at(p, v, p.t0, p.t1, p.x0, p.x1);
      },
      t(v) {
        const p = parts.find((q) => v <= q.x1) || parts.at(-1);
        return at(p, v, p.x0, p.x1, p.t0, p.t1);
      },
    };
  }

  // 不压空档的版本:线的长短本身有含义时用,例如一条结论有效了多久
  const linear = (t0, t1, x0, x1) => {
    const perMs = (x1 - x0) / (t1 - t0 || 1);
    return { t0, t1, x0, x1, perMs, breaks: [], x: (t) => x0 + (t - t0) * perMs, t: (x) => t0 + (x - x0) / perMs };
  };

  // [标数字的间隔, 中线, 细线],单位秒
  const STEPS = [
    [1, 1, 0.2], [2, 1, 0.5], [5, 5, 1], [10, 10, 2], [30, 10, 2], [60, 60, 10], [120, 60, 20], [300, 300, 60], [600, 600, 60],
    [1800, 600, 120], [3600, 1800, 600], [7200, 3600, 1200], [10800, 3600, 1800], [21600, 7200, 3600], [43200, 21600, 7200],
    [86400, 43200, 21600], [172800, 86400, 43200], [604800, 86400, 86400], [2592000, 604800, 604800],
  ];
  const zone = (t) => new Date(t).getTimezoneOffset() * MIN;
  const dayOf = (t) => new Date(t).toDateString();
  const md = (t) => `${new Date(t).getMonth() + 1}月${new Date(t).getDate()}日`;

  /* 返回 { lines: [{x, level: 0 细 | 1 中 | 2 整}], labels: [{x, text, strong}] } */
  function ticks(s, minLabelPx) {
    const [big, mid, small] = (STEPS.find(([b]) => b * 1000 * s.perMs >= minLabelPx) || STEPS.at(-1)).map((v) => v * 1000);
    const step = small * s.perMs >= 5 ? small : mid;
    const lines = [];
    const labels = [];
    let day = null;
    let skipTo = -Infinity;
    const off = zone(s.t0);
    let budget = 2000;
    for (let t = Math.ceil((s.t0 - off) / step) * step + off; t <= s.t1 && (budget -= 1) > 0; t += step) {
      const gap = s.breaks.find((p) => t > p.t0 && t < p.t1);
      if (gap) {
        // 跳过整段空档,不逐格走
        t = Math.floor((gap.t1 - off) / step) * step + off;
        continue;
      }
      const local = Math.round(t - off);
      const is = (n) => local % n === 0;
      const hour = is(3600e3) && big < 3600e3;
      lines.push({ x: s.x(t), level: hour || is(864e5) ? 2 : is(mid) ? 1 : 0 });
      if (!is(big)) continue;
      const x = s.x(t);
      if (x < skipTo) continue;
      const newDay = dayOf(t) !== day;
      const first = day === null;
      day = dayOf(t);
      let text = big >= 864e5 ? md(t) : big < MIN ? fmt.hms(new Date(t)) : fmt.hm(new Date(t));
      if (newDay && big < 864e5) text = is(864e5) ? md(t) : first && dayOf(s.t0) === dayOf(s.t1) ? text : `${md(t)} ${text}`;
      labels.push({ x, text, strong: hour || newDay && !first });
      skipTo = x + minLabelPx * 0.6;
    }
    return { lines, labels };
  }

  function span(t) {
    if (t < MIN) return `${Math.max(1, Math.round(t / 1000))} 秒`;
    if (t < 60 * MIN) return `${Math.round(t / MIN)} 分钟`;
    if (t < 48 * 60 * MIN) return `${Math.round(t / 60 / MIN)} 小时`;
    return `${Math.round(t / 1440 / MIN)} 天`;
  }

  /* 标在图纸顶上的刻度,几个视图共用:文字在 y=15,线从 top 到 bottom。返回 { lines, labels } 两段 SVG */
  function ruler(s, { minLabelPx = 150, top = 24, bottom, from = -Infinity } = {}) {
    const axis = ticks(s, minLabelPx);
    return {
      lines: axis.lines
        .filter((l) => l.level)
        .map((l) => `<line class="bg-tick" x1="${l.x.toFixed(1)}" x2="${l.x.toFixed(1)}" y1="${top}" y2="${bottom}" stroke="var(${l.level === 2 ? "--rule2" : "--rule"})" stroke-width="${l.level === 2 ? 1.4 : 0.8}"/>`)
        .join(""),
      labels:
        axis.labels
          .filter((l) => l.x > from)
          .map((l) => `<text class="${l.strong ? "" : "m"}" x="${l.x.toFixed(1)}" y="15" text-anchor="middle"${l.strong ? ' font-weight="600"' : ""}>${esc(l.text)}</text>`)
          .join("") +
        s.breaks
          .filter((p) => p.x1 - p.x0 > 40)
          .map((p) => `<text class="halo m" x="${(p.x0 + p.x1) / 2}" y="${bottom - 2}" text-anchor="middle">${span(p.t1 - p.t0)}</text>`)
          .join(""),
    };
  }

  UI.timeAxis = { scale, linear, ticks, ruler, span };

  /* ---- 分支图 ---- */
  const drawn = new WeakMap(); // 容器 → 最近一次的参数
  const clip = (s, n = 26) => (s.length > n ? `${s.slice(0, n - 11)}…${s.slice(-10)}` : s);

  async function data() {
    const [b, recent, merges] = await Promise.all([
      api("/api/branches"),
      api(query("/api/timeline", { branch: "*", limit: 2000 })),
      api(query("/api/timeline", { branch: "*", op: "merge", limit: 500 })),
    ]);
    return { branches: b.branches || [], events: recent.events || [], merges: merges.events || [] };
  }

  // 目标分支在中线,其余按最近活动排在上下;放不下的不画,写明个数
  function lanes(o, H) {
    const last = new Map();
    for (const e of [...o.events, ...o.merges]) last.set(e.branch_id, Math.max(last.get(e.branch_id) || 0, ms(e.timestamp_ns)));
    const by = new Map(o.branches.map((b) => [b.branch_id, b]));
    const target = by.has(o.target) ? o.target : (o.branches.find((b) => !b.parent_branch) || o.branches[0])?.branch_id;
    // 来源、目标和它们的父分支一定画出来
    const must = new Set();
    for (const start of [o.source, target]) {
      for (let n = start; n && by.has(n) && !must.has(n); n = by.get(n).parent_branch) must.add(n);
    }
    must.delete(target);
    const rank = (b) => (must.has(b.branch_id) ? Infinity : last.get(b.branch_id) || ms(b.created_ns));
    const others = o.branches.filter((b) => b.branch_id !== target).sort((a, b) => (rank(a) === rank(b) ? 0 : rank(b) - rank(a)));
    const mid = H * 0.54;
    const room = Math.max(1, Math.floor((mid - 48) / 28));
    const shown = others.slice(0, Math.max(room * 2, must.size));
    // 来源在上方第一条;其余按分出的先后交替放,早分出的靠里
    const order = shown.sort((a, b) => (b.branch_id === o.source) - (a.branch_id === o.source) || ms(a.created_ns) - ms(b.created_ns));
    const sides = Math.ceil(order.length / 2);
    const gap = Math.min(sides > 1 ? 44 : 60, (mid - 48) / Math.max(1, sides));
    const y = new Map([[target, mid]]);
    order.forEach((b, i) => y.set(b.branch_id, mid + (i % 2 ? 1 : -1) * gap * (Math.floor(i / 2) + 1)));
    return { target, y, last, hidden: others.length - shown.length, list: [by.get(target), ...order].filter(Boolean) };
  }

  const NOTES = { idle: () => "", conflict: (n) => `${n || ""} 处冲突`.trim(), ready: () => "可以合并", checking: () => "正在检查…", failed: () => "没有通过", merged: () => "已合并" };

  function draw(el) {
    const o = drawn.get(el);
    const W = el.clientWidth;
    const H = el.clientHeight;
    if (!o || !W || !H || !o.branches.length) return;
    const small = W < 520;
    const { target, y, last, hidden, list } = lanes(o, H);
    const mid = y.get(target);
    const names = new Set(y.keys());
    const events = o.events.filter((e) => names.has(e.branch_id));
    const merges = o.merges.filter((e) => e.merge && names.has(e.branch_id) && names.has(e.merge.source_branch));
    const times = [...events, ...merges].map((e) => ms(e.timestamp_ns)).concat(list.map((b) => ms(b.created_ns))).filter((t) => t > 0);
    let t0 = Math.min(...times.concat(Infinity));
    let t1 = Math.max(...times, 0);
    if (!Number.isFinite(t0)) return;
    const pad = Math.max((t1 - t0) * 0.02, MIN / 2);
    t0 -= pad;
    t1 += pad;
    const L = small ? 14 : 24;
    const R = small ? 86 : 150;
    const now = W - R;
    const s = scale(times, t0, t1, L, now);
    const X = (ns) => s.x(ms(ns));
    const live = o.state && o.state !== "none" && o.source && y.has(o.source) && o.source !== target;
    // 合并时颜色表示这次的角色:目标 --l2、来源 --l1,其余灰;平时表示谁在改
    const colour = (b) => {
      if (o.source) return b.branch_id === target ? "claude" : b.branch_id === o.source ? "codex" : "sys";
      const mine = events.filter((e) => e.branch_id === b.branch_id && who(e.actor_id) !== "sys");
      return mine.length ? who(mine.at(-1).actor_id) : "sys";
    };

    let g = "";
    const axis = ruler(s, { minLabelPx: small ? 90 : 150, bottom: H - 8, from: 24 });
    g += axis.lines + axis.labels;

    // 主线先画,分支压在上面
    for (const b of list) {
      const name = b.branch_id;
      const yy = y.get(name);
      const isTarget = name === target;
      const isSource = name === o.source;
      const c = colour(b);
      const a = Math.max(L, X(b.created_ns));
      const from = y.get(b.parent_branch) ?? mid;
      const dn = Math.sign(yy - mid) || 1;
      let out = merges.filter((e) => e.merge.source_branch === name).sort((p, q) => p.seq - q.seq);
      // 刚完成的这次合并由终点那条弧表示,不再画第二条
      if (live && isSource && o.state === "merged" && out.at(-1)?.branch_id === target) out = out.slice(0, -1);
      const stops = events.filter((e) => e.branch_id === name && (e.rel_path || e.dst_path));
      const end = Math.max(a + 26, last.has(name) ? s.x(last.get(name)) : a, ...out.map((e) => X(e.timestamp_ns) - 26));
      const start = y.has(b.parent_branch) || (b.parent_branch && !isTarget) ? `M${a} ${from}Q${a + 4} ${yy} ${a + 26} ${yy}` : `M${a} ${yy}`;
      let d = `${start}H${isTarget ? now : end}`;
      for (const e of out) {
        const x = X(e.timestamp_ns);
        d += `M${x - 26} ${yy}Q${x - 4} ${yy} ${x} ${y.get(e.branch_id)}`;
      }
      const merged = out.length > 0 && out.at(-1).branch_id === target && !(live && isSource);
      const strong = isTarget || isSource;
      // 同一像素上的点只画一个,几千次改动也只有几百个节点
      const seen = new Set();
      const dots = stops
        .map((e) => {
          const x = Math.round(X(e.timestamp_ns) / 3) * 3;
          if (seen.has(x)) return "";
          seen.add(x);
          return `<circle class="dot" cx="${x}" cy="${yy}" r="${isTarget ? 2.2 : 3.2}"/>`;
        })
        .join("");
      const label = clip(name, small ? 16 : 26) + (merged && !small ? "，已合入" : "");
      const room = now - (a + 30);
      const est = label.length * 8;
      const text = isTarget
        ? `<text class="halo" x="${now + 18}" y="${yy + 5}" font-weight="600">${esc(label)}</text>`
        : `<text x="${est > room ? now : a + 30}" y="${dn < 0 ? yy - 10 : yy + 21}"${est > room ? ' text-anchor="end"' : ""}${isSource ? ' font-weight="600"' : ""}${o.source && !strong ? ' class="halo m"' : ' class="halo"'}>${esc(label)}</text>`;
      const pick = o.onSelect && !isTarget;
      const say = `${name}，${b.parent_branch ? `从 ${b.parent_branch} 分出，` : ""}${stops.length} 次改动${merged ? `，已合入 ${target}` : ""}`;
      g += `<g class="bg-line ${c}"${pick ? ` data-branch="${esc(name)}" role="button" tabindex="0" aria-pressed="${isSource}" aria-label="${esc(say)}"` : ""}>${pick ? `<path class="bg-hit" d="${d}"/>` : ""}<path class="bleed" d="${d}"/><path class="run${strong ? " bg-strong" : ""}" d="${d}"/>${dots}${text}</g>`;
    }
    // 共同起点:正好是分叉点时画在分叉处,否则画在那个版本之前最近的一次改动上
    if (o.base && y.has(o.base.branch)) {
      const fork = list.find((b) => b.parent_branch === o.base.branch && Number(b.parent_seq) === Number(o.base.seq) && [o.source, target].includes(b.branch_id));
      const at = fork?.created_ns ?? [...events, ...merges].filter((e) => e.branch_id === o.base.branch && e.seq <= o.base.seq).sort((p, q) => q.seq - p.seq)[0]?.timestamp_ns ?? list.find((b) => b.branch_id === o.base.branch).created_ns;
      const x = Math.max(L, X(at));
      const yy = y.get(o.base.branch);
      const below = y.get(o.source) < yy;
      g += `<circle class="ring" cx="${x}" cy="${yy}" r="8"/><text class="halo" x="${x}" y="${below ? yy + 25 : yy - 15}" text-anchor="${x < 60 ? "start" : "middle"}">共同起点</text>`;
    }
    if (live) {
      const x = Math.max(s.x(last.get(o.source) || t0), X(list.find((b) => b.branch_id === o.source).created_ns) + 26);
      const yy = y.get(o.source);
      const k = Math.min(44, Math.max(10, (now - x) * 0.6));
      const d = `M${x} ${yy}H${now - k}Q${now - 6} ${yy} ${now} ${mid}`;
      const good = o.state === "ready" || o.state === "merged";
      const mark = good
        ? `<path class="bg-check" d="M${now - 4.6} ${mid}l3.2 3.4 6-7"/>`
        : o.state === "conflict"
          ? `<text x="${now}" y="${mid + 4.5}" text-anchor="middle" font-weight="600">${Number(o.conflicts) || "!"}</text>`
          : o.state === "failed"
            ? `<path class="bg-check" d="M${now - 4} ${mid - 4}l8 8M${now + 4} ${mid - 4}l-8 8"/>`
            : "";
      const note = o.note ?? NOTES[o.state]?.(o.conflicts) ?? "";
      g += `<g class="bg-join codex" data-state="${esc(o.state)}"><path class="bg-plan" d="${d}"/><path class="bg-solid" pathLength="1" d="${d}"/><circle class="bg-end" cx="${now}" cy="${mid}" r="11"/>${mark}<text class="halo bg-note" x="${now + 18}" y="${mid + 24}">${esc(note)}</text></g>`;
    }
    if (hidden) g += `<text class="halo m" x="${L}" y="${H - 10}">还有 ${hidden} 个分支没画</text>`;
    const about = `分支图：${list.length + hidden} 个分支，中间是 ${target}${live ? `，${o.source} 到 ${target}：${o.note ?? NOTES[o.state]?.(o.conflicts) ?? ""}` : ""}`;
    const held = el.contains?.(document.activeElement) ? document.activeElement.dataset?.branch : null;
    el.innerHTML = `<svg class="bg-svg" role="${o.onSelect ? "group" : "img"}" aria-label="${esc(about)}">${g}</svg>`;
    if (held) [...el.querySelectorAll("[data-branch]")].find((n) => n.dataset.branch === held)?.focus();
  }

  const watcher = typeof ResizeObserver === "function" ? new ResizeObserver((list) => list.forEach((r) => draw(r.target))) : null;

  /* 画进 el(放在 .plan.sheetof 里,要有高度)。同一个 el 可以反复调用;尺寸变了自动重画。
     branches、events、merges   data() 的返回,原样传入
     target      画在中线的分支,默认根分支
     source      可选:从它到目标画待合并的虚线;给了以后颜色表示角色,目标 --l2、来源 --l1、其余灰
     state       idle | checking | conflict | failed | ready | merged,不给就不画虚线
     conflicts   state 为 conflict 时圆里的数字
     note        终点旁的字,默认按 state 给出
     base        { branch, seq } 共同起点,画一个圈
     onSelect    点某条分支时调用,参数是分支名;不给就不可点 */
  function render(el, options) {
    const first = !drawn.has(el);
    drawn.set(el, { events: [], merges: [], ...options, branches: options.branches || [] });
    if (first) {
      const choose = (node) => {
        const o = drawn.get(el);
        if (node && o.onSelect) o.onSelect(node.dataset.branch);
      };
      el.addEventListener("click", (e) => choose(e.target.closest("[data-branch]")));
      el.addEventListener("keydown", (e) => {
        if (e.key !== "Enter" && e.key !== " ") return;
        const node = e.target.closest("[data-branch]");
        if (!node) return;
        e.preventDefault();
        choose(node);
      });
      watcher?.observe(el);
    }
    draw(el);
  }

  // 合并成功的一刻:虚线走成实线
  function join(el) {
    const node = el.querySelector(".bg-join");
    if (!node || window.matchMedia?.("(prefers-reduced-motion:reduce)").matches) return Promise.resolve();
    node.classList.add("bg-go");
    return new Promise((resolve) => setTimeout(resolve, 280));
  }

  UI.branchGraph = { data, render, join };
})();
