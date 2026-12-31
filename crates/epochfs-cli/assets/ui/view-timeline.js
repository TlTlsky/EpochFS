/* 变更时间线:运行图。文件是车站(横线),会话是列车(折线),横轴是时间。
   上面选时刻,下面看那次改动。画法见 README.md 的“版面和图线”。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, query, region, state, timeAxis } = UI;

  const PAGE = 1000; // 一次取多少个事件
  const KEEP = 3000; // 图上最多留多少个,再多就丢掉另一头的
  const MIN = 6e4;
  const TOP = 48;
  const BOT = 34;
  const ROW = 16; // 每站至少这么高,放不下就按目录合并
  const DENSE = 240; // 图上的点多于这个数:不画光影,只有选中的会话保持全色
  const EASY = 160; // 刚打开时挑一个不超过这么多点的时间范围
  // 时间范围,从长到短。只列出对眼前这段历史有意义的几个
  const RANGES = {
    "7d": [10080 * MIN, "7 天"], "1d": [1440 * MIN, "1 天"], "6h": [360 * MIN, "6 小时"], "1h": [60 * MIN, "1 小时"],
    "30m": [30 * MIN, "30 分钟"], "10m": [10 * MIN, "10 分钟"], "2m": [2 * MIN, "2 分钟"], "20s": [MIN / 3, "20 秒"],
  };
  const OPS = {
    Create: "新建", Write: "改写", Truncate: "清空", Unlink: "删除", Rename: "改名", Mkdir: "新建目录", Rmdir: "删除目录",
    Symlink: "建链接", Chmod: "改权限", Read: "读取", Checkpoint: "建检查点", Restore: "恢复", Fork: "分出分支", Merge: "合并",
    GitTransition: "切换 Git 版本", BypassWrite: "绕过记录写入", RecoverySync: "崩溃后补记", Purge: "清除内容",
  };
  const CHANGES = { Added: "新增", Deleted: "删除", Modified: "改写", ModeChanged: "改权限", TypeChanged: "换类型" };

  const listGate = UI.gate();
  const freshGate = UI.gate();
  const diffGate = UI.gate();
  const sideGate = UI.gate();
  let chartRegion;
  let diffRegion;

  // 图上的数据
  let events = []; // 按 seq 从小到大
  let bySeq = new Map();
  let older = null; // 还有更早的:下一页的 before_seq
  let atHead = true; // 图的右端就是最新
  let head = 0; // 已经取到或放在 fresh 里的最大序号
  let fresh = []; // 新事件,等用户点了才放进图里
  let summary = null;
  let conflicts = new Map(); // 冲突事件的 seq → /api/conflicts 的一行
  let culprits = new Map(); // seq → 因它过期的结论
  let checkpoints = null;
  const mergePaths = new Map(); // 合并事件的 seq → 改到的路径
  const diffs = new Map(); // 最近看过的差异
  let shownWork = null; // 只用来重画当前比较的文件列表，切换比较后丢弃

  // 看到哪了;除 sel 以外都由 look 决定画法,全部能写进地址
  let sel = null;
  let culprit = null;
  let look = blankLook();
  function blankLook() {
    return { session: "", actor: "", op: "", path: "", dir: "", others: true, range: "", vs: "", file: "", win: null };
  }

  // 画完以后留下的几何,供命中和滑块用
  let geo = null;
  let pos = [];
  let runs = [];
  let drag = null;
  let hot = null;
  let drawTimer = 0;
  let settleTimer = 0;

  const narrow = () => ($("tl-plot").clientWidth || 1200) < 600;
  const calm = () => window.matchMedia?.("(prefers-reduced-motion:reduce)").matches;
  const cut = (s, n) => (s.length > n ? `${s.slice(0, Math.floor(n / 2) - 1)}…${s.slice(-Math.ceil(n / 2))}` : s);
  // 估算文字宽度,只用来避让
  const wide = (s) => [...s].reduce((w, c) => w + (c.charCodeAt(0) > 0x2e80 ? 13 : 6.6), 0);
  const day = (t) => new Date(t).toDateString();
  const hm = (t) => fmt.hm(new Date(t));
  const when = (t) => (day(t) === day(Date.now()) ? hm(t) : `${new Date(t).getMonth() + 1}月${new Date(t).getDate()}日 ${hm(t)}`);
  const clock = (t) => (geo && geo.b - geo.a < 15 * MIN ? fmt.hms(new Date(t)) : hm(t));
  const filtered = () => Boolean(look.actor || look.op || look.path);
  const scope = () => (look.others ? "*" : state.branch);

  /* ================= 取数 ================= */

  function tidy(raw) {
    const path = raw.dst_path || raw.rel_path || "";
    return { ...raw, seq: Number(raw.seq), t: Number(raw.timestamp_ns) / 1e6, path, mark: !path, st: path };
  }

  /* 取一页。平时用 /api/timeline;按路径片段找时用 /api/history,它只查一个分支,而且要自己算下一页。 */
  async function fetchPage({ before, after, limit = PAGE } = {}) {
    if (look.path && after === undefined) {
      const data = await api(query("/api/history", { branch: state.branch, path: look.path, actor: look.actor, op: look.op, before_seq: before, limit }), { timeoutMs: 20000 });
      const list = (data.events || []).map(tidy).sort((a, b) => a.seq - b.seq);
      return { list, older: list.length >= limit && list[0].seq > 1 ? list[0].seq : null, head: 0 };
    }
    const data = await api(query("/api/timeline", { branch: scope(), actor: look.actor, op: look.op, before_seq: before, after_seq: after, limit }), { timeoutMs: 15000 });
    let list = (data.events || []).map(tidy);
    if (look.path) list = list.filter((e) => (e.path + "\n" + e.rel_path).includes(look.path) && e.branch_id === state.branch);
    return { list, older: data.next_before_seq ?? null, next: data.next_after_seq, more: data.has_more, head: Number(data.head_seq) || 0 };
  }

  // 筛选按扫描窗口分页，空页不代表没有符合条件的事件。
  async function fetchBack(before, turn) {
    let page = await fetchPage({ before });
    const top = page.head;
    while (!page.list.length && page.older && turn.current) {
      if (before !== undefined && page.older >= before) throw new Error("读取更早改动时分页位置没有前移。");
      before = page.older;
      page = await fetchPage({ before });
    }
    page.head = top; // 翻页期间写入的事件留给下一次轮询
    return page;
  }

  function setEvents(list) {
    bySeq = new Map(list.map((e) => [e.seq, e]));
    events = [...bySeq.values()].sort((a, b) => a.seq - b.seq);
    annotate();
  }

  /* 事件之间的关系:改名前后算同一站;新建目录归到随后写入的文件;恢复撤销了哪些改动。 */
  function annotate() {
    const alias = new Map();
    const next = new Map();
    for (let i = events.length - 1; i >= 0; i -= 1) {
      const e = events[i];
      e.undone = 0;
      if (e.mark) continue;
      const key = (p) => `${e.branch_id}\n${p}`;
      e.st = alias.get(key(e.path)) || e.path;
      if (e.op === "Rename") {
        alias.delete(key(e.path));
        alias.set(key(e.rel_path), e.st);
      } else if (e.op === "Create") {
        alias.delete(key(e.path)); // 再往前的同名文件是另一个文件
      } else if (e.op === "Mkdir" || e.op === "Rmdir") {
        const n = next.get(runKey(e));
        e.st = n && n.startsWith(`${e.path}/`) ? n : `${e.path}/`;
      }
      next.set(runKey(e), e.st);
    }
    for (const r of events) {
      const back = r.restore;
      if (!back || (back.target_branch && back.target_branch !== r.branch_id)) continue;
      const paths = back.paths || [];
      const covers = (p) => !paths.length || paths.some((q) => p === q || p.startsWith(`${q}/`));
      for (const e of events) {
        if (e.seq >= r.seq) break;
        if (e.branch_id !== r.branch_id || e.mark || !covers(e.path)) continue;
        if (e.seq > back.target_seq) e.undone = r.seq;
        else if (e.undone > back.target_seq) e.undone = 0; // 撤销它的那次恢复本身也被退回了
      }
    }
  }

  const runKey = (e) => `${e.session_id}\n${e.branch_id}`;

  /* 读图。target 给出时保证图里有这个事件;keep 为真时留在原来的位置。 */
  async function loadTimeline(target, { keep = false } = {}) {
    const turn = listGate.next();
    freshGate.next();
    chartRegion.loading("正在读取改动历史…");
    try {
      const goal = target || (keep && !atHead ? sel : null);
      let page = await fetchBack(undefined, turn);
      if (!turn.current) return;
      const top = Math.max(page.head, page.list.at(-1)?.seq || 0);
      let latest = true;
      const has = () => page.list.some((e) => e.seq === goal);
      if (goal && !has() && goal <= top) {
        // 较早的事件:把它放在这一页靠后的位置,两边都看得到
        const mid = await fetchPage({ before: goal + Math.floor(PAGE / 4) });
        if (!turn.current) return;
        if (mid.list.some((e) => e.seq === goal)) {
          page = mid;
          latest = (page.list.at(-1)?.seq || 0) >= top;
        }
      }
      if (goal && !has() && (filtered() || !look.others)) {
        // 筛选挡住了要找的事件:以事件为准
        Object.assign(look, { actor: "", op: "", path: "", dir: "", others: true });
        syncLook();
        return await loadTimeline(target);
      }
      setEvents(page.list);
      older = page.older;
      atHead = latest;
      head = top;
      fresh = [];
      showFresh();
      if (target && !bySeq.has(target)) UI.toast(`没有找到事件 #${target}，它可能在别的工作区。`, true);
      if (target && !bySeq.has(target)) culprit = null;
      if (!events.length) return showEmpty();
      chartRegion.ready();
      showDetail(true);
      if (look.range === null) look.range = easyRange();
      paint();
      const at = bySeq.has(target) ? target : bySeq.has(sel) ? sel : latestPick();
      pick(at, { quiet: true });
      loadSide(true);
    } catch (err) {
      if (!turn.current) return;
      if (!events.length) showDetail(false);
      chartRegion.error("改动历史", err, () => loadTimeline(target, { keep }));
    }
  }

  const latestPick = () => (events.filter((e) => !e.mark && (!look.dir || inDir(e)) && !e.resolution).at(-1) || events.at(-1)).seq;

  // 没有东西可选时收起下半部,图纸占满
  const showDetail = (on) => $("tl-two").classList.toggle("tl-none", !on);

  function showEmpty() {
    sel = null;
    geo = null;
    diffGate.next();
    $("tl-facts").innerHTML = "";
    $("tl-trains").innerHTML = "";
    $("tl-range").hidden = true;
    $("tl-density").hidden = true;
    showDetail(false);
    chartRegion.empty(
      filtered()
        ? { title: "没有符合筛选条件的改动", action: { label: "清除筛选", run: resetFilters } }
        : {
            title: "还没有任何改动",
            hint: "挂载工作区以后，在里面改任何一个文件，这里就会出现第一条线。",
            cmd: "epochfs mount --lower ~/ws_lower --mountpoint ~/ws",
          }
    );
  }

  // 往前翻一页,接在图的左边
  async function loadMoreTimeline() {
    if (!older) return;
    const turn = listGate.next();
    const button = $("btn-tl-load-more");
    button.setAttribute("aria-busy", "true");
    try {
      const page = await fetchBack(older, turn);
      if (!turn.current) return;
      let list = [...page.list, ...events];
      if (list.length > KEEP) {
        list = list.slice(0, KEEP);
        atHead = false;
      }
      older = page.older;
      look.win = null;
      look.range = "";
      setEvents(list);
      if (!events.length) return showEmpty();
      paint();
      pick(page.list.at(-1)?.seq ?? sel);
    } catch (err) {
      if (turn.current) UI.toast(`没能读取更早的改动：${err.message}`, true);
    } finally {
      button.setAttribute("aria-busy", "false");
    }
  }

  // 图的右端不是最新时,再往后接一页
  async function loadNewer() {
    const turn = listGate.next();
    try {
      let after = events.at(-1).seq;
      let page = await fetchPage({ after });
      const top = page.head;
      while (turn.current && !page.list.length && page.more) {
        if (!(page.next > after)) throw new Error("读取后续改动时分页位置没有前进。");
        after = page.next;
        if (after >= top) break;
        page = await fetchPage({ after });
      }
      if (!turn.current) return;
      if (page.head > top) page.list = page.list.filter((e) => e.seq <= top);
      const first = page.list[0]?.seq;
      let list = [...events, ...page.list];
      if (list.length > KEEP) {
        list = list.slice(-KEEP);
        older = list[0].seq;
      }
      atHead = !page.more || page.next >= top;
      setEvents(list);
      paint();
      if (first) pick(first);
    } catch (err) {
      if (turn.current) UI.toast(`没能读取之后的改动：${err.message}`, true);
    }
  }

  // 画图以外的数据:密度、冲突的另一半、过期结论。取不到也不影响主图
  async function loadSide(all) {
    const turn = sideGate.next();
    const branch = state.branch;
    const jobs = [
      api(query("/api/conflicts", { branch, texts: 0 })).then((d) => {
        if (turn.current) conflicts = new Map((d.conflicts || []).map((c) => [Number(c.event_seq), c]));
      }),
      api(query("/api/claims", { branch })).then((d) => {
        if (!turn.current) return;
        culprits = new Map();
        for (const c of d.claims || []) {
          for (const r of c.stale_reasons || []) {
            const k = Number(r.culprit_seq);
            if (k) culprits.set(k, [...(culprits.get(k) || []), c]);
          }
        }
      }),
    ];
    if (all) {
      jobs.push(api(query("/api/timeline/summary", { branch: scope(), buckets: 240 })).then((d) => {
        if (turn.current) summary = d;
      }));
    }
    await Promise.allSettled(jobs);
    if (!turn.current || !events.length) return;
    if (!$("tl-filter").open) syncLook();
    paint();
    if (sel) facts();
    loadMerges(turn);
  }

  // 合并到了哪些文件要逐个问,只问最近几次
  async function loadMerges(turn) {
    const wanted = events.filter((e) => e.merge && e.branch_id === state.branch && !mergePaths.has(e.seq)).slice(-8);
    if (!wanted.length) return;
    await Promise.allSettled(wanted.map((e) => getDiff({ seq: e.seq }).then((d) => mergePaths.set(e.seq, d.restore_deltas || []))));
    if (turn.current) paint();
  }

  /* ================= 新事件 ================= */

  // 只把新事件取回来放着,不动画面
  async function takeFresh() {
    const turn = freshGate.next();
    const from = head;
    try {
      const page = await fetchPage({ after: from, limit: 2000 });
      if (!turn.current || head !== from) return;
      head = Math.max(head, page.next || 0, page.head && !page.more ? page.head : 0);
      fresh.push(...page.list);
      fresh.more = page.more;
      if (!events.length && fresh.length) return loadTimeline();
      showFresh();
    } catch (_err) {
      // 下一次轮询再试
    }
  }

  function showFresh() {
    const n = fresh.length;
    const b = $("tl-fresh");
    b.hidden = !n;
    if (n) b.textContent = fresh.more ? `超过 ${n} 条新改动，显示` : `${n} 条新改动，显示`;
  }

  function applyFresh() {
    const last = fresh.filter((e) => !e.mark).at(-1)?.seq || fresh.at(-1)?.seq;
    look.win = null;
    if (!atHead || fresh.more || fresh.length > PAGE) return loadTimeline(fresh.more ? undefined : last);
    let list = [...events, ...fresh];
    if (list.length > KEEP) {
      list = list.slice(-KEEP);
      older = list[0].seq;
    }
    fresh = [];
    showFresh();
    setEvents(list);
    paint();
    if (last) pick(last);
    $("tl-plot").focus({ preventScroll: true });
    loadSide(true);
  }

  function pulse(now, before) {
    if (!chartRegion || drag) return;
    const top = Number((look.others ? now.workspace_head_seq : now.head_seq) || 0);
    if (top > head) takeFresh();
    if (before && (now.open_conflicts !== before.open_conflicts || now.stale_claims !== before.stale_claims)) loadSide(false);
    if (before && now.checkpoints !== before.checkpoints) checkpoints = null;
  }

  /* ================= 排版:哪些站、哪段时间 ================= */

  const inDir = (e) => e.st === look.dir || e.st.startsWith(look.dir);
  const shown = () => events.filter((e) => e.mark || !look.dir || inDir(e));

  function windowOf() {
    const last = events.at(-1).t;
    const first = events[0].t;
    const t0 = Math.min(first, last);
    const t1 = Math.max(first, last);
    let [a, b] = look.win || (RANGES[look.range] ? [Math.max(t0, t1 - RANGES[look.range][0] * 1.02), t1] : [t0, t1]);
    // 只有一两次改动时也留出能看的宽度
    const pad = Math.max((b - a) * 0.025, (b - a) < 4000 ? 2000 - (b - a) / 2 : 0, 200);
    if (!look.win) {
      a -= pad;
      b += pad;
    }
    return { a, b, t0, t1 };
  }
  const countIn = (range) => {
    const from = events.at(-1).t - RANGES[range][0];
    return events.reduce((n, e) => n + (e.t >= from), 0);
  };
  const useful = () => Object.keys(RANGES).filter((k) => events.at(-1).t - events[0].t > RANGES[k][0] * 1.25 && countIn(k) >= 5);
  function easyRange() {
    const most = narrow() ? 60 : EASY;
    if (events.length <= most) return "";
    const list = useful();
    return list.find((k) => countIn(k) <= most) || list.at(-1) || "";
  }

  /* 站太多时按目录合并,直到放得下。返回 { rows, row(st) }。
     1. 一个目录里直接有 8 个以上文件、几乎每个只碰过一次(批量生成),总是合成一站。
     2. 还放不下,从最深的目录开始,先合并“省得最多、改得最少”的。
     3. 目录都合完还放不下,留下最近改过的,其余并成一站。 */
  function stations(list, budget, small) {
    const files = new Map();
    for (const e of list) {
      if (e.mark) continue;
      const f = files.get(e.st) || { n: 0, last: 0, open: false };
      f.n += 1;
      f.last = e.seq;
      f.open ||= Boolean(e.conflict_open);
      files.set(e.st, f);
    }
    const dirs = new Map(); // "src/api/" → 它下面现在有几站
    const parent = (k) => k.slice(0, k.slice(0, -1).lastIndexOf("/") + 1);
    for (const [path, f] of files) {
      let direct = true;
      for (let d = parent(path); d; d = parent(d)) {
        const x = dirs.get(d) || { rows: 0, n: 0, direct: 0, once: 0, kids: 0, open: false };
        if (!x.rows && parent(d)) x.fresh = true;
        x.rows += 1;
        x.n += f.n;
        x.open ||= f.open;
        if (direct) {
          x.direct += 1;
          x.once += f.n;
        }
        direct = false;
        dirs.set(d, x);
      }
    }
    for (const d of dirs.keys()) if (dirs.has(parent(d))) dirs.get(parent(d)).kids += 1;
    let count = files.size;
    const closed = new Set();
    const close = (d) => {
      const x = dirs.get(d);
      const saved = x.rows - 1;
      for (const k of [...dirs.keys()]) if (k !== d && k.startsWith(d)) dirs.delete(k);
      dirs.delete(d);
      closed.add(d);
      count -= saved;
      for (let p = parent(d); p; p = parent(p)) if (dirs.has(p)) dirs.get(p).rows -= saved;
      if (dirs.has(parent(d))) dirs.get(parent(d)).kids -= 1;
    };
    const free = (d) => dirs.has(d) && d !== look.dir && !look.dir.startsWith(d);
    for (const d of [...dirs.keys()]) {
      const x = dirs.get(d);
      if (x && free(d) && !x.open && x.direct >= 8 && x.once / x.direct < 1.8) close(d);
    }
    if (small) for (const d of [...dirs.keys()].sort((a, b) => b.length - a.length)) if (free(d) && dirs.get(d).direct > 1) close(d);
    while (count > budget) {
      let best = null;
      let low = Infinity;
      for (const [d, x] of dirs) {
        if (x.kids || x.rows < 2 || !free(d)) continue;
        const cost = (x.n / (x.rows - 1)) * (x.open ? 8 : 1);
        if (cost < low) [best, low] = [d, cost];
      }
      if (!best) {
        // 只有一站的目录挡住了上层:让上层可以合并
        const stuck = [...dirs].find(([d, x]) => !x.kids && x.rows < 2 && free(d));
        if (!stuck) break;
        dirs.delete(stuck[0]);
        if (dirs.has(parent(stuck[0]))) dirs.get(parent(stuck[0])).kids -= 1;
        continue;
      }
      close(best);
    }
    const keyOf = new Map();
    const rows = new Map();
    for (const [path, f] of files) {
      let key = path;
      for (let d = parent(path); d; d = parent(d)) if (closed.has(d)) key = d;
      keyOf.set(path, key);
      const r = rows.get(key) || { key, files: 0, n: 0, last: 0, open: false };
      r.files += 1;
      r.n += f.n;
      r.last = Math.max(r.last, f.last);
      r.open ||= f.open;
      rows.set(key, r);
    }
    let out = [...rows.values()];
    if (out.length > budget) {
      const rest = [...out].sort((a, b) => b.open - a.open || b.last - a.last).slice(budget - 1);
      const gone = new Set(rest.map((r) => r.key));
      out = out.filter((r) => !gone.has(r.key));
      out.push({ key: "", files: rest.reduce((n, r) => n + r.files, 0), n: 0, last: 0 });
      for (const [p, k] of keyOf) if (gone.has(k)) keyOf.set(p, "");
    }
    // 按目录排,根目录的文件在后,“其余”在最后
    const home = (k) => fmt.dir(k.replace(/\/$/, ""));
    const order = (r) => (r.key === "" ? "2" : home(r.key) || r.key.endsWith("/") ? `0${r.key.endsWith("/") ? r.key : `${home(r.key)}/`}` : "1");
    out.sort((a, b) => (order(a) < order(b) ? -1 : order(a) > order(b) ? 1 : a.key < b.key ? -1 : 1));
    out.forEach((r, i) => {
      r.i = i;
      r.home = r.key ? home(r.key) : "";
      r.name = r.key ? fmt.base(r.key.replace(/\/$/, "")) + (r.key.endsWith("/") ? "/" : "") : `其余 ${r.files} 个文件`;
    });
    const at = new Map(out.map((r) => [r.key, r]));
    return { rows: out, row: (st) => at.get(keyOf.get(st)) };
  }

  /* ================= 画图 ================= */

  function glyph(op, x, y, r) {
    if (op === "Unlink" || op === "Rmdir") return `<path class="dot" d="M${x - r} ${y - r}l${2 * r} ${2 * r}M${x + r} ${y - r}l${-2 * r} ${2 * r}"/>`;
    if (op === "Rename") return `<path class="dot new" d="M${x} ${y - r - 1.4}l${r + 1.4} ${r + 1.4}l${-r - 1.4} ${r + 1.4}l${-r - 1.4} ${-r - 1.4}z"/>`;
    if (op === "Chmod") return `<rect class="dot new" x="${x - r + 0.4}" y="${y - r + 0.4}" width="${2 * r - 0.8}" height="${2 * r - 0.8}"/>`;
    const isNew = op === "Create" || op === "Mkdir" || op === "Symlink";
    return `<circle class="dot${isNew ? " new" : ""}" cx="${x}" cy="${y}" r="${r}"/>`;
  }
  // 停站到出发的转角用小圆弧
  function bend(x0, y0, xb, x1, y1) {
    const l = Math.hypot(x1 - xb, y1 - y0) || 1;
    const k = Math.min(6, l / 2, Math.max(0, xb - x0));
    const f = (v) => v.toFixed(1);
    return `M${f(x0)} ${f(y0)}H${f(xb - k)}Q${f(xb)} ${f(y0)} ${f(xb + ((x1 - xb) / l) * k)} ${f(y0 + ((y1 - y0) / l) * k)}L${f(x1)} ${f(y1)}`;
  }

  const paint = () => {
    toolbar();
    draw();
    density();
  };
  function drawSoon() {
    if (drawTimer || !events.length) return;
    drawTimer = requestAnimationFrame(() => {
      drawTimer = 0;
      if (events.length && state.view === "timeline") {
        draw();
        density();
      }
    });
  }

  function draw() {
    const box = $("tl-plot");
    const W = box.clientWidth;
    const H = box.clientHeight;
    if (!W || !H || !events.length) return;
    const small = W < 600;
    const mid = W < 900;
    const all = shown();
    const { a, b } = windowOf();
    const seen = all.filter((e) => e.t >= a && e.t <= b);
    const budget = small ? 12 : Math.max(4, Math.floor((H - TOP - BOT) / ROW));
    const plan = stations(seen, budget, small && !look.dir);
    const names = plan.rows.reduce((w, r) => Math.max(w, wide(cut(r.name, small ? 13 : 24))), 0);
    const homes = mid ? 0 : plan.rows.reduce((w, r) => Math.max(w, wide(cut(r.home, 16))), 0);
    const L = small ? 92 : Math.max(120, names + homes + (homes ? 40 : 16));
    const mine = runsOf(all);
    const R = small ? 28 : mid ? 104 : Math.min(176, 28 + mine.filter((r) => r.here).reduce((w, r) => Math.max(w, wide(cut(r.s, 22))), 72));
    const axis = timeAxis.scale(seen.map((e) => e.t), a, b, L, W - R);
    const X = (t) => axis.x(Math.max(a - 1, Math.min(b + 1, t)));
    const n = Math.max(1, plan.rows.length);
    const gap = Math.min(64, (H - TOP - BOT) / n);
    const y0 = TOP + (H - TOP - BOT - gap * n) / 2;
    const Y = (st) => {
      const r = plan.row(st);
      return r ? y0 + gap * (r.i + 0.5) : null;
    };
    const f = (v) => v.toFixed(1);
    let g = "";

    /* 格线和时刻 */
    const grid = timeAxis.ticks(axis, small ? 84 : 150);
    for (let level = 0; level < 3; level += 1) {
      const d = grid.lines.filter((l) => l.level === level).map((l) => `M${f(l.x)} ${TOP}V${H - BOT}`).join("");
      if (d) g += `<path d="${d}" stroke="var(${level ? "--rule2" : "--rule"})" stroke-width="${[0.6, 0.8, 1.6][level]}"/>`;
    }
    for (const l of grid.labels) {
      if (l.x > L - 10) g += `<text class="${l.strong ? "" : "m"}" x="${f(l.x)}" y="13" text-anchor="middle"${l.strong ? ' font-weight="600"' : ""}>${esc(l.text)}</text>`;
    }

    /* 站 */
    let home = null;
    plan.rows.forEach((r) => {
      const y = y0 + gap * (r.i + 0.5);
      const first = r.home !== home;
      home = r.home;
      if (first && r.i) g += `<path d="M0 ${f(y - gap / 2)}H${W - R}" stroke="var(--rule2)" stroke-width=".8"/>`;
      const text = cut(r.name, small ? 13 : 24);
      const about = r.key.endsWith("/") ? `${r.key}，${r.files} 个文件` : r.key || r.name;
      const go = r.key.endsWith("/") && r.key !== look.dir;
      g += `<g class="tl-row${go ? " tl-open" : ""}" data-row="${esc(r.key)}"${go ? ` data-dir="${esc(r.key)}"` : ""}><title>${esc(about)}</title>`;
      if (go) g += `<rect x="${L - 14 - wide(text) - 4}" y="${f(y - Math.min(gap, 22) / 2)}" width="${wide(text) + 10}" height="${f(Math.min(gap, 22))}" rx="3"/>`;
      g += `<path class="tl-rail" d="M${L} ${f(y)}H${W - R}"/>`;
      if (first && r.home && !mid) g += `<text class="m" x="0" y="${f(y + 4.5)}">${esc(cut(r.home, 16))}</text>`;
      g += `<text class="tl-name" x="${L - 12}" y="${f(y + 4.5)}" text-anchor="end">${esc(text)}</text></g>`;
    });

    g += `<g clip-path="url(#tl-clip)">`;
    for (const p of axis.breaks) {
      g += `<rect x="${f(p.x0 + 6)}" y="${TOP}" width="${f(Math.max(2, p.x1 - p.x0 - 12))}" height="${H - TOP - BOT}" class="tl-idle"/>`;
      if (p.x1 - p.x0 > 44) g += `<text class="halo m" x="${f((p.x0 + p.x1) / 2)}" y="${H - BOT + 14}" text-anchor="middle">${timeAxis.span(p.t1 - p.t0)}</text>`;
    }

    /* 地标:检查点、恢复、分出、合并。文字分两行放,放不下就只留线,悬停可看 */
    const taken = [[], []];
    const label = (x, s, prefer = 0) => {
      const w = wide(s) + 10;
      const left = x + w > W - R + 20; // 右边写不下就写到线的左边
      const from = left ? x - w : x;
      for (const row of prefer ? [1, 0] : [0, 1]) {
        if (taken[row].some(([p, q]) => from < q && from + w > p)) continue;
        taken[row].push([from, from + w]);
        return `<text class="halo m" x="${f(left ? x - 5 : x + 5)}" y="${row ? 42 : 28}"${left ? ' text-anchor="end"' : ""}>${esc(s)}</text>`;
      }
      return "";
    };
    const marks = seen.filter((e) => e.mark);
    const many = marks.filter((e) => e.op === "Checkpoint").length > 24;
    const later = [];
    for (const e of marks) {
      const x = X(e.t);
      const here = e.branch_id === state.branch;
      if (e.op === "Checkpoint") {
        if (!here && mid) continue;
        g += `<path data-pt="${e.seq}" d="M${f(x)} ${here ? 18 : 22}V${here && !many ? H - BOT : 34}" stroke="var(--ink)" stroke-width="${here ? 1.4 : 1}"${here ? "" : ' stroke-dasharray="3 2"'}/>`;
        g += label(x, cut(e.checkpoint?.name || "检查点", 22));
      } else if (e.restore) {
        const to = bySeq.get(e.restore.target_seq)?.t ?? events.filter((q) => q.seq <= e.restore.target_seq).at(-1)?.t ?? a - 1;
        const x0 = X(to);
        g += `<path data-pt="${e.seq}" d="M${f(x)} ${H - BOT}V38H${f(x0 + 6)}" fill="none" stroke="var(--ink)" stroke-width="1.4" stroke-dasharray="2 3"${here ? "" : ' opacity=".5"'}/><path d="M${f(x0 + 1)} 38l7 -4v8z" fill="var(--ink)"/>`;
        taken[1].push([x0, x]);
        if (!mid) g += label(x, "恢复", 1);
      } else if (e.op === "Merge") {
        later.push(e);
      } else if (e.op === "Fork") {
        if (mid) continue;
        g += `<path data-pt="${e.seq}" d="M${f(x)} 18v14" stroke="var(--ink)" stroke-width="1.4"/>${label(x, `分出 ${cut(e.branch_id, 22)}`)}`;
      } else {
        g += `<path data-pt="${e.seq}" d="M${f(x)} 18v14" stroke="var(--mute)" stroke-width="1.4"/>${label(x, OPS[e.op] || e.op)}`;
      }
    }

    /* 列车:在站停留,临到下一站才出发。实线是当前分支,虚线是别的分支,点线是已被撤销 */
    const drawnEvents = [];
    runs = mine;
    let plain = 0;
    for (const r of runs) {
      r.stops = [];
      for (const e of r.v) {
        if (e.t < a || e.t > b) continue;
        const y = Y(e.st);
        if (y !== null) r.stops.push({ e, x: X(e.t), y: y + r.off });
      }
      plain += r.stops.length;
    }
    const dense = plain > DENSE;
    const tails = new Set(runs.filter((r) => r.here && r.stops.length).sort((p, q) => q.last - p.last).slice(0, 6));
    const texts = [];
    const free = (x, y, w) => x > L && x + w < W - R + 8 && !texts.some((t) => x < t.x + t.w && x + w > t.x && Math.abs(y - t.y) < 15) && texts.push({ x, y, w });
    // 已合并的分支:从最后一站接到合并的时刻
    for (const e of later) {
      const from = runs.filter((r) => !r.here && r.b === e.merge?.source_branch && r.stops.some((s) => s.e.t <= e.t)).sort((p, q) => p.last - q.last).at(-1);
      const s = from?.stops.filter((q) => q.e.t <= e.t).at(-1);
      if (s) g += `<path class="run br ${from.who}" d="M${f(s.x)} ${f(s.y)}H${f(X(e.t))}"/>`;
    }
    for (const r of runs) {
      if (!r.stops.length) continue;
      let live = "";
      let undone = "";
      let p = null;
      for (const s of r.stops) {
        if (p) {
          const go = Math.min(s.x - p.x, 12 + Math.abs(s.y - p.y) * 0.32);
          const d = bend(p.x, p.y, s.x - go, s.x, s.y);
          if (s.e.undone || p.e.undone) undone += d;
          else live += d;
        }
        p = s;
      }
      if (tails.has(r)) live += `M${f(p.x)} ${f(p.y)}H${W - R}`;
      r.x = p.x;
      r.y = p.y;
      let dots = "";
      const bulk = ["", ""]; // 点很多时,改写和新建各并成一条路径,重画才跟得上手
      for (let i = 0; i < r.stops.length; ) {
        // 同一站上挨着的点连成一条,只在末尾画最后一次
        let j = i;
        const s = r.stops[i];
        while (j + 1 < r.stops.length && r.stops[j + 1].y === s.y && r.stops[j + 1].x - r.stops[j].x < 6 && !r.stops[j + 1].e.undone === !s.e.undone) j += 1;
        const z = r.stops[j];
        const size = z.e.undone ? 2.8 : 3.8;
        const plainOp = z.e.op === "Write" || z.e.op === "Truncate" ? 0 : z.e.op === "Create" ? 1 : -1;
        const merged = dense && !z.e.undone && plainOp >= 0;
        if (merged) {
          if (j > i) bulk[0] += `M${f(s.x)} ${f(s.y)}H${f(z.x)}`;
          bulk[plainOp] += `M${f(z.x)} ${f(z.y)}h.01`;
        } else if (j > i) dots += `<rect class="dot" x="${f(s.x - size)}" y="${f(s.y - size)}" width="${f(z.x - s.x + 2 * size)}" height="${2 * size}" rx="${size}"/>`;
        const sh = dense ? "" : `<circle class="sh" cx="${f(z.x + 0.8)}" cy="${f(z.y + 1.6)}" r="${size + 0.6}"/>`;
        const hi = dense ? "" : `<circle class="hi" cx="${f(z.x - 1.1)}" cy="${f(z.y - 1.2)}" r="${f(size * 0.32)}"/>`;
        if (!merged) dots += `<g class="pt" data-pt="${z.e.seq}">${j > i ? "" : sh}${glyph(z.e.op, +f(z.x), +f(z.y), size)}${hi}</g>`;
        for (let k = i; k <= j; k += 1) drawnEvents.push({ e: r.stops[k].e, x: r.stops[k].x, y: s.y, group: j - i + 1 });
        i = j + 1;
      }
      if (bulk[0]) dots = `<path class="bulk" d="${bulk[0]}"/>${dots}`;
      if (bulk[1]) dots = `<path class="bulk" d="${bulk[1]}"/><path class="bulk hole" d="${bulk[1]}"/>${dots}`;
      let name = "";
      if (!small && !tails.has(r) && runs.length <= 16) {
        const s = cut(r.s, 22);
        const w = wide(s) + 8;
        if (later.some((e) => e.merge?.source_branch === r.b) && free(p.x + 6, p.y - 9, w)) name = `<text class="halo" x="${f(p.x + 6)}" y="${f(p.y - 9)}">${esc(s)}</text>`;
        else if (free(p.x + 9, p.y + 4, w)) name = `<text class="halo" x="${f(p.x + 9)}" y="${f(p.y + 4.5)}">${esc(s)}</text>`;
        else if (free(r.stops[0].x + 8, r.stops[0].y - 11, w)) name = `<text class="halo" x="${f(r.stops[0].x + 8)}" y="${f(r.stops[0].y - 11)}">${esc(s)}</text>`;
      }
      g += `<g data-run="${esc(r.key)}" class="tl-run ${r.who}">${dense ? "" : `<path class="bleed" d="${live}"/>`}<path class="run${r.here ? "" : " br"}" d="${live}"/><path class="run un" d="${undone}"/>${dots}${name}</g>`;
    }
    for (const e of later) {
      const x = X(e.t);
      const ys = (mergePaths.get(e.seq) || []).map((p) => Y(p)).filter((y) => y !== null);
      g += `<path data-pt="${e.seq}" d="M${f(x)} 34V${f(ys.length ? Math.max(...ys) : H - BOT)}" stroke="var(--ink)" stroke-width="1.4"/>`;
      for (const y of new Set(ys)) g += `<circle cx="${f(x)}" cy="${f(y)}" r="6" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.4"/><circle cx="${f(x)}" cy="${f(y)}" r="2.6" fill="var(--ink)"/>`;
      if (!mid) g += label(x, "合并", 1);
    }
    // 裁决和按文件恢复不属于哪趟车,单独画一个小圈
    for (const e of seen) {
      if (e.mark || !offTrack(e)) continue;
      const y = Y(e.st);
      if (y === null) continue;
      g += `<g class="sys pt" data-pt="${e.seq}">${glyph("Create", +f(X(e.t)), +f(y), 3)}</g>`;
      drawnEvents.push({ e, x: X(e.t), y, group: 1 });
    }

    /* 相会:两趟车带着同一个旧版本到了同一站 */
    for (const e of seen) {
      if (!e.has_conflict || e.mark) continue;
      const y = Y(e.st);
      if (y === null) continue;
      const c = conflicts.get(e.seq);
      const open = c ? c.status === "Open" : Boolean(e.conflict_open);
      const first = c?.events?.prev?.seq;
      const x1 = X(e.t);
      const x0 = first ? X(bySeq.get(first)?.t ?? Number(c.events.prev.timestamp_ns) / 1e6) : x1;
      const k = open ? "var(--red)" : "var(--mute)";
      g += `<g class="tl-clash${open ? "" : " ok"}" data-pt="${e.seq}"><path class="fuse" d="M${f(x0)} ${f(y)}H${f(x1)}" stroke="${k}" stroke-width="${open ? 5 : 2}"/><circle cx="${f(x1)}" cy="${f(y)}" r="${open ? 8.5 : 6}" fill="${open ? k : "var(--paper)"}" stroke="${k}" stroke-width="2"/>${open ? `<circle cx="${f(x1)}" cy="${f(y)}" r="3.4" fill="var(--paper)"/>` : ""}<circle class="hi" cx="${f(x1 - 2.6)}" cy="${f(y - 3.4)}" r="2"/></g>`;
    }
    g += `</g>`;

    /* 右侧车次名,避开重叠 */
    if (!small) {
      let last = -99;
      for (const r of [...tails].sort((p, q) => p.y - q.y)) {
        const y = Math.max(r.y, last + 18);
        last = y;
        g += `<g data-run="${esc(r.key)}" class="tl-run ${r.who}"><path d="M${W - R} ${f(r.y)}L${W - R + 10} ${f(y)}" stroke="var(--c)" class="tail" fill="none"/><text x="${W - R + 15}" y="${f(y + 4.5)}">${esc(cut(r.s, mid ? 12 : 22))}</text></g>`;
      }
    }
    const clip = $("tl-clip-rect");
    clip.setAttribute("x", L - 9);
    clip.setAttribute("width", Math.max(0, W - L - R + 18));
    clip.setAttribute("height", H);
    $("tl-art").innerHTML = g;
    $("tl-art").classList.toggle("dense", dense);
    hot = null;
    $("tl-near").setAttribute("r", 0);
    pos = [...drawnEvents, ...marks.filter((e) => !mid || e.branch_id === state.branch).map((e) => ({ e, x: X(e.t), y: 34, group: 1 }))].sort((p, q) => p.e.seq - q.e.seq);
    geo = { axis, X, Y, L, R, W, H, a, b, plan };
    mark();
  }

  const offTrack = (e) => Boolean(e.resolution || e.restore || e.op === "Purge" || e.op === "RecoverySync" || e.op === "GitTransition");

  // 每个会话在每个分支上是一趟车
  function runsOf(list) {
    const map = new Map();
    for (const e of list) {
      if (e.mark || offTrack(e)) continue;
      const key = runKey(e);
      let r = map.get(key);
      if (!r) map.set(key, (r = { key, s: e.session_id, b: e.branch_id, who: UI.who(e.actor_id), here: e.branch_id === state.branch, v: [] }));
      r.v.push(e);
      r.last = e.seq;
    }
    const out = [...map.values()];
    // 同一站上并行的几条线错开一点
    const slot = { codex: 0, claude: -1.7, agy: 1.7, sys: 3.2 };
    for (const r of out) r.off = slot[r.who] ?? 0;
    return out;
  }

  // 选中项、突出的会话:只改类名和一个圈,不重画
  function mark() {
    if (!geo) return;
    const e = bySeq.get(sel);
    const row = e && !e.mark ? geo.plan.row(e.st)?.key : undefined;
    const on = e ? runKey(e) : "";
    for (const n of $("tl-art").querySelectorAll("[data-row]")) n.classList.toggle("cur", row !== undefined && n.dataset.row === row);
    for (const n of $("tl-art").querySelectorAll("[data-run]")) {
      n.classList.toggle("on", n.dataset.run === on);
      n.classList.toggle("dim", Boolean(look.session) && !n.dataset.run.startsWith(`${look.session}\n`));
    }
    const y = e && !e.mark ? geo.Y(e.st) : null;
    const inside = e && e.t >= geo.a && e.t <= geo.b;
    const x = e ? geo.X(e.t) : 0;
    $("tl-ring").innerHTML = inside && y !== null ? `<circle class="ring" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="13"/>` : "";
    $("tl-cur").hidden = !inside;
    if (!drag && inside) {
      $("tl-cur").style.transform = `translateX(${x}px)`;
      $("tl-grip").textContent = clock(e.t);
    }
  }

  /* ---- 图上方的工具行 ---- */
  function toolbar() {
    const list = runsOf(shown()).sort((p, q) => q.here - p.here || q.last - p.last);
    const sessions = [...new Map(list.map((r) => [r.s, r])).values()];
    const tight = narrow();
    const room = tight ? 0 : Math.max(2, Math.floor((($("tl-trains").parentElement.clientWidth || 1200) - 640) / 128));
    let front = sessions.slice(0, sessions.length <= room + 1 && !tight ? sessions.length : room);
    const now = sessions.find((r) => r.s === look.session);
    if (now && !tight && !front.includes(now)) front = [...front.slice(0, -1), now];
    const rest = sessions.filter((r) => !front.includes(r));
    const icon = (r) => `<svg viewBox="0 0 24 8" aria-hidden="true"><path class="run${r.here ? "" : " br"}" d="M0 4H24"/></svg>`;
    const line = (r) => `<button type="button" data-train="${esc(r.s)}" class="tl-train ${r.who}" aria-pressed="${look.session === r.s}" title="${esc(r.s)}">${icon(r)}${esc(cut(r.s, 20))}</button>`;
    const open = $("tl-rest")?.open;
    $("tl-trains").innerHTML =
      front.map(line).join("") +
      (rest.length ? `<details class="menu" id="tl-rest"${open ? " open" : ""}><summary>${tight ? (now ? esc(cut(now.s, 10)) : `${rest.length} 个会话`) : `另外 ${rest.length} 个会话`}</summary><div class="menu-panel">${rest.map(line).join("")}</div></details>` : "");

    // 全程,加上最合适的一档和它相邻的两档
    const fit = useful();
    const best = Math.max(0, fit.indexOf(look.range || easyRange()));
    const offer = fit.slice(Math.max(0, best - 1), Math.max(0, best - 1) + (tight ? 2 : 3)).filter((k, i) => i < 2 || events.length > EASY);
    const range = $("tl-range");
    range.hidden = !offer.length && !look.win;
    const pressed = look.win ? "" : look.range || "all";
    range.innerHTML = [["all", "全程"], ...offer.map((k) => [k, `${tight ? "" : "最近 "}${RANGES[k][1]}`])]
      .map(([k, text]) => `<button type="button" data-value="${k}" aria-pressed="${k === pressed}">${text}</button>`)
      .join("");
    const count = [look.actor, look.op, look.path, !look.others].filter(Boolean).length;
    $("tl-filter-count").textContent = count ? String(count) : "";
    const chip = $("tl-dir");
    chip.hidden = !look.dir;
    chip.innerHTML = look.dir ? `<span>只看 ${esc(cut(look.dir, 28))}</span><span aria-hidden="true">×</span>` : "";
    chip.setAttribute("aria-label", `只看 ${look.dir}，点击看全部`);
  }

  /* ---- 整段历史的密度:历史没有全部画在图上时才出现 ---- */
  function density() {
    const box = $("tl-density");
    const partial = Boolean(older) || !atHead;
    box.hidden = !partial || !summary?.buckets?.length;
    if (box.hidden) return;
    $("btn-tl-load-more").disabled = !older;
    $("tl-latest").hidden = atHead;
    const bar = $("tl-density-bar");
    const W = bar.clientWidth;
    if (!W) return;
    const t0 = Number(summary.from_ns);
    const t1 = Number(summary.to_ns);
    const X = (ns) => ((ns - t0) / (t1 - t0 || 1)) * W;
    const top = Math.max(...summary.buckets.map((q) => q.events));
    const w = Math.max(1.5, (Number(summary.bucket_ns) / (t1 - t0 || 1)) * W - 1);
    // 高度用平方根,忙的时段不会把闲的压没
    const d = summary.buckets.map((q) => {
      const h = Math.max(2, Math.sqrt(q.events / top) * 20);
      return `M${X(Number(q.start_ns)).toFixed(1)} 22v${-h.toFixed(1)}h${w.toFixed(1)}v${h.toFixed(1)}z`;
    });
    const from = Math.max(0, X(events[0].t * 1e6));
    const to = Math.min(W, X(events.at(-1).t * 1e6));
    const wide2 = Math.max(6, to - from);
    const left = Math.min(from, W - wide2);
    bar.innerHTML = `<svg viewBox="0 0 ${W} 24" aria-hidden="true"><path d="${d.join("")}" class="tl-bars"/><rect x="${left.toFixed(1)}" y="1" width="${wide2.toFixed(1)}" height="22" rx="2" class="tl-lens"/></svg>`;
    bar.setAttribute("aria-valuemin", "1");
    bar.setAttribute("aria-valuemax", String(summary.buckets.length));
    const at = summary.buckets.findLastIndex((q) => q.first_seq <= events.at(-1).seq) + 1;
    bar.setAttribute("aria-valuenow", String(Math.max(1, at)));
    bar.setAttribute("aria-valuetext", `${when(events[0].t)} 到 ${when(events.at(-1).t)}`);
    $("tl-density-note").textContent = `图上是其中 ${events.length} 次改动，${when(events[0].t)} 起${summary.older_events_exist ? "；密度只统计最近 2 万次" : ""}`;
  }

  async function jumpTo(bucket) {
    if (!bucket) return;
    const turn = listGate.next();
    chartRegion.loading();
    try {
      const page = await fetchBack(bucket.last_seq + 1, turn);
      if (!turn.current) return;
      if (!page.list.length) {
        chartRegion.ready();
        return UI.toast("这一段没有符合筛选条件的改动。");
      }
      setEvents(page.list);
      older = page.older;
      atHead = page.list.at(-1).seq >= head;
      look.win = null;
      look.range = "";
      chartRegion.ready();
      paint();
      pick(latestPick());
      loadMerges(turn);
    } catch (err) {
      if (turn.current) chartRegion.error("改动历史", err, () => jumpTo(bucket));
    }
  }

  /* ================= 选中一次改动 ================= */

  const title = (e) =>
    e.op === "Checkpoint" ? `检查点 ${e.checkpoint?.name || ""}`
      : e.restore ? `恢复到 ${e.restore.target_rev}`
        : e.merge ? `合并 ${e.merge.source_branch}`
          : e.op === "Fork" ? `分出 ${e.branch_id}`
            : OPS[e.op] || e.op;
  const person = (e) => (e.resolution ? "用户" : e.session_id);
  const verb = (e) => (e.resolution ? "裁决了冲突" : e.restore ? "恢复了它" : `${OPS[e.op] || e.op}了它`);
  const brief = (e) => (e.mark ? title(e) : `${person(e)} ${e.resolution ? "裁决" : OPS[e.op] || e.op} ${fmt.base(e.path)}`);

  /* quiet:不改地址(刚打开时的默认选中)。拖动时差异和地址等停下来再更新。 */
  function pick(seq, { quiet = false } = {}) {
    const e = bySeq.get(seq);
    if (!e) return;
    if (seq !== sel) {
      if (seq !== culprit) culprit = null;
      look.file = quiet ? look.file : "";
    }
    sel = seq;
    shownWork = null;
    if (geo && (e.t < geo.a || e.t > geo.b)) {
      // 走出了画面:把时间窗移过去
      const half = (geo.b - geo.a) / 2;
      look.win = look.range || look.win ? [e.t - half, e.t + half] : null;
      paint();
    }
    mark();
    facts();
    clearTimeout(settleTimer);
    const cached = diffs.has(diffKey());
    settleTimer = setTimeout(() => settle(quiet), drag ? 120 : cached || quiet ? 0 : 60);
  }

  function settle(quiet) {
    const e = bySeq.get(sel);
    if (!e) return;
    if (!quiet) syncUrl();
    $("tl-say").textContent = `${when(e.t)}，${brief(e)}${e.mark ? "" : `，${e.path}`}${isOpen(e) ? "，有待裁决的冲突" : ""}`;
    showDiff();
  }

  const isOpen = (e) => (conflicts.get(e.seq) ? conflicts.get(e.seq).status === "Open" : Boolean(e.conflict_open));

  function syncUrl() {
    if (state.view !== "timeline") return;
    UI.setParams({
      seq: sel, culprit: culprit ? 1 : null, session: look.session, actor: look.actor, op: look.op, path: look.path, in: look.dir,
      others: look.others ? null : 0, range: look.win || look.range === easyRange() ? null : look.range || "all", vs: look.vs, file: look.file,
    });
  }

  // 同一会话在同一目录里一口气改的一串
  function batchOf(e) {
    if (e.mark || offTrack(e)) return [];
    const list = events.filter((q) => !q.mark && !offTrack(q) && runKey(q) === runKey(e));
    const i = list.indexOf(e);
    const home = fmt.dir(e.path);
    const near = (p, q) => Math.abs(p.t - q.t) <= 15000 && fmt.dir(q.path) === home;
    let from = i;
    let to = i;
    while (from > 0 && near(list[from], list[from - 1])) from -= 1;
    while (to + 1 < list.length && near(list[to], list[to + 1])) to += 1;
    return to - from >= 3 ? list.slice(from, to + 1) : [];
  }

  const row = (e, text, right) =>
    `<li><button type="button" class="pick" data-seq="${e.seq}"${e.seq === sel ? ' aria-current="true"' : ""}><span>${hm(e.t)}</span><span>${esc(text)}</span><span>${right}</span></button></li>`;

  function facts() {
    const e = bySeq.get(sel);
    if (!e) return;
    const box = $("tl-facts");
    const focus = box.contains(document.activeElement) ? document.activeElement.closest("[data-seq],[data-file]") : null;
    const back = focus && (focus.dataset.seq ? `[data-seq="${focus.dataset.seq}"]` : `[data-file="${CSS.escape(focus.dataset.file)}"]`);
    const moved = box.dataset.seq !== String(sel);
    const c = conflicts.get(e.seq);
    const dead = culprits.get(e.seq) || [];
    const home = e.mark ? "" : fmt.dir(e.path);
    // 图上把整个目录画成了一站:在这里也能展开它,不必用鼠标
    const folded = e.mark ? "" : geo?.plan.row(e.st)?.key || "";
    const open = folded.endsWith("/") && folded !== look.dir ? ` <button type="button" class="link" data-only="${esc(folded)}">展开 ${esc(cut(folded, 24))}</button>` : "";
    let h = home ? `<p class="d">${esc(home)}/${open}</p>` : "";
    h += `<h2>${esc(e.mark ? title(e) : fmt.base(e.path))}</h2>`;
    h += `<p class="line">${e.mark ? `${when(e.t)}，分支 ${esc(e.branch_id)}` : `<b>${esc(person(e))}</b> 在 ${when(e.t)} ${verb(e)}${e.branch_id === state.branch ? "" : `，分支 ${esc(e.branch_id)}`}`} <span class="d tl-seq">#${e.seq}</span></p>`;
    if (e.op === "Rename") h += `<p class="line d">原来叫 ${esc(e.rel_path)}</p>`;
    if (e.trust_level && e.trust_level !== "L3" && !e.mark) h += `<p class="line d">归因等级 ${esc(e.trust_level)}，不能完全确定是谁改的。</p>`;
    if (e.undone) h += `<p class="line d">这次改动已在 ${bySeq.get(e.undone) ? when(bySeq.get(e.undone).t) : "后来"} 被恢复撤销。</p>`;
    if (e.has_conflict && isOpen(e)) {
      const prev = c?.events?.prev;
      const ago = prev ? `${esc(prev.session_id)} 在 ${timeAxis.span(e.t - Number(prev.timestamp_ns) / 1e6)}前刚写过这个文件，` : "另一个会话刚写过这个文件，";
      h += `<div class="note"><p>${ago}两边都没看到对方的改动。</p>${e.branch_id === state.branch ? `<button type="button" class="link need" data-go-conflict="${esc(e.conflict_id || c?.conflict_id || "")}">去裁决</button>` : ""}</div>`;
    } else if (e.has_conflict) {
      const kept = { Prev: c?.prev_session, Curr: c?.curr_session }[c?.resolved_strategy];
      h += `<p class="line d">这里发生过冲突，${kept ? `已采用 ${esc(kept)} 的版本。` : c?.resolved_strategy === "Base" ? "已退回两边的共同起点。" : "已经裁决。"}</p>`;
    }
    if (dead.length) h += `<div class="tl-dead${culprit === sel ? " tl-culprit" : ""}"><p>因此过期的结论</p>${dead.map((x) => `<p class="tl-claim">${esc(x.summary)}</p>`).join("")}<button type="button" class="link" data-go-claims>去看结论</button></div>`;
    h += versus(e);
    if (e.mark) h += `<div id="tl-files"></div>`;
    else {
      const same = events.filter((q) => !q.mark && q.st === e.st && q.op !== "Mkdir");
      const batch = batchOf(e);
      const LIMIT = 60;
      if (same.length > 1 || older) {
        const list = [...same].reverse();
        const from = Math.max(0, Math.min(list.findIndex((q) => q.seq === sel) - 20, list.length - LIMIT));
        const part = list.slice(from, from + LIMIT);
        h += `<h3 class="sr-only">这个文件的改动</h3><ul class="tl-stops">${part.map((q) => row(q, q.resolution ? "裁决" : q.session_id, isOpen(q) && q.seq !== sel ? '<span class="tl-x">冲突</span>' : OPS[q.op] || q.op)).join("")}</ul>`;
        if (list.length > part.length) h += `<p class="d small">共 ${list.length} 次，这里列出附近的 ${part.length} 次。</p>`;
        if (older) h += `<button type="button" class="link" data-older>找这个文件更早的改动</button><ul class="tl-stops" id="tl-older"></ul>`;
      }
      if (batch.length) {
        const n = new Set(batch.map((q) => q.st)).size;
        h += `<details class="tl-batch"${same.length > 1 ? "" : " open"}><summary>${when(batch[0].t)} 起一口气改了 ${batch.length} 次，${n} 个文件</summary><ul class="tl-stops">${batch.slice(0, LIMIT).map((q) => row(q, fmt.base(q.path), OPS[q.op] || q.op)).join("")}</ul>${batch.length > LIMIT ? `<p class="d small">还有 ${batch.length - LIMIT} 次没有列出。</p>` : ""}</details>`;
      }
    }
    h += `<div id="tl-proof"></div>`;
    box.innerHTML = h;
    box.dataset.seq = String(sel);
    if (moved) box.scrollTop = 0;
    if (back) box.querySelector(back)?.focus({ preventScroll: true });
    const old = look.vs === "@work" ? shownWork : diffs.get(diffKey());
    if (old) moreFacts(e, old);
  }

  // “和……比较”:起点可以是检查点、这个文件以前的版本,或现在的内容
  function versus(e) {
    const opts = [];
    const add = (v, text) => opts.push(`<option value="${esc(v)}"${look.vs === v ? " selected" : ""}>${esc(text)}</option>`);
    add("", "改动之前");
    add("@work", "现在的内容");
    const cps = checkpoints || events.filter((q) => q.op === "Checkpoint" && q.branch_id === state.branch).map((q) => ({ name: q.checkpoint?.name, seq: q.seq }));
    let h = opts.join("");
    const group = (label, list) => (list.length ? `<optgroup label="${label}">${list.join("")}</optgroup>` : "");
    const one = (v, text) => `<option value="${esc(v)}"${look.vs === v ? " selected" : ""}>${esc(text)}</option>`;
    h += group("检查点", [...cps].reverse().slice(0, 100).map((q) => one(`@cp:${q.name}`, q.name)));
    const past = e.mark ? [] : events.filter((q) => q.st === e.st && !q.mark && q.branch_id === e.branch_id && q.seq !== e.seq).reverse().slice(0, 50);
    h += group("这个文件的其他版本", past.map((q) => one(`@seq:${q.seq}`, `${when(q.t)} ${person(q)} #${q.seq}`)));
    if (look.vs && !h.includes(" selected>")) h += one(look.vs, look.vs.replace(/^@(cp|seq):/, (_m, k) => (k === "cp" ? "" : "#")));
    return `<div class="tl-vs"><label for="tl-vs">比较的起点</label><select id="tl-vs" class="field">${h}</select></div>`;
  }

  /* ================= 差异 ================= */

  const plainPath = (e) => (e.mark ? look.file : look.vs ? look.file || e.path : "");
  function diffKey() {
    const e = bySeq.get(sel);
    return e ? `${state.branch}|${sel}|${look.vs}|${plainPath(e)}` : "";
  }
  const getDiff = (params) => api(query("/api/diff", { branch: state.branch, ...params }), { timeoutMs: 20000 });

  // 两个版本谁早谁做左边
  function sides(e) {
    const mine = `${e.branch_id === state.branch ? "" : e.branch_id}@seq:${e.seq}`;
    const cp = look.vs.startsWith("@cp:") ? (checkpoints || []).find((q) => q.name === look.vs.slice(4))?.seq ?? events.find((q) => q.checkpoint?.name === look.vs.slice(4))?.seq : null;
    const other = look.vs === "@work" ? Infinity : cp ?? Number(look.vs.replace("@seq:", ""));
    const base = look.vs.startsWith("@seq:") && e.branch_id !== state.branch ? `${e.branch_id}${look.vs}` : look.vs;
    const name = look.vs === "@work" ? "现在的内容" : look.vs.startsWith("@cp:") ? `检查点 ${look.vs.slice(4)}` : bySeq.get(other) ? `${when(bySeq.get(other).t)} 的版本` : `#${other} 的版本`;
    const self = `${when(e.t)} 的版本`;
    return other > e.seq ? { from: mine, to: base, left: self, right: name } : { from: base, to: mine, left: name, right: self };
  }

  async function showDiff() {
    const e = bySeq.get(sel);
    if (!e) return;
    const key = diffKey();
    const turn = diffGate.next();
    const pane = $("tl-diff");
    // 工作目录即使没有新历史也可能变化。每次打开比较都重新读取，历史版本仍可复用。
    shownWork = null;
    let data = diffs.get(key);
    if (!data) {
      diffRegion.loading("正在读取改动内容…");
      const slow = setTimeout(() => pane.classList.add("tl-wait"), 200);
      try {
        const path = plainPath(e);
        if (look.vs) {
          const s = sides(e);
          data = { ...(await getDiff({ from: s.from, to: s.to, path })), sides: s };
          if (!look.file && !e.mark && data.changed_files.length && !data.changed_files.includes(path)) data.same = true;
        } else {
          data = await getDiff({ seq: e.seq, path });
          // 恢复和合并的第一项常常是目录本身,默认打开里面的第一个文件
          const [first, second] = data.restore_deltas || [];
          if (!path && second?.startsWith(`${first}/`)) data = await getDiff({ seq: e.seq, path: second });
        }
      } catch (err) {
        if (!turn.current) return;
        pane.innerHTML = "";
        diffRegion.reset(); // 上一次的差异不是这次的旧内容,不能留着
        diffRegion.error("改动内容", err, showDiff);
        return;
      } finally {
        clearTimeout(slow);
        if (turn.current) pane.classList.remove("tl-wait");
      }
      if (!turn.current || key !== diffKey()) return;
      if (look.vs === "@work") shownWork = data;
      else {
        diffs.set(key, data);
        if (diffs.size > 40) diffs.delete(diffs.keys().next().value);
      }
    }
    diffRegion.ready();
    pane.innerHTML = diffHtml(e, data);
    pane.scrollTop = 0;
    pane.scrollLeft = 0;
    if ($("tl-facts").dataset.seq === String(sel)) moreFacts(e, data);
  }

  const say = (text) => `<p class="tl-only">${text}</p>`;
  function diffHtml(e, d) {
    if (look.vs) {
      const head = `<div class="tl-cmp"><b>${esc(d.same ? e.path : d.selected_path || "")}</b><button type="button" class="btn sm" data-end-vs>结束比较</button></div>`;
      if (!d.changed_files.length) return head + say("两个版本完全相同。");
      if (d.same) return head + say(`${esc(fmt.base(e.path))} 在两个版本里一样。左边列出了其他有变化的文件。`);
      return head + UI.diff.html(d, d.sides);
    }
    if (e.op === "Checkpoint") return say(d.attribution?.audit_reason ? `备注：${esc(d.attribution.audit_reason)}` : "检查点记下了这一刻的全部文件，没有改动内容。");
    if (e.op === "Fork") return say(`从 ${esc(e.fork?.parent_branch || "上级分支")} 分出 ${esc(e.branch_id)}，文件内容没有变。`);
    if (e.mark && !(d.restore_deltas || []).length) return say(e.restore ? "恢复前后的文件相同，没有文件被改动。" : "这一步没有改动文件内容。");
    // 改名、改权限、二进制、空文件这些情况由差异组件说明
    return (e.mark ? `<div class="tl-cmp"><b>${esc(d.selected_path)}</b></div>` : "") + UI.diff.html(d, { left: "改动前", right: "改动后" });
  }

  // 差异读到以后才知道的:行数、涉及哪些文件、凭据
  function moreFacts(e, d) {
    const box = $("tl-files");
    const files = look.vs ? d.files.map((q) => [q.rel_path, CHANGES[q.change] || q.change, q.change === "Deleted"]) : (d.restore_deltas || []).map((p) => [p, "", false]);
    const listed = (label) => {
      const at = files.findIndex(([p]) => p === d.selected_path);
      const from = Math.max(0, Math.min(at - 50, files.length - 200));
      const part = files.slice(from, from + 200);
      return `<h3>${label}</h3><ul class="tl-stops tl-list">${part.map(([p, what, cutOff]) => `<li><button type="button" class="pick" data-file="${esc(p)}"${p === d.selected_path && !d.same ? ' aria-current="true"' : ""}>${what ? `<span class="tl-do${cutOff ? " cut" : ""}">${what}</span>` : ""}<span>${esc(p)}</span></button></li>`).join("")}</ul>${files.length > part.length ? `<p class="d small">共 ${files.length} 个，这里列出 ${part.length} 个。</p>` : ""}`;
    };
    if (look.vs) {
      const html = files.length ? listed(`两个版本有 ${files.length} 个文件不同`) : "";
      if (box) box.innerHTML = html;
      else {
        $("tl-facts").querySelectorAll(".tl-stops,.tl-batch,[data-older]").forEach((n) => n.remove());
        $("tl-proof").insertAdjacentHTML("beforebegin", `<div id="tl-files">${html}</div>`);
      }
    } else if (box) box.innerHTML = files.length ? listed(`影响 ${files.length} 项`) : "";
    const a = d.attribution;
    if (!a) return;
    const n = (d.added_lines || 0) + (d.modified_lines || 0);
    const m = (d.deleted_lines || 0) + (d.modified_lines || 0);
    const facts = [
      ["改动行数", n || m ? `加 ${n} 行，减 ${m} 行` : ""],
      ["操作者", a.actor_id],
      ["程序", a.tool_name && `${a.tool_name}，进程 ${a.pid}，上级 ${a.ppid}`],
      ["归因", a.trust_label_zh || a.trust_level],
      ["依据", a.evidence_label_zh || a.evidence],
      ["合并写入", a.coalesced_count > 1 ? `${a.coalesced_count} 次写入合成一次` : ""],
      ["备注", e.op === "Checkpoint" ? "" : a.audit_reason],
      ["内容摘要", d.after_meta?.hash || d.before_meta?.hash ? `${fmt.hash(d.before_meta?.hash)} → ${fmt.hash(d.after_meta?.hash)}` : ""],
    ];
    const open = UI.store.get("timeline-proof") === "1";
    $("tl-proof").innerHTML = `<details${open ? " open" : ""}><summary>记录详情</summary><dl>${facts.filter(([, v]) => v).map(([k, v]) => `<dt>${k}</dt><dd>${esc(v)}</dd>`).join("")}</dl></details>`;
  }

  // 图上没有的更早版本,按文件单独去找
  async function olderOfFile(button) {
    const e = bySeq.get(sel);
    button.setAttribute("aria-busy", "true");
    try {
      const before = Number(button.dataset.before) || events[0].seq;
      const data = await api(query("/api/timeline", { branch: scope(), file: e.path, before_seq: before, limit: 50 }), { timeoutMs: 15000 });
      if (sel !== e.seq || !button.isConnected) return;
      const list = (data.events || []).map(tidy).reverse();
      $("tl-older").insertAdjacentHTML("beforeend", list.map((q) => row(q, `${when(q.t).split(" ")[0]} ${q.session_id}`, OPS[q.op] || q.op)).join(""));
      if (data.next_before_seq) {
        button.dataset.before = data.next_before_seq;
        button.textContent = list.length ? "再往前找" : "这一段没有，再往前找";
      } else button.replaceWith(Object.assign(document.createElement("p"), { className: "d small", textContent: list.length ? "没有更早的了。" : "更早没有改过这个文件。" }));
    } catch (err) {
      UI.toast(`没能读取更早的改动：${err.message}`, true);
    } finally {
      button.setAttribute("aria-busy", "false");
    }
  }

  /* ================= 筛选与视野 ================= */

  // 把 look 写回控件
  function syncLook() {
    $("tl-filter-path").value = look.path;
    $("tl-filter-op").value = look.op;
    const actors = [...new Set([...(summary?.sessions || []).map((s) => s.actor_id), ...events.map((e) => e.actor_id), look.actor].filter(Boolean))].sort();
    $("tl-filter-actor").innerHTML = `<option value="">全部</option>${actors.map((a) => `<option value="${esc(a)}">${esc(a)}</option>`).join("")}`;
    $("tl-filter-actor").value = look.actor;
    $("tl-others").checked = look.others;
  }

  function resetFilters() {
    Object.assign(look, { actor: "", op: "", path: "", dir: "", others: true });
    syncLook();
    loadTimeline().then(syncUrl);
  }

  function applyFilters() {
    look.path = $("tl-filter-path").value.trim();
    look.op = $("tl-filter-op").value;
    look.actor = $("tl-filter-actor").value;
    look.others = $("tl-others").checked;
    look.win = null;
    $("tl-filter").open = false;
    loadTimeline().then(syncUrl); // 选中的事件可能被筛掉,等换好了再写地址
  }

  function setRange(value) {
    look.range = value === "all" ? "" : value;
    look.win = null;
    paint();
    if (bySeq.get(sel)?.t < geo.a) pick(latestPick());
    else syncUrl();
  }

  function zoom(factor, at) {
    if (!geo) return;
    const { t0, t1 } = windowOf();
    const pad = Math.max((t1 - t0) * 0.025, 200);
    let { a, b } = geo;
    const c = at ?? bySeq.get(sel)?.t ?? (a + b) / 2;
    const span = Math.max(2000, (b - a) * factor);
    a = c - ((c - a) / (b - a)) * span;
    b = a + span;
    if (a < t0 - pad) [a, b] = [t0 - pad, t0 - pad + span];
    if (b > t1 + pad) [a, b] = [Math.max(t0 - pad, t1 + pad - span), t1 + pad];
    look.win = span >= t1 - t0 ? null : [a, b];
    if (!look.win) look.range = "";
    toolbar();
    drawSoon();
  }

  function pan(dx) {
    if (!geo || !look.win && !look.range) return;
    const { t0, t1 } = windowOf();
    const span = geo.b - geo.a;
    const a = Math.max(t0 - span * 0.05, Math.min(t1 + span * 0.05 - span, geo.a + (dx / (geo.W - geo.L - geo.R)) * span));
    look.win = [a, a + span];
    toolbar();
    drawSoon();
  }

  function setTrain(name) {
    look.session = look.session === name ? "" : name;
    toolbar();
    mark();
    syncUrl();
  }

  function setDir(dir) {
    look.dir = dir;
    paint();
    const e = bySeq.get(sel);
    if (e && !e.mark && dir && !inDir(e)) pick(latestPick());
    else syncUrl();
  }

  /* ================= 指针与键盘 ================= */

  const px = (ev) => ev.clientX - $("tl-plot").getBoundingClientRect().left;
  function hit(ev) {
    const r = $("tl-plot").getBoundingClientRect();
    const x = ev.clientX - r.left;
    const y = ev.clientY - r.top;
    let best = null;
    let d = 26;
    for (const p of pos) {
      if (Math.abs(p.x - x) > d || (look.session && !p.e.mark && p.e.session_id !== look.session)) continue;
      // 地标是一条竖线,在图上方那一段都能点
      const q = p.e.mark ? Math.hypot(p.x - x, y < TOP ? 0 : y - TOP + 8) : Math.hypot(p.x - x, p.y - y) - (p.e.has_conflict ? 3 : 0);
      if (q < d) [best, d] = [p, q];
    }
    return best;
  }

  // 悬停:最近的点放大,所在车次提亮,其余退后。只改类名
  function heat(p) {
    const e = p?.e;
    if (hot === (e?.seq ?? null)) return;
    hot = e?.seq ?? null;
    const art = $("tl-art");
    art.querySelectorAll(".near").forEach((n) => n.classList.remove("near"));
    const key = e && !e.mark ? runKey(e) : "";
    const known = key && runs.some((r) => r.key === key);
    art.classList.toggle("hot", Boolean(known));
    art.querySelectorAll("[data-run]").forEach((n) => n.classList.toggle("me", n.dataset.run === key));
    const own = e ? art.querySelectorAll(`[data-pt="${e.seq}"]`) : [];
    own.forEach((n) => n.classList.add("near"));
    const near = $("tl-near"); // 并进路径里的点没有自己的元素,用一个圈代替放大
    near.setAttribute("r", e && !own.length ? 6 : 0);
    if (e) {
      near.setAttribute("cx", p.x);
      near.setAttribute("cy", p.y);
    }
    const tip = $("tl-tip");
    tip.hidden = !e;
    if (!e) return;
    tip.textContent = `${clock(e.t)}  ${brief(e)}${p.group > 2 ? `，这里连着 ${p.group} 次` : ""}`;
    tip.style.transform = `translate(${Math.max(0, Math.min(p.x + 14, geo.W - tip.offsetWidth - 4))}px,${Math.max(p.y - 34, 0)}px)`;
  }

  const nearest = (x) => pos.reduce((m, p) => (Math.abs(p.x - x) < Math.abs(m.x - x) ? p : m));
  function glide() {
    if (calm()) return;
    const cur = $("tl-cur");
    cur.classList.add("glide");
    clearTimeout(glide.timer);
    glide.timer = setTimeout(() => cur.classList.remove("glide"), 220);
  }

  // 时刻滑块:一比一跟手,经过事件时轻吸,拉过头有阻力,松手按速度落到最近的事件
  function bindGrip() {
    const cur = $("tl-cur");
    const grip = $("tl-grip");
    grip.addEventListener("pointerdown", (ev) => {
      if (!geo || !pos.length) return;
      ev.preventDefault();
      $("tl-plot").focus({ preventScroll: true });
      $("tl-plot").dataset.ptr = "";
      grip.setPointerCapture(ev.pointerId);
      cur.classList.remove("glide");
      cur.classList.add("held");
      heat(null);
      const x = geo.X(bySeq.get(sel).t);
      const seen = pos.filter((p) => !look.session || p.e.session_id === look.session);
      const xs = (seen.length ? seen : pos).map((p) => p.x);
      drag = { off: px(ev) - x, x, lo: Math.min(...xs), hi: Math.max(...xs), log: [[performance.now(), x]] };
    });
    grip.addEventListener("pointermove", (ev) => {
      if (!drag) return;
      const { lo, hi } = drag;
      let x = px(ev) - drag.off;
      drag.log.push([performance.now(), x]);
      if (drag.log.length > 12) drag.log.shift();
      if (x < lo) x = lo - Math.min(24, (lo - x) * 0.3);
      if (x > hi) x = hi + Math.min(24, (x - hi) * 0.3);
      const n = nearest(x);
      const caught = Math.abs(n.x - x) < 6;
      if (caught) x = n.x;
      cur.classList.toggle("caught", caught);
      cur.style.transform = `translateX(${x}px)`;
      drag.x = x;
      if (n.e.seq !== sel) pick(n.e.seq);
      grip.textContent = clock(geo.axis.t(Math.max(geo.L, Math.min(geo.W - geo.R, x))));
    });
    const drop = () => {
      if (!drag) return;
      const now = performance.now();
      const log = drag.log.filter((p) => now - p[0] < 80);
      const speed = log.length > 1 ? (log.at(-1)[1] - log[0][1]) / Math.max(1, log.at(-1)[0] - log[0][0]) : 0;
      const n = nearest(drag.x + speed * 90);
      drag = null;
      cur.classList.remove("held", "caught");
      glide();
      pick(n.e.seq);
    };
    grip.addEventListener("pointerup", drop);
    grip.addEventListener("pointercancel", drop);
  }

  function keys(ev) {
    delete $("tl-plot").dataset.ptr;
    if (ev.ctrlKey || ev.metaKey || ev.altKey) return;
    if (ev.key === "+" || ev.key === "=") zoom(0.5);
    else if (ev.key === "-") zoom(2);
    else if (ev.key === "0") setRange("all");
    else if (ev.key === "Enter") $("tl-diff").focus();
    else {
      const step = { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -1, ArrowDown: 1, PageUp: -10, PageDown: 10, Home: -Infinity, End: Infinity }[ev.key];
      if (!step) return;
      const cur = bySeq.get(sel);
      let list = shown();
      if (ev.key === "ArrowUp" || ev.key === "ArrowDown") list = list.filter((e) => e.session_id === cur.session_id);
      else if (look.session) list = list.filter((e) => e.session_id === look.session || e.seq === sel);
      const i = list.findIndex((e) => e.seq === sel);
      const next = list[Math.max(0, Math.min(list.length - 1, i + step))];
      ev.preventDefault();
      if (next && next.seq !== sel) pick(next.seq);
      else if (step === 1 && !atHead) loadNewer();
      else if (step === -1 && older && ev.key === "ArrowLeft") loadMoreTimeline();
      return;
    }
    ev.preventDefault();
  }

  /* ================= 挂载 ================= */

  function mount() {
    chartRegion = region($("tl-region"));
    diffRegion = region($("tl-pane"));
    syncLook();
    UI.splitter($("tl-split"), { target: $("tl-two"), cssVar: "--top", initial: 57, min: 36, max: 72, key: "timeline-y", onResize: drawSoon });
    const plot = $("tl-plot");
    plot.addEventListener("pointermove", (ev) => {
      if (drag || !geo || ev.pointerType === "touch") return;
      heat(ev.target.closest?.("#tl-cur") ? null : hit(ev));
    });
    plot.addEventListener("pointerleave", () => heat(null));
    plot.addEventListener("click", (ev) => {
      if (!geo || ev.target.closest("#tl-cur")) return;
      const dir = ev.target.closest("[data-dir]");
      if (dir && px(ev) < geo.L - 6) return setDir(dir.dataset.dir);
      const m = hit(ev);
      if (m) {
        glide();
        pick(m.e.seq);
      }
    });
    plot.addEventListener("keydown", keys);
    plot.addEventListener("pointerdown", () => (plot.dataset.ptr = ""));
    plot.addEventListener("blur", () => delete plot.dataset.ptr);
    plot.addEventListener(
      "wheel",
      (ev) => {
        if (!geo) return;
        if (ev.ctrlKey || ev.metaKey) {
          ev.preventDefault();
          zoom(Math.exp(Math.max(-60, Math.min(60, ev.deltaY)) * 0.008), geo.axis.t(Math.max(geo.L, Math.min(geo.W - geo.R, px(ev)))));
        } else if (Math.abs(ev.deltaX) > Math.abs(ev.deltaY) || ev.shiftKey) {
          if (!look.win && !look.range) return;
          ev.preventDefault();
          pan(ev.deltaX || ev.deltaY);
        }
      },
      { passive: false }
    );
    bindGrip();
    if (typeof ResizeObserver === "function") new ResizeObserver(drawSoon).observe(plot);

    $("tl-trains").addEventListener("click", (ev) => {
      const b = ev.target.closest("[data-train]");
      if (!b) return;
      setTrain(b.dataset.train);
      [...$("tl-trains").querySelectorAll("[data-train]")].find((n) => n.dataset.train === b.dataset.train)?.focus();
    });
    $("tl-dir").addEventListener("click", () => {
      setDir("");
      plot.focus({ preventScroll: true });
    });
    $("tl-range").addEventListener("click", (ev) => {
      const b = ev.target.closest("button[data-value]");
      if (!b) return;
      setRange(b.dataset.value);
      $("tl-range").querySelector(`[data-value="${b.dataset.value}"]`)?.focus();
    });
    $("tl-fresh").addEventListener("click", applyFresh);
    $("btn-tl-load-more").addEventListener("click", loadMoreTimeline);
    $("tl-latest").addEventListener("click", () => {
      sel = null;
      look.win = null;
      loadTimeline().then(syncUrl);
    });
    const bar = $("tl-density-bar");
    bar.addEventListener("click", (ev) => {
      const r = bar.getBoundingClientRect();
      const t = Number(summary.from_ns) + ((ev.clientX - r.left) / r.width) * (Number(summary.to_ns) - Number(summary.from_ns));
      const far = (q) => Math.abs(Number(q.start_ns) + Number(summary.bucket_ns) / 2 - t);
      jumpTo(summary.buckets.reduce((m, q) => (far(q) < far(m) ? q : m)));
    });
    bar.addEventListener("keydown", (ev) => {
      const d = { ArrowLeft: -1, ArrowDown: -1, ArrowRight: 1, ArrowUp: 1, PageUp: 10, PageDown: -10, Home: -Infinity, End: Infinity }[ev.key];
      if (!d) return;
      ev.preventDefault();
      const n = summary.buckets.length;
      const i = summary.buckets.findLastIndex((q) => q.first_seq <= events.at(-1).seq);
      jumpTo(summary.buckets[Math.max(0, Math.min(n - 1, i + d))]);
    });

    $("tl-filter-form").addEventListener("submit", (ev) => {
      ev.preventDefault();
      applyFilters();
    });
    $("tl-filter-reset").addEventListener("click", () => {
      $("tl-filter").open = false;
      resetFilters();
    });
    // 没点“应用”就关掉的,放弃填了一半的条件;toggle 是异步的,打开时重填会冲掉刚输入的字
    $("tl-filter").addEventListener("toggle", () => $("tl-filter").open || syncLook());
    $("tl-branches").addEventListener("toggle", () => $("tl-branches").open && showBranches());

    const box = $("tl-facts");
    box.addEventListener("click", (ev) => {
      const b = ev.target.closest("button");
      if (!b) return;
      if (b.dataset.seq) {
        const seq = Number(b.dataset.seq);
        if (bySeq.has(seq)) pick(seq);
        else loadTimeline(seq).then(syncUrl);
      } else if (b.dataset.file !== undefined) {
        look.file = b.dataset.file;
        const top = box.scrollTop;
        settle();
        box.querySelectorAll("[data-file]").forEach((n) => (n === b ? n.setAttribute("aria-current", "true") : n.removeAttribute("aria-current")));
        box.scrollTop = top;
      } else if (b.dataset.goConflict !== undefined) UI.go("conflicts", { id: b.dataset.goConflict });
      else if (b.dataset.only !== undefined) {
        setDir(b.dataset.only);
        facts();
        $("tl-plot").focus({ preventScroll: true });
      } else if (b.dataset.goClaims !== undefined) UI.go("claims");
      else if (b.dataset.older !== undefined) olderOfFile(b);
    });
    box.addEventListener("change", (ev) => {
      if (ev.target.id !== "tl-vs") return;
      setVersus(ev.target.value);
      $("tl-vs").focus({ preventScroll: true });
    });
    // 完整的检查点列表用到时才取
    box.addEventListener("focusin", (ev) => ev.target.id === "tl-vs" && loadCheckpoints());
    box.addEventListener("pointerover", (ev) => ev.target.id === "tl-vs" && loadCheckpoints());
    box.addEventListener("toggle", (ev) => ev.target.closest("#tl-proof") && UI.store.set("timeline-proof", ev.target.open ? "1" : null), true);
    $("tl-diff").addEventListener("click", (ev) => {
      if (!ev.target.closest("[data-end-vs]")) return;
      setVersus("");
      $("tl-vs").focus({ preventScroll: true });
    });
  }

  function setVersus(value) {
    look.vs = value;
    look.file = "";
    shownWork = null;
    facts();
    settle();
  }

  async function loadCheckpoints() {
    if (checkpoints) return;
    checkpoints = [];
    const branch = state.branch;
    try {
      const d = await api(query("/api/checkpoints", { branch }));
      if (branch !== state.branch) return;
      checkpoints = d.checkpoints || [];
      const e = bySeq.get(sel);
      const s = $("tl-vs");
      if (e && s) s.innerHTML = versus(e).match(/<select[^>]*>(.*)<\/select>/s)[1];
    } catch (_err) {
      checkpoints = null; // 仍可用图上看得到的检查点
    }
  }

  async function showBranches() {
    const el = $("tl-branch-graph");
    try {
      const data = await UI.branchGraph.data();
      if (!$("tl-branches").open) return;
      const root = data.branches.find((b) => !b.parent_branch)?.branch_id;
      $("tl-branch-note").textContent = data.branches.length > 1 ? `正在看 ${state.branch}，点别的分支切换过去。` : "只有一个分支。";
      UI.branchGraph.render(el, {
        ...data,
        target: root,
        current: state.branch,
        onSelect(name) {
          $("tl-branches").open = false;
          UI.setBranch(name === state.branch ? root : name);
        },
      });
    } catch (err) {
      $("tl-branch-note").textContent = `没能读取分支：${err.message}`;
    }
  }

  // 地址参数:seq=选中的事件;culprit=1 表示从“结论溯源”跳过来;其余是筛选和视野
  async function load({ reason, params }) {
    if (reason === "reconnect" && events.length) {
      takeFresh();
      loadSide(false);
      return;
    }
    const given = Object.keys(params).length > 0;
    const keep = reason === "refresh" || (reason === "open" && !given && sel !== null);
    if (!keep) {
      look = {
        ...blankLook(),
        session: params.session || "", actor: params.actor || "", op: OPS[params.op] ? params.op : "", path: params.path || "",
        dir: params.in || "", others: params.others !== "0", range: RANGES[params.range] ? params.range : params.range === "all" ? "" : null, vs: params.vs || "", file: params.file || "",
      };
      syncLook();
      sel = null;
    }
    const seq = Number(params.seq) || undefined;
    culprit = params.culprit && seq ? seq : keep ? culprit : null;
    diffs.clear(); // 裁决状态可能已经变了
    await loadTimeline(keep ? seq || sel : seq, { keep });
    if (keep && !given && sel) syncUrl();
  }

  function reset() {
    for (const g of [listGate, freshGate, diffGate, sideGate]) g.next();
    clearTimeout(settleTimer);
    events = [];
    bySeq = new Map();
    fresh = [];
    older = null;
    atHead = true;
    head = 0;
    summary = null;
    conflicts = new Map();
    culprits = new Map();
    checkpoints = null;
    mergePaths.clear();
    diffs.clear();
    shownWork = null;
    sel = null;
    culprit = null;
    look = blankLook();
    geo = null;
    pos = [];
    chartRegion.reset();
    diffRegion.reset();
    $("tl-facts").innerHTML = "";
    $("tl-diff").innerHTML = "";
    $("tl-art").innerHTML = "";
    $("tl-trains").innerHTML = "";
    $("tl-fresh").hidden = true;
    $("tl-density").hidden = true;
    $("tl-dir").hidden = true;
  }

  const sample = (op, name) => `<span class="sys"><svg viewBox="0 0 12 12">${glyph(op, 6, 6, 3.4)}</svg>${name}</span>`;
  const HTML = `
    <div class="two" id="tl-two">
      <section class="chart" aria-label="运行图">
        <div class="bar">
          <div id="tl-trains" role="group" aria-label="只突出一个会话"></div>
          <div class="key tl-key" aria-hidden="true">${sample("Write", "改写")}${sample("Create", "新建")}${sample("Unlink", "删除")}${sample("Rename", "改名")}</div>
          <div class="end tl-tools">
            <button type="button" class="btn sm" id="tl-dir" hidden></button>
            <details class="menu" id="tl-branches">
              <summary class="tl-menu">分支图</summary>
              <div class="menu-panel"><p id="tl-branch-note" class="muted">正在读取…</p><div class="plan sheetof"><div id="tl-branch-graph"></div></div></div>
            </details>
            <details class="menu" id="tl-filter">
              <summary class="tl-menu">筛选<span id="tl-filter-count" class="count"></span></summary>
              <form class="menu-panel" id="tl-filter-form">
                <label class="labeled"><span>路径里包含（只查当前分支）</span><input id="tl-filter-path" type="search" class="field" autocomplete="off"></label>
                <label class="labeled"><span>操作</span><select id="tl-filter-op" class="field"><option value="">全部</option>${Object.entries(OPS).filter(([k]) => k !== "Read").map(([k, v]) => `<option value="${k}">${v}</option>`).join("")}</select></label>
                <label class="labeled"><span>操作者</span><select id="tl-filter-actor" class="field"></select></label>
                <label class="check"><input type="checkbox" id="tl-others" checked>同时画出别的分支</label>
                <div class="tl-acts"><button type="submit" class="btn go">应用</button><button type="button" class="btn" id="tl-filter-reset">清除筛选</button></div>
              </form>
            </details>
            <div id="tl-range" class="seg" role="group" aria-label="时间范围" hidden></div>
          </div>
        </div>
        <div id="tl-density" hidden>
          <button type="button" class="btn sm" id="btn-tl-load-more">更早</button>
          <div id="tl-density-bar" role="slider" tabindex="0" aria-label="整段历史，左右键换一段"></div>
          <button type="button" class="btn sm" id="tl-latest" hidden>回到最新</button>
          <p id="tl-density-note" class="muted small"></p>
        </div>
        <button type="button" class="btn fresh" id="tl-fresh" hidden></button>
        <div id="tl-region" class="plan sheetof">
          <div id="tl-plot" tabindex="0" role="application" aria-label="运行图" aria-describedby="tl-help">
            <svg id="tl-svg" aria-hidden="true"><defs><clipPath id="tl-clip"><rect id="tl-clip-rect" y="0"/></clipPath></defs><g id="tl-art"></g><circle id="tl-near" r="0"/><g id="tl-ring"></g></svg>
            <div id="tl-cur" hidden><i></i><span id="tl-grip"></span></div>
            <div id="tl-tip" hidden></div>
          </div>
        </div>
        <p id="tl-help" class="sr-only">左右键按时间切换改动，上下键在同一个会话里切换，加号减号缩放，0 回到全程，回车看改动内容。</p>
        <p id="tl-say" class="sr-only" role="status"></p>
      </section>
      <section class="detail" aria-label="选中的改动">
        <div id="tl-split" class="split" data-axis="y" aria-label="拖动调整图和改动内容的高度"></div>
        <div id="tl-facts" class="facts"></div>
        <div id="tl-pane" class="pane"><div id="tl-diff" tabindex="-1" role="region" aria-label="改动内容"></div></div>
      </section>
    </div>
  `;

  UI.view({ id: "timeline", title: "变更时间线", fill: true, html: HTML, mount, load, reset, pulse });
})();
