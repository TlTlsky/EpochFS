/* 外壳:挂载视图、导航、地址同步、分支切换、2 秒一次的状态轮询、断线提示、主题。最后加载。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, query, gate, store, state, views, toast } = UI;
  const POLL_INTERVAL_MS = 2000;
  // 连不上会立刻失败;答得慢不等于断线,断线会停用修改操作,所以多等一会儿
  const STATUS_TIMEOUT_MS = 10000;
  const pulseGate = gate();
  const overviewGate = gate();
  let polling = false;

  /* ---- 地址:?view=conflicts&branch=dev&…  令牌绝不写进地址 ---- */
  function readUrl() {
    const params = Object.fromEntries(new URLSearchParams(window.location.search));
    const { view, branch, ...rest } = params;
    return { view: views.has(view) ? view : "timeline", branch: branch || state.defaultBranch, params: rest };
  }

  function writeUrl(push) {
    const url = query(window.location.pathname, {
      view: state.view === "timeline" ? "" : state.view,
      branch: state.branch === state.defaultBranch ? "" : state.branch,
      ...state.params,
    });
    if (push) window.history.pushState(null, "", url);
    else window.history?.replaceState(null, "", url);
  }

  // 视图用它记住“看到哪了”:值为 null 或 "" 时删掉该项。不会触发取数
  function setParams(patch, { push = false } = {}) {
    const next = { ...state.params, ...patch };
    for (const [k, v] of Object.entries(next)) {
      if (v === null || v === undefined || v === "") delete next[k];
      else next[k] = String(v);
    }
    state.params = next;
    writeUrl(push);
  }

  /* ---- 视图 ---- */
  function load(reason) {
    return views.get(state.view).load({ reason, params: { ...state.params } });
  }

  function show(id) {
    if (id !== state.view) $("toast-container").replaceChildren();
    state.view = id;
    for (const name of views.keys()) {
      const tab = $(`tab-btn-${name}`);
      const active = name === id;
      tab.tabIndex = active ? 0 : -1;
      tab.setAttribute("aria-selected", String(active));
      $(`panel-${name}`).hidden = !active;
    }
    const title = views.get(id).title;
    $("view-title").textContent = title;
    document.title = `${title} · EpochFS 中文图形工作台`;
  }

  // 去某个视图。params 会整个替换掉当前的地址参数
  async function go(id, params = {}) {
    const moved = id !== state.view;
    show(id);
    state.params = {};
    setParams(params, { push: moved });
    await load("open");
  }

  async function setBranch(name, { push = true } = {}) {
    state.branch = name;
    state.pulse = null;
    $("branch-select").value = name;
    // 每个视图都要作废自己的旧数据、在途请求和预览
    for (const v of views.values()) v.reset?.();
    state.params = {};
    writeUrl(push);
    await Promise.all([load("branch"), refreshStatus()]);
  }

  /* ---- 分支列表与概览 ---- */
  async function loadBranches() {
    let list;
    try {
      list = (await api("/api/branches")).branches || [];
    } catch (_err) {
      return; // 状态轮询会接着报告断线或服务端错误
    }
    if (!list.length) return;
    state.branches = list;
    const missing = !list.some((b) => b.branch_id === state.branch);
    if (missing) {
      const gone = state.branch;
      state.branch = list.some((b) => b.branch_id === state.defaultBranch) ? state.defaultBranch : list[0].branch_id;
      state.params = {};
      for (const v of views.values()) v.reset?.();
      toast(`分支 ${gone} 不存在，已改为显示 ${state.branch}。`, true);
    }
    $("branch-select").innerHTML = list
      .map((b) => `<option value="${esc(b.branch_id)}"${b.branch_id === state.branch ? " selected" : ""}>${esc(b.branch_id)}</option>`)
      .join("");
  }

  function showBanner() {
    const renew = state.connected && state.expired;
    $("disconnect-banner").hidden = state.connected && !renew;
    $("btn-reconnect").textContent = renew ? "重新载入" : "重新连接";
    document.body.dataset.state = renew ? "expired" : state.connected ? "online" : "offline";
  }

  function setConnected(connected) {
    const changed = connected !== state.connected;
    state.connected = connected;
    // 断线时冻结在最后一次成功的时刻,不能用失败时刻覆盖
    $("disconnect-frozen-time").textContent = fmt.hms(state.lastSuccess);
    showBanner();
    if (!connected || !changed) return;
    load("reconnect");
    UI.sameSession().then((same) => {
      if (!same) state.expired = true;
      showBanner();
    });
  }

  // 顶栏和导航上的数字,来自 /api/pulse
  function renderPulse(p) {
    const stale = Number(p.stale_claims ?? 0);
    const open = Number(p.open_conflicts ?? 0);
    $("ov-mount-status").innerHTML =
      (stale ? `<span class="st-claims">${stale} 条结论过期，</span>` : "") +
      (p.daemon_online ? `${Number(p.views ?? 0)} 个视图已挂载` : "未挂载");
    for (const [id, n] of [["conflicts", open], ["claims", stale]]) {
      const badge = $(`tab-badge-${id}`);
      badge.hidden = n === 0;
      badge.textContent = String(n);
    }
  }

  // 工作区名字和状态面板,来自 /api/overview
  function renderOverview(ov) {
    const list = ov.views || [];
    const stats = ov.stats || {};
    $("ov-workspace-id").textContent = ov.workspace_id || "-";
    $("ov-views-list").innerHTML = list.length
      ? list
          .map(
            (v) =>
              `<li><span class="who ${UI.who(v.actor_id)}">${esc(v.is_primary ? "主挂载" : v.session_id)}</span> <span class="muted">${esc(v.actor_id)}${v.trust_level === "L3" ? "" : `，归因等级 ${esc(v.trust_level)}`}</span><br><code>${esc(v.mountpoint)}</code></li>`
          )
          .join("")
      : `<li>没有挂载，正在离线查看 <code>${esc(ov.work_dir || ov.lower_dir || "-")}</code></li>`;
    const facts = [
      ["历史事件", `${stats.total_events ?? 0} 条，写入合并 ${Number(stats.coalescing_ratio ?? 1).toFixed(2)} 倍`],
      [
        "内容存储",
        `${stats.cas_objects ?? 0} 个对象，${fmt.bytes(stats.cas_physical_bytes ?? 0)}` +
          (stats.dedup_saving_pct === null || stats.dedup_saving_pct === undefined ? "" : `，去重节省 ${Number(stats.dedup_saving_pct).toFixed(2)}%`),
      ],
      [
        "锁等待",
        ov.daemon_online
          ? `平均 ${Number(stats.lock_wait_avg_ms ?? 0).toFixed(3)} ms，峰值 ${Number(stats.lock_wait_max_ms ?? 0).toFixed(3)} ms，争用 ${stats.lock_contended_count ?? 0} 次`
          : "挂载后才有数据",
      ],
      ["读取时间", fmt.hms(new Date())],
    ];
    $("ov-facts").innerHTML = facts.map(([k, v]) => `<dt>${k}</dt><dd>${esc(v)}</dd>`).join("");
  }

  /* 每 2 秒一次,也在视图改了数据以后调用。只问几个数字,历史再长也快;
     具体哪一项变了,由前台视图在 pulse(now, before) 里比较后自己取。 */
  async function refreshStatus() {
    const turn = pulseGate.next();
    try {
      const now = await api(query("/api/pulse", { branch: state.branch }), { timeoutMs: STATUS_TIMEOUT_MS });
      if (!turn.current) return;
      const before = state.pulse;
      state.pulse = now;
      state.lastSuccess = new Date();
      renderPulse(now);
      setConnected(true);
      if (before) views.get(state.view).pulse?.(now, before);
    } catch (err) {
      if (!turn.current) return;
      setConnected(!err.offline); // 服务在线但读取失败,不能说成断线
      if (!err.offline) $("ov-mount-status").textContent = "状态读取失败";
    }
  }

  // 要扫描整个历史,只在启动、点“刷新”和打开状态面板时读
  async function refreshOverview() {
    const turn = overviewGate.next();
    try {
      const ov = await api(query("/api/overview", { branch: state.branch }), { timeoutMs: STATUS_TIMEOUT_MS });
      if (!turn.current) return;
      state.overview = ov;
      renderOverview(ov);
    } catch (err) {
      if (!turn.current) return;
      if (!state.overview) $("ov-workspace-id").textContent = "";
      $("ov-facts").innerHTML = `<dt>原因</dt><dd>${esc(err.message)}</dd>`;
    }
  }

  // 后台标签页不轮询;上一次没回来时不再发
  async function tick() {
    if (document.hidden || polling) return;
    polling = true;
    try {
      await refreshStatus();
    } finally {
      polling = false;
    }
  }

  /* ---- 主题:跟随系统 → 亮色 → 暗色 ---- */
  const THEMES = [["", "自动"], ["light", "亮"], ["dark", "暗"]];
  function renderTheme() {
    const now = document.documentElement.dataset.theme || "";
    const label = THEMES.find(([t]) => t === now)[1];
    document.querySelectorAll("[data-theme-toggle]").forEach((b) => {
      b.textContent = `外观：${label}`;
      b.setAttribute("aria-label", `外观：${label}，点击切换`);
    });
  }
  function nextTheme() {
    const now = document.documentElement.dataset.theme || "";
    const next = THEMES[(THEMES.findIndex(([t]) => t === now) + 1) % THEMES.length][0];
    if (next) document.documentElement.dataset.theme = next;
    else delete document.documentElement.dataset.theme;
    store.set("theme", next || null);
    renderTheme();
  }

  /* ---- 事件 ---- */
  function bind() {
    const tabs = [...document.querySelectorAll(".tab")];
    tabs.forEach((tab, i) => {
      tab.addEventListener("click", () => go(tab.dataset.tab));
      tab.addEventListener("keydown", (e) => {
        const next = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: -1 }[e.key];
        if (next === undefined) return;
        e.preventDefault();
        const target = tabs.at(next % tabs.length);
        target.focus();
        go(target.dataset.tab);
      });
    });
    $("branch-select").addEventListener("change", (e) => setBranch(e.target.value));
    const refresh = async () => {
      await loadBranches();
      await Promise.all([refreshStatus(), refreshOverview(), load("refresh")]);
    };
    $("btn-refresh-now").addEventListener("click", refresh);
    // 连上之后 setConnected 会让当前视图重新取数
    $("btn-reconnect").addEventListener("click", async () => {
      if (state.connected && state.expired) return location.reload();
      await loadBranches();
      await refreshStatus();
    });
    $("status-menu").addEventListener("toggle", (e) => {
      if (e.target.open) refreshOverview();
    });
    document.querySelectorAll("[data-theme-toggle]").forEach((b) => b.addEventListener("click", nextTheme));
    window.addEventListener("popstate", () => {
      const url = readUrl();
      const branchChanged = url.branch !== state.branch;
      const same = url.view === state.view && JSON.stringify(url.params) === JSON.stringify(state.params);
      if (same && !branchChanged) return; // 只是页内锚点
      show(url.view);
      if (branchChanged) {
        state.branch = url.branch;
        $("branch-select").value = url.branch;
        for (const v of views.values()) v.reset?.();
        state.pulse = null;
        refreshStatus();
      }
      state.params = url.params;
      load("history");
    });
  }

  async function boot() {
    for (const v of views.values()) {
      const panel = $(`panel-${v.id}`);
      if (v.fill) panel.classList.add("fill");
      panel.innerHTML = v.html;
      v.mount?.(panel);
    }
    const url = readUrl();
    state.branch = url.branch;
    state.params = url.params;
    show(url.view);
    renderTheme();
    bind();
    await loadBranches();
    writeUrl(false);
    await Promise.all([refreshStatus(), refreshOverview(), load("open")]);
    document.addEventListener("visibilitychange", tick);
    setInterval(tick, POLL_INTERVAL_MS);
  }

  Object.assign(UI, { go, setParams, setBranch, refreshStatus, loadBranches });
  boot();
})();
