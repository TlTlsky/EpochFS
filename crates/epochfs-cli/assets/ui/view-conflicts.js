/* 并发冲突:对比两个会话的版本并裁决。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, region, toast, state } = UI;

  let listRegion;
  const own = {
    conflicts: [],
    selectedConflictId: null,
    conflictViewMode: "diff",
  };

  async function loadConflicts() {
    const branch = state.branch;
    const params = new URLSearchParams();
    params.set("branch", branch);
    params.set("status", $("cfl-filter-status").value || "all");

    listRegion.loading("正在读取冲突…");
    try {
      const data = await api("/api/conflicts?" + params.toString());
      if (branch !== state.branch) return;
      const list = (data && data.conflicts) || [];
      own.conflicts = list;
      $("cfl-count-label").textContent = `${list.length} 条记录`;
      renderConflictsList();

      if (own.selectedConflictId && list.some((c) => c.conflict_id === own.selectedConflictId)) {
        renderSelectedConflict(own.selectedConflictId);
      } else if (list.length > 0) {
        // 先看还没裁决的
        renderSelectedConflict((list.find((c) => c.status === "Open") || list[0]).conflict_id);
      } else {
        own.selectedConflictId = null;
        $("conflict-header-card").innerHTML = '<div class="empty-placeholder">当前筛选条件下无并发写冲突记录</div>';
        $("conflict-actions-bar").hidden = true;
        $("cfl-diff-container").innerHTML = '<div class="empty-placeholder">无冲突副本可对比</div>';
      }
    } catch (err) {
      if (branch === state.branch) listRegion.error("冲突记录", err, loadConflicts);
    }
  }

  function renderConflictsList() {
    const ul = $("conflicts-list");
    if (!own.conflicts.length) {
      ul.innerHTML = "";
      listRegion.empty({ title: $("cfl-filter-status").value === "all" ? "这个分支没有写冲突" : "没有符合筛选条件的冲突" });
      return;
    }
    listRegion.ready();
    ul.innerHTML = own.conflicts
      .map((c) => {
        const isSel = c.conflict_id === own.selectedConflictId;
        const isOpen = c.status === "Open";
        const badge = isOpen
          ? '<span class="badge need">待裁决</span>'
          : `<span class="badge">已裁决 (${esc(c.resolved_strategy || "-")})</span>`;
        return `<li class="timeline-item${isSel ? " selected" : ""}" data-conflict-id="${esc(c.conflict_id)}" tabindex="0">
          <div class="tl-item-top">
            <span class="tl-seq">${esc(c.conflict_id)} · @#${c.event_seq}</span>
            ${badge}
          </div>
          <div class="tl-path">${esc(c.rel_path)}</div>
          <div class="tl-sub">
            <span>前版(副本): <strong>${esc(c.prev_session || "-")}</strong></span>
            <span>当前主文件: <strong>${esc(c.curr_session)}</strong></span>
          </div>
        </li>`;
      })
      .join("");
  }

  function renderSelectedConflict(conflictId) {
    const c = own.conflicts.find((x) => x.conflict_id === conflictId);
    if (!c) return;
    own.selectedConflictId = conflictId;
    renderConflictsList();

    const isOpen = c.status === "Open";
    const sidecarStatus = c.sidecar_path
      ? `${c.sidecar_path}（${c.sidecar_exists_on_disk ? "磁盘副本存在" : "裁决后已自动清理"}）`
      : "(无旁路副本)";

    $("conflict-header-card").innerHTML = `
      <div class="attr-title-row">
        <h3>冲突 <code>${esc(c.conflict_id)}</code> · 路径 <code>${esc(c.rel_path)}</code></h3>
        <span class="badge ${isOpen ? "need" : ""}">${
          isOpen ? "待裁决 (Open)" : `已裁决：保留 ${esc(c.resolved_strategy || "")} (@#${c.resolved_seq || "-"})`
        }</span>
      </div>
      <div class="attr-grid">
        <div class="attr-cell">
          <span class="attr-cell-label">被覆盖保护版本（前版 prev / 冲突副本）</span>
          <span class="attr-cell-val mono">会话 ${esc(c.prev_session || "-")} (${esc(c.prev_actor || "-")}) · ${esc(fmt.hash(c.prev_hash))}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">主文件当前版本（当前版 curr）</span>
          <span class="attr-cell-val mono">会话 ${esc(c.curr_session)} (${esc(c.curr_actor)}) · ${esc(fmt.hash(c.curr_hash))}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">冲突旁路副本文件 (sidecar)</span>
          <span class="attr-cell-val mono">${esc(sidecarStatus)}</span>
        </div>
      </div>`;

    $("conflict-actions-bar").hidden = false;
    $("btn-resolve-prev").disabled = !isOpen;
    $("btn-resolve-curr").disabled = !isOpen;
    $("btn-resolve-base").disabled = !isOpen;

    renderConflictBody(c);
  }

  function renderConflictBody(c) {
    $("btn-cfl-view-diff").setAttribute("aria-pressed", String(own.conflictViewMode === "diff"));
    $("btn-cfl-view-base").setAttribute("aria-pressed", String(own.conflictViewMode === "base"));

    if (own.conflictViewMode === "base") {
      $("cfl-diff-title").textContent = `共同打开基线版本 (base: ${fmt.hash(c.base_hash)})`;
      const baseText = c.base_text !== null && c.base_text !== undefined ? c.base_text : "(基线时文件尚不存在或无文本内容)";
      $("cfl-diff-container").innerHTML = `<pre class="base-text">${esc(baseText)}</pre>`;
    } else {
      $("cfl-diff-title").textContent = `被覆盖保护的冲突副本（左：prev · 会话 ${c.prev_session || "-"}） vs 主文件当前内容（右：curr · 会话 ${c.curr_session}）`;
      $("cfl-diff-container").innerHTML = UI.diff.html({
          is_binary: Boolean(c.is_binary),
          truncated: false,
          rows: c.sidecar_diff_rows || [],
        }, {
        left: `被覆盖冲突副本 prev (${c.prev_session || "-"})`,
        right: `主文件当前内容 curr (${c.curr_session})`,
      });
    }
  }

  async function resolveSelectedConflict(keepStrategy) {
    const conflict = own.conflicts.find((c) => c.conflict_id === own.selectedConflictId);
    if (!conflict) return;
    const labelMap = {
      prev: "保留被覆盖副本（前版 prev）",
      curr: "保留主文件当前版（curr）",
      base: "回退至共同基线（base）",
    };
    try {
      const res = await api("/api/conflicts/resolve", {
        method: "POST",
        body: {
          branch: state.branch,
          target: own.selectedConflictId,
          keep: keepStrategy,
          force: false,
          // 屏幕上这份内容的校验值;内容变了服务端会拒绝
          preview_token: conflict.preview_token || undefined,
        },
      });
      const sidecarMsg = res.removed_sidecar ? `，已自动清理副本 ${res.removed_sidecar}` : "";
      toast(`冲突 ${res.conflict_id} 已完成裁决（${labelMap[keepStrategy]}，审计事件 #${res.audit_seq}${sidecarMsg}）`, false);
      await Promise.all([UI.refreshOverview(), loadConflicts()]);
    } catch (err) {
      if (err.code === "PREVIEW_STALE") await loadConflicts(); // 让用户重新核对,不自动重试
      toast("冲突裁决失败：" + err.message, true);
    }
  }

  function current() {
    return own.conflicts.find((c) => c.conflict_id === own.selectedConflictId);
  }

  function pick(id) {
    UI.setParams({ id });
    renderSelectedConflict(id);
  }

  function setMode(mode) {
    own.conflictViewMode = mode;
    if (current()) renderConflictBody(current());
  }

  function mount() {
    listRegion = region($("conflicts-region"));
    $("cfl-filter-status").addEventListener("change", loadConflicts);
    $("btn-cfl-refresh").addEventListener("click", loadConflicts);
    $("conflicts-list").addEventListener("click", (e) => {
      const li = e.target.closest(".timeline-item[data-conflict-id]");
      if (li) pick(li.getAttribute("data-conflict-id"));
    });
    $("conflicts-list").addEventListener("keydown", (e) => {
      const li = e.target.closest(".timeline-item[data-conflict-id]");
      if (!li || (e.key !== "Enter" && e.key !== " ")) return;
      e.preventDefault();
      const id = li.getAttribute("data-conflict-id");
      pick(id);
      document.querySelector("#conflicts-list .selected")?.focus();
    });
    $("btn-resolve-prev").addEventListener("click", () => resolveSelectedConflict("prev"));
    $("btn-resolve-curr").addEventListener("click", () => resolveSelectedConflict("curr"));
    $("btn-resolve-base").addEventListener("click", () => resolveSelectedConflict("base"));
    $("btn-cfl-view-diff").addEventListener("click", () => setMode("diff"));
    $("btn-cfl-view-base").addEventListener("click", () => setMode("base"));
  }

  // 地址参数:id=选中的冲突
  async function load({ params }) {
    if (params.id) own.selectedConflictId = params.id;
    await loadConflicts();
  }

  function reset() {
    own.selectedConflictId = null;
    own.conflicts = [];
    listRegion.reset();
    $("conflicts-list").textContent = "";
    $("conflict-header-card").textContent = "";
    $("cfl-diff-container").textContent = "";
    $("conflict-actions-bar").hidden = true;
  }

  const HTML = `
    <div class="filter-toolbar">
      <div class="labeled">
        <label for="cfl-filter-status">冲突状态</label>
        <select id="cfl-filter-status" class="field">
          <option value="all">全部冲突（待裁决 + 已裁决）</option>
          <option value="open">仅待裁决冲突 (Open)</option>
          <option value="resolved">仅已裁决冲突 (Resolved)</option>
        </select>
      </div>
      <div class="filter-actions">
        <button id="btn-cfl-refresh" type="button" class="btn go">刷新冲突列表</button>
      </div>
    </div>

    <div class="split-workspace">
      <aside id="conflicts-region" class="timeline-sidebar" aria-label="并发写冲突列表">
        <div class="pane-header">
          <h2>并发写冲突记录</h2>
          <span id="cfl-count-label" class="muted small">0 条</span>
        </div>
        <ul id="conflicts-list" class="timeline-list"></ul>
      </aside>

      <div class="diff-viewer-pane" aria-label="冲突副本并排对比与在线裁决">
        <div id="conflict-header-card" class="attribution-card">
          <div class="empty-placeholder">请从左侧选择一条并发冲突记录，对比被覆盖保护的冲突副本与主文件当前内容并执行一键裁决</div>
        </div>

        <div id="conflict-actions-bar" class="conflict-actions-bar" hidden>
          <div class="conflict-btn-group">
            <button id="btn-resolve-prev" data-write type="button" class="btn">保留被覆盖副本（前版 prev）</button>
            <button id="btn-resolve-curr" data-write type="button" class="btn go">保留主文件当前版（curr）</button>
            <button id="btn-resolve-base" data-write type="button" class="btn">回退至共同基线（base）</button>
          </div>
          <div class="conflict-view-toggle">
            <button id="btn-cfl-view-diff" type="button" class="btn sm">并排对比（冲突副本 vs 主文件）</button>
            <button id="btn-cfl-view-base" type="button" class="btn sm">查看共同打开基线文本</button>
          </div>
        </div>

        <div class="sbs-diff-wrapper">
          <div class="pane-header">
            <h3 id="cfl-diff-title">冲突副本（左：前版 prev） vs 主文件（右：当前版 curr）</h3>
          </div>
          <div id="cfl-diff-container" class="sbs-diff-container" tabindex="0" role="region" aria-label="冲突内容对比">
            <div class="empty-placeholder">尚未选中冲突记录</div>
          </div>
        </div>
      </div>
    </div>
  `;

  UI.view({ id: "conflicts", title: "并发冲突", html: HTML, mount, load, reset });
})();
