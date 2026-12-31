/* 结论溯源:测试结论是否过期、被哪次修改弄失效,以及各会话的读取记录。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, region, state } = UI;

  let claimsRegion;
  let readsRegion;

  async function loadClaims() {
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    const st = $("claims-filter-status").value.trim();
    const sess = $("claims-filter-session").value.trim();
    if (st) params.set("status", st);
    if (sess) params.set("session", sess);

    claimsRegion.loading("正在读取结论…");
    try {
      const data = await api("/api/claims?" + params.toString());
      if (params.get("branch") !== state.branch) return;
      const claims = (data && data.claims) || [];
      const tbody = $("claims-tbody");
      if (!claims.length) {
        claimsRegion.empty(
          st || sess
            ? { title: "没有符合筛选条件的结论" }
            : { title: "还没有登记结论", hint: "用 epochfs claim 登记测试结论后，这里会显示它是否仍然有效。" }
        );
        return;
      }
      claimsRegion.ready();
      tbody.innerHTML = claims
        .map((c) => {
          const isStale = c.status === "Stale";
          const sr = c.stale_reason;
          const culpritSeq = sr && sr.culprit_seq ? sr.culprit_seq : null;

          const statusHtml = isStale
            ? `<button type="button" class="badge broken" ${
                culpritSeq ? `data-jump-seq="${culpritSeq}" title="点击跳转查看事件 #${culpritSeq} 致失效差异"` : ""
              }>已过期 (Stale)</button>`
            : '<span class="badge whole">有效 (Fresh)</span>';

          let reasonCell = '<span class="muted small">所有绑定依赖文件均未变更</span>';
          if (isStale && sr) {
            const jumpBtn = culpritSeq
              ? `<div><button type="button" class="btn go sm" data-jump-seq="${culpritSeq}">查看致失效修改差异 (@#${culpritSeq})</button></div>`
              : "";
            const reverted = sr.content_reverted
              ? '<div class="muted small">内容已改回，但结论登记后文件被改动过</div>'
              : "";
            reasonCell = `<div>${esc(sr.cause_zh || "")}</div>${reverted}${jumpBtn}`;
          }

          const depsList = (c.deps || [])
            .map((d) => `<code>${esc(d.rel_path)}</code> (${esc(fmt.hash(d.bound_hash))})`)
            .join("<br>");

          return `<tr>
            <td class="mono"><strong>${esc(c.claim_id)}</strong><br><span class="muted small">@seq:${c.created_seq}</span></td>
            <td>${esc(c.kind_zh || c.kind)}</td>
            <td class="mono">${esc(c.session_id)}<br><span class="muted small">${esc(c.actor_id || "-")}</span></td>
            <td><strong>${esc(c.summary)}</strong></td>
            <td>${statusHtml}</td>
            <td>${(c.deps || []).length} 个文件<div class="muted small">${depsList}</div></td>
            <td>${reasonCell}</td>
          </tr>`;
        })
        .join("");
    } catch (err) {
      if (params.get("branch") === state.branch) claimsRegion.error("结论", err, loadClaims);
    }
  }

  async function loadReadsets() {
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    const sess = $("readsets-filter-session").value.trim();
    if (sess) params.set("session", sess);

    readsRegion.loading("正在读取读取记录…");
    try {
      const data = await api("/api/readsets?" + params.toString());
      if (params.get("branch") !== state.branch) return;
      const entries = (data && data.entries) || [];
      const tbody = $("readsets-tbody");
      if (!entries.length) {
        readsRegion.empty({ title: "没有读取记录" });
        return;
      }
      readsRegion.ready();
      tbody.innerHTML = entries
        .map((e) => {
          const fresh = e.status === "Fresh";
          const badge = fresh
            ? '<span class="badge whole">一致（有效）</span>'
            : '<span class="badge broken">已变更（过期）</span>';
          return `<tr>
            <td class="mono"><strong>${esc(e.rel_path)}</strong></td>
            <td class="mono">${esc(e.session_id)}</td>
            <td class="mono">${esc(e.actor_id || "-")}</td>
            <td class="mono">${esc(e.last_tool_name || "-")}</td>
            <td><span class="badge">${esc(e.trust_level)}</span></td>
            <td class="mono">${esc(fmt.hash(e.content_hash))} <span class="muted small">(@#${e.first_seq})</span></td>
            <td class="mono">${esc(fmt.hash(e.current_hash))}</td>
            <td>${badge}</td>
          </tr>`;
        })
        .join("");
    } catch (err) {
      if (params.get("branch") === state.branch) readsRegion.error("读取记录", err, loadReadsets);
    }
  }

  function mount() {
    claimsRegion = region($("claims-region"));
    readsRegion = region($("readsets-region"));
    $("btn-claims-refresh").addEventListener("click", loadClaims);
    $("claims-filter-status").addEventListener("change", loadClaims);
    $("btn-readsets-refresh").addEventListener("click", loadReadsets);
    $("claims-tbody").addEventListener("click", (e) => {
      const jump = e.target.closest("[data-jump-seq]");
      if (jump) UI.go("timeline", { seq: jump.getAttribute("data-jump-seq"), culprit: 1 });
    });
  }

  async function load() {
    await Promise.all([loadClaims(), loadReadsets()]);
  }

  function reset() {
    claimsRegion.reset();
    readsRegion.reset();
    $("claims-tbody").textContent = "";
    $("readsets-tbody").textContent = "";
  }

  const HTML = `
    <div class="section-card">
      <div class="pane-header">
        <div>
          <h2>测试结论</h2>
          <p class="section-desc">依赖文件发生变更后，已有结论会过期。点击过期标记可追溯对应的修改。</p>
        </div>
        <div class="inline-controls">
          <label for="claims-filter-status" class="sr-only">按适用状态筛选</label>
          <select id="claims-filter-status" class="field">
            <option value="">全部适用状态</option>
            <option value="Stale">仅看已过期 (Stale)</option>
            <option value="Fresh">仅看有效 (Fresh)</option>
          </select>
          <input id="claims-filter-session" type="text" class="field" placeholder="按会话筛选，如 sess-alpha">
          <button id="btn-claims-refresh" type="button" class="btn go">刷新核验</button>
        </div>
      </div>

      <div id="claims-region" class="table-wrap" tabindex="0" role="region" aria-label="结论列表">
        <table class="table" aria-label="测试结论与适用状态表">
          <thead>
            <tr>
              <th>结论编号</th>
              <th>结论类别</th>
              <th>所属会话 / 主体</th>
              <th>执行结果（登记摘要）</th>
              <th>适用状态</th>
              <th>绑定依赖</th>
              <th>过期溯源与致失效差异定位</th>
            </tr>
          </thead>
          <tbody id="claims-tbody"></tbody>
        </table>
      </div>
    </div>

    <div class="section-card">
      <div class="pane-header">
        <div>
          <h2>读取记录</h2>
          <p class="section-desc">记录各会话实际读取过的受控文件版本摘要、操作主体、最近读取工具及可信等级（L3/L2/L1）。</p>
        </div>
        <div class="inline-controls">
          <input id="readsets-filter-session" type="text" class="field" placeholder="筛选会话 ID">
          <button id="btn-readsets-refresh" type="button" class="btn">刷新读取依赖</button>
        </div>
      </div>

      <div id="readsets-region" class="table-wrap" tabindex="0" role="region" aria-label="读取依据">
        <table class="table" aria-label="会话读取依赖集明细表">
          <thead>
            <tr>
              <th>受控文件路径</th>
              <th>所属会话</th>
              <th>操作主体</th>
              <th>读取工具</th>
              <th>可信等级</th>
              <th>读取绑定摘要</th>
              <th>当前文件摘要</th>
              <th>版本一致性</th>
            </tr>
          </thead>
          <tbody id="readsets-tbody"></tbody>
        </table>
      </div>
    </div>
  `;

  UI.view({ id: "claims", title: "结论溯源", html: HTML, mount, load, reset });
})();
