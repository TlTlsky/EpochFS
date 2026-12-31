/* EpochFS 中文图形工作台前端状态机（纯原生 JS，零外部依赖，零外网请求） */
(function () {
  "use strict";

  const POLL_INTERVAL_MS = 2000;
  const FETCH_TIMEOUT_MS = 4500;
  const TIMELINE_PAGE_SIZE = 250;

  const csrfMeta = document.querySelector('meta[name="epochfs-ui-token"]');
  const defaultBranchMeta = document.querySelector('meta[name="epochfs-default-branch"]');

  const state = {
    csrfToken: csrfMeta ? csrfMeta.getAttribute("content") || "" : "",
    branch: (defaultBranchMeta && defaultBranchMeta.getAttribute("content")) || "main",
    activeTab: "timeline",
    connected: true,
    lastSuccessTimeStr: "--:--:--",
    events: [],
    timelineHasMore: false,
    timelineOldestSeq: null,
    timelineLoadingMore: false,
    selectedSeq: null,
    highlightedCulpritSeq: null,
    conflicts: [],
    selectedConflictId: null,
    conflictViewMode: "diff",
    // 屏幕上已核对、可提交的恢复预览 { branch, cpName, token }；没有可提交的预览时为 null
    restorePreview: null,
    restorePreviewRequest: 0,
    pollTimer: null,
    pendingPoll: null,
    restoreBusy: false,
    historyRequest: 0,
    diffRequest: 0,
    overviewRequest: 0,
    branches: [],
    // 屏幕上可以确认的合并预览 { body, token }；没有时为 null
    mergePreview: null,
    // 对冲突的选择：路径 -> { choice, token }；choice 为 "union" 时表示两边的行都保留
    mergeChoices: new Map(),
    mergeRequest: 0,
    mergeTestCommand: null,
  };

  function $(id) {
    return document.getElementById(id);
  }

  function escapeHtml(raw) {
    if (raw === null || raw === undefined) return "";
    return String(raw)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function shortHash(h) {
    if (!h) return "-";
    const s = String(h);
    return s.length > 10 ? s.slice(0, 10) + ".." : s;
  }

  function formatHHMMSS(date) {
    const pad = (n) => String(n).padStart(2, "0");
    return pad(date.getHours()) + ":" + pad(date.getMinutes()) + ":" + pad(date.getSeconds());
  }

  function formatNsTimestamp(ns) {
    if (!ns || ns <= 0) return "-";
    const ms = Math.floor(Number(ns) / 1e6);
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return "-";
    return d.toLocaleString("zh-CN", { hour12: false });
  }

  function formatBytes(bytes) {
    if (bytes === null || bytes === undefined) return "-";
    const n = Number(bytes);
    if (Number.isNaN(n)) return "-";
    if (n < 1024) return n + " B";
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KiB";
    return (n / (1024 * 1024)).toFixed(2) + " MiB";
  }

  function showToast(msg, isError) {
    const box = $("toast-container");
    if (!box) return;
    const item = document.createElement("div");
    item.className = "toast-item " + (isError ? "toast-err" : "toast-ok");
    item.textContent = msg;
    box.appendChild(item);
    setTimeout(() => {
      if (item.parentNode) item.parentNode.removeChild(item);
    }, 4200);
  }

  async function apiRequest(path, options) {
    const opts = options || {};
    const controller = new AbortController();
    const timeoutMs = opts.timeoutMs || FETCH_TIMEOUT_MS;
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    const headers = Object.assign({}, opts.headers || {});
    if (opts.method === "POST") {
      headers["Content-Type"] = "application/json";
      headers["X-EpochFS-UI-Token"] = state.csrfToken;
    }
    try {
      const resp = await fetch(path, {
        method: opts.method || "GET",
        headers,
        body: opts.body ? JSON.stringify(opts.body) : undefined,
        signal: controller.signal,
        cache: "no-store",
      });
      const text = await resp.text();
      let data = null;
      try {
        data = JSON.parse(text);
      } catch (_e) {
        if (resp.ok) throw new Error("工作台返回了无效数据，请刷新后重试。");
        data = { error: text || ("HTTP " + resp.status) };
      }
      if (!resp.ok) {
        const err = new Error((data && data.error) || ("请求失败 (HTTP " + resp.status + ")"));
        err.status = resp.status;
        err.payload = data;
        throw err;
      }
      return data;
    } finally {
      clearTimeout(timer);
    }
  }

  function setDisconnectedState(isDisconnected) {
    const banner = $("disconnect-banner");
    if (isDisconnected) {
      state.connected = false;
      // 严格冻结最后一次成功刷新时刻，绝不用失败时刻覆盖
      $("last-refresh-time").textContent = state.lastSuccessTimeStr;
      $("disconnect-frozen-time").textContent = state.lastSuccessTimeStr;
      banner.hidden = false;
    } else {
      const wasDisconnected = !state.connected;
      state.connected = true;
      banner.hidden = true;
      if (wasDisconnected) {
        refreshActiveTab();
      }
    }
  }

  /* =======================================================================
     视图 1：顶部工作区概览监控与 2 秒心跳轮询
     ======================================================================= */
  async function loadBranches() {
    try {
      const data = await apiRequest("/api/branches");
      const sel = $("branch-select");
      const list = (data && data.branches) || [];
      if (!list.length) return;
      state.branches = list.map((b) => b.branch_id);
      const prev = state.branch;
      sel.innerHTML = list
        .map((b) => {
          const tag = b.is_mounted && b.branch_id !== prev ? " (已挂载)" : "";
          const selected = b.branch_id === prev ? " selected" : "";
          return `<option value="${escapeHtml(b.branch_id)}"${selected}>${escapeHtml(b.branch_id + tag)}</option>`;
        })
        .join("");
      if (!list.some((b) => b.branch_id === prev)) {
        state.branch = list[0].branch_id;
        sel.value = state.branch;
        closeRestorePreview();
      }
    } catch (_err) {
      // 由 overview 轮询统一接管断线横幅
    }
  }

  // A slow response must not replace a newer branch's live statistics.
  async function pollOverview() {
    const request = ++state.overviewRequest;
    try {
      const q = "?branch=" + encodeURIComponent(state.branch);
      const ov = await apiRequest("/api/overview" + q);
      if (request !== state.overviewRequest) return;
      state.lastSuccessTimeStr = formatHHMMSS(new Date());
      $("last-refresh-time").textContent = state.lastSuccessTimeStr;
      setDisconnectedState(false);

      $("ov-workspace-id").textContent = ov.workspace_id || "-";
      const statusEl = $("ov-mount-status");
      const views = ov.views || [];
      if (ov.daemon_online) {
        statusEl.className = "status-badge status-badge-online";
        statusEl.textContent = `已挂载 · ${views.length} 个视图`;
      } else {
        statusEl.className = "status-badge status-badge-offline";
        statusEl.textContent = "离线审阅";
      }

      const viewsBox = $("ov-views-list");
      if (views.length > 0) {
        viewsBox.innerHTML = views
          .map((v) => {
            const isL3 = v.trust_level === "L3";
            const cls = isL3 ? "whl-view-chip whl-view-chip-l3" : "whl-view-chip";
            const role = v.is_primary ? "主挂载" : `会话 ${v.session_id}/${v.trust_level}`;
            return `<span class="${cls}"><code>${escapeHtml(v.mountpoint)}</code> · ${escapeHtml(role)} (${escapeHtml(v.actor_id)})</span>`;
          })
          .join("");
      } else {
        viewsBox.innerHTML = `<span class="whl-view-chip whl-view-chip-muted">未挂载活动 FUSE 视图（底层目录：<code>${escapeHtml(ov.work_dir || ov.lower_dir || "-")}</code>）</span>`;
      }

      const st = ov.stats || {};
      $("ov-total-events").textContent = String(st.total_events ?? 0);
      $("ov-coalesce-sub").textContent = `写入合并 ${Number(st.coalescing_ratio ?? 1).toFixed(2)}×`;

      if (st.dedup_saving_pct !== null && st.dedup_saving_pct !== undefined) {
        $("ov-dedup-pct").textContent = Number(st.dedup_saving_pct).toFixed(2) + "%";
      } else {
        $("ov-dedup-pct").textContent = "N/A";
      }
      $("ov-cas-sub").textContent = `${st.cas_objects ?? 0} 个对象 · ${formatBytes(st.cas_physical_bytes ?? 0)}`;

      if (ov.daemon_online) {
        const avgMs = Number(st.lock_wait_avg_ms ?? 0).toFixed(3);
        const maxMs = Number(st.lock_wait_max_ms ?? 0).toFixed(3);
        const avgUs = Number(st.lock_wait_avg_us ?? 0).toFixed(1);
        const maxUs = Number(st.lock_wait_max_us ?? 0).toFixed(1);
        $("ov-lock-wait").textContent = `${avgMs} ms`;
        $("ov-lock-sub").textContent = `峰值 ${maxMs} ms`;
        $("ov-lock-wait").title = `均值 ${avgUs} µs · 峰值 ${maxUs} µs · 获取 ${st.lock_acquire_count ?? 0} 次 · 争用 ${st.lock_contended_count ?? 0} 次`;
      } else {
        $("ov-lock-wait").textContent = "—";
        $("ov-lock-wait").removeAttribute("title");
        $("ov-lock-sub").textContent = "挂载后采集";
      }

      const openConflicts = Number(ov.open_conflicts ?? 0);
      const staleClaims = Number(ov.stale_claims ?? 0);
      $("ov-open-conflicts").textContent = String(openConflicts);
      $("ov-stale-claims").textContent = String(staleClaims);
      $("ov-claims-sub").textContent = `共登记 ${ov.total_claims ?? 0} 条结论`;

      $("metric-card-conflicts").classList.toggle("has-alert", openConflicts > 0);
      $("metric-card-claims").classList.toggle("has-alert", staleClaims > 0);

      const cflBadge = $("tab-badge-conflicts");
      cflBadge.hidden = openConflicts <= 0;
      cflBadge.textContent = String(openConflicts);

      const clmBadge = $("tab-badge-claims");
      clmBadge.hidden = staleClaims <= 0;
      clmBadge.textContent = String(staleClaims);
    } catch (_err) {
      if (request === state.overviewRequest) setDisconnectedState(true);
    }
  }

  /* =======================================================================
     公共组件：双栏行级并排 Diff 渲染器
     ======================================================================= */
  function renderSideBySideTable(diffPayload, leftHeader, rightHeader) {
    if (!diffPayload) {
      return '<div class="empty-placeholder">暂无差异数据</div>';
    }
    if (diffPayload.is_binary) {
      return '<div class="empty-placeholder">二进制文件已变更（不展示逐行文本差异，请核对前后 BLAKE3 摘要与字节大小）</div>';
    }
    const rows = diffPayload.rows || [];
    if (rows.length === 0) {
      return '<div class="empty-placeholder">两侧文本内容完全一致（或均为空文件，无逐行文本差异）</div>';
    }

    const htmlRows = rows
      .map((r) => {
        const kind = r.change_kind || "equal";
        const lHas = r.left_lineno !== null && r.left_lineno !== undefined;
        const rHas = r.right_lineno !== null && r.right_lineno !== undefined;

        let lNumCls = "sbs-num";
        let lCodeCls = "sbs-code sbs-left-end";
        let lSign = " ";
        if (kind === "delete" || kind === "modify") {
          lNumCls += " sbs-num-del";
          lCodeCls += " sbs-cell-del";
          lSign = "-";
        } else if (!lHas) {
          lCodeCls += " sbs-cell-empty";
        }

        let rNumCls = "sbs-num";
        let rCodeCls = "sbs-code";
        let rSign = " ";
        if (kind === "add" || kind === "modify") {
          rNumCls += " sbs-num-add";
          rCodeCls += " sbs-cell-add";
          rSign = "+";
        } else if (!rHas) {
          rCodeCls += " sbs-cell-empty";
        }

        return `<tr>
          <td class="${lNumCls}">${lHas ? r.left_lineno : ""}</td>
          <td class="sbs-sign ${lHas && lSign === "-" ? "sbs-cell-del" : ""}">${lHas ? lSign : ""}</td>
          <td class="${lCodeCls}">${lHas ? escapeHtml(r.left_text ?? "") : ""}</td>
          <td class="${rNumCls}">${rHas ? r.right_lineno : ""}</td>
          <td class="sbs-sign ${rHas && rSign === "+" ? "sbs-cell-add" : ""}">${rHas ? rSign : ""}</td>
          <td class="${rCodeCls}">${rHas ? escapeHtml(r.right_text ?? "") : ""}</td>
        </tr>`;
      })
      .join("");

    const truncBanner = diffPayload.truncated
      ? '<div class="inline-alert">提示：文件较大，已对超出上限的行进行安全截断展示。</div>'
      : "";

    return `${truncBanner}
      <table class="sbs-diff-table" aria-label="左右双栏并排文本差异">
        <thead>
          <tr>
            <th class="sbs-col-num">行号</th>
            <th class="sbs-col-sign"></th>
            <th class="sbs-left-end">${escapeHtml(leftHeader || "修改前文本")}</th>
            <th class="sbs-col-num">行号</th>
            <th class="sbs-col-sign"></th>
            <th>${escapeHtml(rightHeader || "修改后文本")}</th>
          </tr>
        </thead>
        <tbody>${htmlRows}</tbody>
      </table>`;
  }

  function trustBadgeClass(level) {
    if (level === "L3") return "status-badge status-badge-l3";
    if (level === "L2") return "status-badge status-badge-l2";
    return "status-badge status-badge-l1";
  }

  /* =======================================================================
     视图 2：文件修改时间线与六要素归因 + 并排差异
     ======================================================================= */
  function populateTimelineFilterDropdowns(actors, sessions) {
    const fill = (selId, items, allLabel) => {
      const el = $(selId);
      const cur = el.value;
      const opts = [`<option value="">${allLabel}</option>`].concat(
        (items || []).map(
          (v) => `<option value="${escapeHtml(v)}"${v === cur ? " selected" : ""}>${escapeHtml(v)}</option>`
        )
      );
      el.innerHTML = opts.join("");
    };
    fill("tl-filter-actor", actors, "全部主体");
    fill("tl-filter-session", sessions, "全部会话");
  }

  function buildTimelineQueryParams(beforeSeq) {
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    params.set("limit", String(TIMELINE_PAGE_SIZE));
    const p = $("tl-filter-path").value.trim();
    const s = $("tl-filter-session").value.trim();
    const a = $("tl-filter-actor").value.trim();
    const op = $("tl-filter-op").value.trim();
    if (p) params.set("path", p);
    if (s) params.set("session", s);
    if (a) params.set("actor", a);
    if (op) params.set("op", op);
    if (beforeSeq !== undefined && beforeSeq !== null) {
      params.set("before_seq", String(beforeSeq));
    }
    return params;
  }

  function minEventSeq(list) {
    if (!list || !list.length) return null;
    let min = Number(list[0].seq);
    for (let i = 1; i < list.length; i += 1) {
      const s = Number(list[i].seq);
      if (s < min) min = s;
    }
    return min;
  }

  function applyTimelineEventsState(rawList, hasMore) {
    const bySeq = new Map();
    (rawList || []).forEach((ev) => {
      bySeq.set(Number(ev.seq), ev);
    });
    const deduped = Array.from(bySeq.values());
    state.timelineOldestSeq = minEventSeq(deduped);
    state.timelineHasMore = Boolean(hasMore && state.timelineOldestSeq !== null && state.timelineOldestSeq > 1);

    if ($("tl-sort-order").value === "asc") {
      deduped.sort((x, y) => x.seq - y.seq);
    } else {
      deduped.sort((x, y) => y.seq - x.seq);
    }
    state.events = deduped;

    const countLabel = state.timelineHasMore ? `${deduped.length}+ 条记录` : `${deduped.length} 条记录`;
    $("tl-count-label").textContent = countLabel;
    const moreWrap = $("timeline-load-more-wrap");
    if (moreWrap) {
      moreWrap.hidden = !state.timelineHasMore;
    }
  }

  async function loadTimeline(targetSeqToSelect) {
    const request = ++state.historyRequest;
    // A list refresh can fail. Keep any pending diff alive until the list
    // actually replaces it, and respect later manual comparisons.
    const diffAtStart = state.diffRequest;
    const params = buildTimelineQueryParams(null);

    try {
      const data = await apiRequest("/api/history?" + params.toString());
      if (request !== state.historyRequest) return;
      let accumulated = ((data && data.events) || []).slice();
      let oldest = minEventSeq(accumulated);
      let hasMore = accumulated.length >= TIMELINE_PAGE_SIZE && oldest !== null && oldest > 1;

      if (data.actors || data.sessions) {
        populateTimelineFilterDropdowns(data.actors, data.sessions);
      }

      const targetSeq =
        targetSeqToSelect !== undefined && targetSeqToSelect !== null ? Number(targetSeqToSelect) : null;
      if (targetSeq && !accumulated.some((e) => Number(e.seq) === targetSeq)) {
        let pagesFetched = 0;
        while (
          hasMore &&
          oldest !== null &&
          oldest > 1 &&
          !accumulated.some((e) => Number(e.seq) === targetSeq) &&
          pagesFetched < 4
        ) {
          const olderData = await apiRequest(
            "/api/history?" + buildTimelineQueryParams(oldest).toString()
          );
          if (request !== state.historyRequest) return;
          const olderEvents = (olderData && olderData.events) || [];
          pagesFetched += 1;
          if (!olderEvents.length) {
            hasMore = false;
            break;
          }
          accumulated = accumulated.concat(olderEvents);
          oldest = minEventSeq(accumulated);
          hasMore = olderEvents.length >= TIMELINE_PAGE_SIZE && oldest !== null && oldest > 1;
        }

        if (!accumulated.some((e) => Number(e.seq) === targetSeq) && targetSeq >= 1) {
          const targetedData = await apiRequest(
            "/api/history?" + buildTimelineQueryParams(targetSeq + 1).toString()
          );
          if (request !== state.historyRequest) return;
          const targetedEvents = (targetedData && targetedData.events) || [];
          if (targetedEvents.length) {
            accumulated = accumulated.concat(targetedEvents);
            oldest = minEventSeq(accumulated);
            hasMore =
              (hasMore || targetedEvents.length >= TIMELINE_PAGE_SIZE) &&
              oldest !== null &&
              oldest > 1;
          }
        }
      }

      applyTimelineEventsState(accumulated, hasMore);
      renderTimelineList();
      if (diffAtStart !== state.diffRequest) return;

      if (targetSeq !== null) {
        await selectTimelineEvent(targetSeq, "");
      } else if (state.selectedSeq && state.events.some((e) => e.seq === state.selectedSeq)) {
        await selectTimelineEvent(state.selectedSeq, "");
      } else if (state.events.length > 0) {
        await selectTimelineEvent(state.events[0].seq, "");
      } else {
        ++state.diffRequest;
        state.selectedSeq = null;
        $("diff-pane-title").textContent = "内容差异";
        $("diff-stats-summary").textContent = "";
        $("diff-attribution-card").innerHTML = '<div class="empty-placeholder"><svg width="34" height="34" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 5h7l2 2h9v13H3zM3 10h18"/></svg>当前筛选条件下无历史事件</div>';
        $("diff-sbs-container").innerHTML = '<div class="empty-placeholder">无差异可显示</div>';
        $("restore-delta-files-bar").hidden = true;
      }
    } catch (err) {
      if (request !== state.historyRequest) return;
      showToast("加载历史时间线失败：" + err.message, true);
    }
  }

  async function loadMoreTimeline() {
    if (
      state.timelineLoadingMore ||
      !state.timelineHasMore ||
      state.timelineOldestSeq === null ||
      state.timelineOldestSeq <= 1
    ) {
      return;
    }
    const btn = $("btn-tl-load-more");
    const request = state.historyRequest;
    state.timelineLoadingMore = true;
    if (btn) {
      btn.disabled = true;
      btn.textContent = "正在加载...";
    }
    try {
      const data = await apiRequest(
        "/api/history?" + buildTimelineQueryParams(state.timelineOldestSeq).toString()
      );
      const olderEvents = (data && data.events) || [];
      if (request !== state.historyRequest) return;
      const merged = state.events.concat(olderEvents);
      const oldest = minEventSeq(merged);
      const hasMore = olderEvents.length >= TIMELINE_PAGE_SIZE && oldest !== null && oldest > 1;
      applyTimelineEventsState(merged, hasMore);
      renderTimelineList();
    } catch (err) {
      showToast("加载更早历史事件失败：" + err.message, true);
    } finally {
      state.timelineLoadingMore = false;
      if (btn) {
        btn.disabled = false;
        btn.textContent = "加载更多历史";
      }
    }
  }

  function renderTimelineList() {
    const ul = $("timeline-list");
    if (!state.events.length) {
      ul.innerHTML = '<li class="empty-placeholder">暂无匹配的历史事件</li>';
      return;
    }
    ul.innerHTML = state.events
      .map((ev) => {
        const isSel = ev.seq === state.selectedSeq;
        const isCulprit = ev.seq === state.highlightedCulpritSeq;
        const cls =
          "timeline-item" +
          (isSel ? " selected" : "") +
          (isCulprit ? " culprit-highlight" : "");
        const pathDisp = ev.dst_path
          ? `${ev.rel_path} -> ${ev.dst_path}`
          : ev.rel_path || "(工作区级事件)";
        const cflBadge = ev.has_conflict
          ? '<span class="status-badge status-badge-open">含冲突副本</span>'
          : "";
        return `<li class="${cls}" data-op="${escapeHtml(ev.op)}" data-seq="${ev.seq}" role="button" aria-pressed="${isSel}" tabindex="0">
          <div class="tl-item-top">
            <span><span class="tl-seq">#${ev.seq}</span> <span class="tl-op-tag">${escapeHtml(ev.op_label_zh || ev.op)}</span></span>
            ${cflBadge}
            <time title="${escapeHtml(formatNsTimestamp(ev.timestamp_ns))}">${ev.timestamp_ns ? formatHHMMSS(new Date(ev.timestamp_ns / 1e6)) : ""}</time>
          </div>
          <div class="tl-path">${escapeHtml(pathDisp)}</div>
          <div class="tl-sub">
            <span>${escapeHtml(ev.actor_id || ev.session_id)}</span>
            <span aria-hidden="true">·</span>
            <span>${escapeHtml(ev.tool_name || ev.session_id)}</span>
          </div>
        </li>`;
      })
      .join("");
  }

  async function selectTimelineEvent(seq, optionalRestorePath) {
    const request = ++state.diffRequest;
    // Keep the list and keyboard focus intact when only the selection changes.
    const previous = document.querySelector("#timeline-list .selected");
    if (previous) {
      previous.classList.remove("selected", "culprit-highlight");
      previous.setAttribute("aria-pressed", "false");
    }
    state.selectedSeq = Number(seq);

    const activeItem = document.querySelector(`.timeline-item[data-seq="${state.selectedSeq}"]`);
    if (activeItem) {
      activeItem.classList.add("selected");
      activeItem.setAttribute("aria-pressed", "true");
    }
    $("restore-delta-files-bar").hidden = true;
    $("diff-attribution-card").textContent = "正在读取事件 #" + seq + "…";
    $("diff-sbs-container").textContent = "";
    $("diff-pane-title").textContent = "内容差异";
    $("diff-stats-summary").textContent = "";
    if (activeItem && state.highlightedCulpritSeq === state.selectedSeq) {
      activeItem.scrollIntoView({ block: "nearest", behavior: "smooth" });
    }

    const params = new URLSearchParams();
    params.set("branch", state.branch);
    params.set("seq", String(seq));
    if (optionalRestorePath) {
      params.set("path", optionalRestorePath);
    }

    try {
      const diff = await apiRequest("/api/diff?" + params.toString());
      if (request !== state.diffRequest) return;
      renderEventAttribution(diff);
      renderRestoreDeltasBar(seq, diff.restore_deltas || [], diff.selected_path || "");

      const bHash = shortHash(diff.before_meta && diff.before_meta.hash);
      const aHash = shortHash(diff.after_meta && diff.after_meta.hash);
      $("diff-pane-title").textContent = "内容差异";
      $("diff-stats-summary").innerHTML = `
        <span class="diff-pill-mod">修改 ${diff.modified_lines ?? 0} 行</span>
        <span class="diff-pill-add">+新增 ${diff.added_lines ?? 0} 行</span>
        <span class="diff-pill-del">-删除 ${diff.deleted_lines ?? 0} 行</span>`;
      $("diff-sbs-container").innerHTML = renderSideBySideTable(
        diff,
        `修改前文本 (${bHash})`,
        `修改后文本 (${aHash})`
      );
    } catch (err) {
      if (request !== state.diffRequest) return;
      $("diff-attribution-card").textContent = "未能读取此事件的差异，请重试。";
      showToast("加载事件差异失败：" + err.message, true);
    }
  }

  function renderEventAttribution(diff) {
    const a = diff.attribution;
    if (!a) {
      $("diff-attribution-card").innerHTML = `<div class="attr-title-row"><h3>跨版本并排差异对比：<code>${escapeHtml(diff.from_rev || "")}</code> → <code>${escapeHtml(diff.to_rev || "")}</code></h3></div>`;
      return;
    }
    const reasonHtml = a.audit_reason
      ? `<div class="muted-meta" style="margin-top:8px;">审计说明 / 备注：<code>${escapeHtml(a.audit_reason)}</code></div>`
      : "";
    const bHash = shortHash(diff.before_meta && diff.before_meta.hash);
    const aHash = shortHash(diff.after_meta && diff.after_meta.hash);

    $("diff-attribution-card").innerHTML = `
      <div class="attr-title-row">
        <h3><span class="tl-seq">#${a.seq}</span> <span class="tl-op-tag">${escapeHtml(a.op_label_zh || a.op)}</span> <code>${escapeHtml(diff.selected_path || a.rel_path || ".")}</code></h3>
        <span class="muted-meta">${escapeHtml(formatNsTimestamp(a.timestamp_ns))}</span>
      </div>
      <div class="attr-grid">
        <div class="attr-cell">
          <span class="attr-cell-label">操作主体</span>
          <span class="attr-cell-val mono">${escapeHtml(a.actor_id)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">所属会话</span>
          <span class="attr-cell-val mono">${escapeHtml(a.session_id)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">进程工具</span>
          <span class="attr-cell-val mono">${escapeHtml(a.tool_name)} (PID: ${a.pid}, PPID: ${a.ppid})</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">归因可信度</span>
          <span class="attr-cell-val"><span class="${trustBadgeClass(a.trust_level)}">${escapeHtml(a.trust_label_zh || a.trust_level)}</span></span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">证据来源</span>
          <span class="attr-cell-val">${escapeHtml(a.evidence_label_zh || a.evidence)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">合并次数与摘要</span>
          <span class="attr-cell-val mono">合并 ${a.coalesced_count} 次 · ${escapeHtml(bHash)} → ${escapeHtml(aHash)}</span>
        </div>
      </div>
      ${reasonHtml}`;
  }

  function renderRestoreDeltasBar(seq, deltas, selectedPath) {
    const bar = $("restore-delta-files-bar");
    if (!deltas || deltas.length <= 1) {
      bar.hidden = true;
      bar.innerHTML = "";
      return;
    }
    bar.hidden = false;
    bar.innerHTML =
      `<span class="muted-meta">本次恢复涉及 ${deltas.length} 个文件，点击切换对比：</span>` +
      deltas
        .map((p) => {
          const active = p === selectedPath ? " active" : "";
          return `<button type="button" class="btn btn-chip${active}" data-restore-seq="${seq}" data-restore-path="${escapeHtml(p)}">${escapeHtml(p)}</button>`;
        })
        .join("");
  }

  async function runCustomRevCompare() {
    const fromRev = $("rev-from-input").value.trim();
    const toRev = $("rev-to-input").value.trim() || "@work";
    const path = $("rev-path-input").value.trim();
    if (!fromRev) {
      showToast("请输入起始版本（如 @cp:名称 或 @seq:1）", true);
      return;
    }
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    const request = ++state.diffRequest;
    params.set("from", fromRev);
    params.set("to", toRev);
    if (path) params.set("path", path);

    try {
      const diff = await apiRequest("/api/diff?" + params.toString());
      if (request !== state.diffRequest) return;
      renderEventAttribution(diff);
      $("diff-stats-summary").textContent = "";
      const files = diff.changed_files || [];
      const bar = $("restore-delta-files-bar");
      if (files.length > 1) {
        bar.hidden = false;
        bar.innerHTML =
          `<span class="muted-meta">共 ${files.length} 个差异文件：</span>` +
          files
            .map((f) => {
              const active = f === diff.selected_path ? " active" : "";
              return `<button type="button" class="btn btn-chip${active}" data-rev-file="${escapeHtml(f)}">${escapeHtml(f)}</button>`;
            })
            .join("");
      } else {
        bar.hidden = true;
      }
      $("diff-pane-title").textContent = `${fromRev} → ${toRev} · ${diff.selected_path || "(无变更文件)"}`;
      $("diff-sbs-container").innerHTML = renderSideBySideTable(diff, fromRev, toRev);
    } catch (err) {
      if (request !== state.diffRequest) return;
      showToast("跨版本对比失败：" + err.message, true);
    }
  }

  /* =======================================================================
     视图 3：测试结果（Claim）与过期溯源页 + 点击“已过期”联动跳转时间线 Diff
     ======================================================================= */
  async function loadClaimsAndReadsets() {
    await Promise.all([loadClaims(), loadReadsets()]);
  }

  async function loadClaims() {
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    const st = $("claims-filter-status").value.trim();
    const sess = $("claims-filter-session").value.trim();
    if (st) params.set("status", st);
    if (sess) params.set("session", sess);

    try {
      const data = await apiRequest("/api/claims?" + params.toString());
      if (params.get("branch") !== state.branch) return;
      const claims = (data && data.claims) || [];
      const tbody = $("claims-tbody");
      if (!claims.length) {
        tbody.innerHTML = '<tr><td colspan="7" class="empty-cell">暂无匹配的测试结果或结论记录</td></tr>';
        return;
      }
      tbody.innerHTML = claims
        .map((c) => {
          const isStale = c.status === "Stale";
          const sr = c.stale_reason;
          const culpritSeq = sr && sr.culprit_seq ? sr.culprit_seq : null;

          const statusHtml = isStale
            ? `<button type="button" class="status-badge status-badge-stale ${culpritSeq ? "status-badge-clickable" : ""}" ${
                culpritSeq ? `data-jump-seq="${culpritSeq}" title="点击跳转查看事件 #${culpritSeq} 致失效差异"` : ""
              }>已过期 (Stale)</button>`
            : '<span class="status-badge status-badge-fresh">有效 (Fresh)</span>';

          let reasonCell = '<span class="muted-meta">所有绑定依赖文件均未变更</span>';
          if (isStale && sr) {
            const jumpBtn = culpritSeq
              ? `<div style="margin-top:6px;"><button type="button" class="btn btn-primary btn-sm" data-jump-seq="${culpritSeq}">查看致失效修改差异 (@#${culpritSeq})</button></div>`
              : "";
            const reverted = sr.content_reverted
              ? '<div class="muted-meta">内容已改回，但结论登记后文件被改动过</div>'
              : "";
            reasonCell = `<div>${escapeHtml(sr.cause_zh || "")}</div>${reverted}${jumpBtn}`;
          }

          const depsList = (c.deps || [])
            .map((d) => `<code>${escapeHtml(d.rel_path)}</code> (${escapeHtml(shortHash(d.bound_hash))})`)
            .join("<br>");

          return `<tr>
            <td class="mono"><strong>${escapeHtml(c.claim_id)}</strong><br><span class="muted-meta">@seq:${c.created_seq}</span></td>
            <td>${escapeHtml(c.kind_zh || c.kind)}</td>
            <td class="mono">${escapeHtml(c.session_id)}<br><span class="muted-meta">${escapeHtml(c.actor_id || "-")}</span></td>
            <td><strong>${escapeHtml(c.summary)}</strong></td>
            <td>${statusHtml}</td>
            <td>${(c.deps || []).length} 个文件<div class="muted-meta">${depsList}</div></td>
            <td>${reasonCell}</td>
          </tr>`;
        })
        .join("");
    } catch (err) {
      showToast("加载测试结论失败：" + err.message, true);
    }
  }

  async function loadReadsets() {
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    const sess = $("readsets-filter-session").value.trim();
    if (sess) params.set("session", sess);

    try {
      const data = await apiRequest("/api/readsets?" + params.toString());
      if (params.get("branch") !== state.branch) return;
      const entries = (data && data.entries) || [];
      const tbody = $("readsets-tbody");
      if (!entries.length) {
        tbody.innerHTML = '<tr><td colspan="8" class="empty-cell">当前分支暂无会话读取依赖记录</td></tr>';
        return;
      }
      tbody.innerHTML = entries
        .map((e) => {
          const fresh = e.status === "Fresh";
          const badge = fresh
            ? '<span class="status-badge status-badge-fresh">一致（有效）</span>'
            : '<span class="status-badge status-badge-stale">已变更（过期）</span>';
          return `<tr>
            <td class="mono"><strong>${escapeHtml(e.rel_path)}</strong></td>
            <td class="mono">${escapeHtml(e.session_id)}</td>
            <td class="mono">${escapeHtml(e.actor_id || "-")}</td>
            <td class="mono">${escapeHtml(e.last_tool_name || "-")}</td>
            <td><span class="${trustBadgeClass(e.trust_level)}">${escapeHtml(e.trust_level)}</span></td>
            <td class="mono">${escapeHtml(shortHash(e.content_hash))} <span class="muted-meta">(@#${e.first_seq})</span></td>
            <td class="mono">${escapeHtml(shortHash(e.current_hash))}</td>
            <td>${badge}</td>
          </tr>`;
        })
        .join("");
    } catch (err) {
      showToast("加载 ReadSet 明细失败：" + err.message, true);
    }
  }

  async function jumpToTimelineEvent(culpritSeq) {
    const seq = Number(culpritSeq);
    if (!seq) return;
    // 清空可能遮挡目标事件的筛选条件，切换到时间线页并高亮定位 @culprit_seq
    $("tl-filter-path").value = "";
    $("tl-filter-session").value = "";
    $("tl-filter-actor").value = "";
    $("tl-filter-op").value = "";
    state.highlightedCulpritSeq = seq;
    switchTab("timeline", false);
    await loadTimeline(seq);
    showToast(`已定位至致失效修改事件 #${seq}`, false);
  }

  /* =======================================================================
     视图 4：并发冲突副本检视与在线一键裁决 (prev / curr / base)
     ======================================================================= */
  async function loadConflicts() {
    const branch = state.branch;
    const params = new URLSearchParams();
    params.set("branch", branch);
    params.set("status", $("cfl-filter-status").value || "all");

    try {
      const data = await apiRequest("/api/conflicts?" + params.toString());
      if (branch !== state.branch) return;
      const list = (data && data.conflicts) || [];
      state.conflicts = list;
      $("cfl-count-label").textContent = `${list.length} 条记录`;
      renderConflictsList();

      if (state.selectedConflictId && list.some((c) => c.conflict_id === state.selectedConflictId)) {
        renderSelectedConflict(state.selectedConflictId);
      } else if (list.length > 0) {
        renderSelectedConflict(list[0].conflict_id);
      } else {
        state.selectedConflictId = null;
        $("conflict-header-card").innerHTML = '<div class="empty-placeholder">当前筛选条件下无并发写冲突记录</div>';
        $("conflict-actions-bar").hidden = true;
        $("cfl-diff-container").innerHTML = '<div class="empty-placeholder">无冲突副本可对比</div>';
      }
    } catch (err) {
      showToast("加载并发冲突失败：" + err.message, true);
    }
  }

  function renderConflictsList() {
    const ul = $("conflicts-list");
    if (!state.conflicts.length) {
      ul.innerHTML = '<li class="empty-placeholder">当前分支无并发写冲突</li>';
      return;
    }
    ul.innerHTML = state.conflicts
      .map((c) => {
        const isSel = c.conflict_id === state.selectedConflictId;
        const isOpen = c.status === "Open";
        const badge = isOpen
          ? '<span class="status-badge status-badge-open">待裁决</span>'
          : `<span class="status-badge status-badge-resolved">已裁决 (${escapeHtml(c.resolved_strategy || "-")})</span>`;
        return `<li class="timeline-item${isSel ? " selected" : ""}" data-conflict-id="${escapeHtml(c.conflict_id)}" tabindex="0">
          <div class="tl-item-top">
            <span class="tl-seq">${escapeHtml(c.conflict_id)} · @#${c.event_seq}</span>
            ${badge}
          </div>
          <div class="tl-path">${escapeHtml(c.rel_path)}</div>
          <div class="tl-sub">
            <span>前版(副本): <strong>${escapeHtml(c.prev_session || "-")}</strong></span>
            <span>当前主文件: <strong>${escapeHtml(c.curr_session)}</strong></span>
          </div>
        </li>`;
      })
      .join("");
  }

  function renderSelectedConflict(conflictId) {
    const c = state.conflicts.find((x) => x.conflict_id === conflictId);
    if (!c) return;
    state.selectedConflictId = conflictId;
    renderConflictsList();

    const isOpen = c.status === "Open";
    const sidecarStatus = c.sidecar_path
      ? `${c.sidecar_path}（${c.sidecar_exists_on_disk ? "磁盘副本存在" : "裁决后已自动清理"}）`
      : "(无旁路副本)";

    $("conflict-header-card").innerHTML = `
      <div class="attr-title-row">
        <h3>冲突 <code>${escapeHtml(c.conflict_id)}</code> · 路径 <code>${escapeHtml(c.rel_path)}</code></h3>
        <span class="status-badge ${isOpen ? "status-badge-open" : "status-badge-resolved"}">${
          isOpen ? "待裁决 (Open)" : `已裁决：保留 ${escapeHtml(c.resolved_strategy || "")} (@#${c.resolved_seq || "-"})`
        }</span>
      </div>
      <div class="attr-grid">
        <div class="attr-cell">
          <span class="attr-cell-label">被覆盖保护版本（前版 prev / 冲突副本）</span>
          <span class="attr-cell-val mono">会话 ${escapeHtml(c.prev_session || "-")} (${escapeHtml(c.prev_actor || "-")}) · ${escapeHtml(shortHash(c.prev_hash))}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">主文件当前版本（当前版 curr）</span>
          <span class="attr-cell-val mono">会话 ${escapeHtml(c.curr_session)} (${escapeHtml(c.curr_actor)}) · ${escapeHtml(shortHash(c.curr_hash))}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">冲突旁路副本文件 (sidecar)</span>
          <span class="attr-cell-val mono">${escapeHtml(sidecarStatus)}</span>
        </div>
      </div>`;

    $("conflict-actions-bar").hidden = false;
    $("btn-resolve-prev").disabled = !isOpen;
    $("btn-resolve-curr").disabled = !isOpen;
    $("btn-resolve-base").disabled = !isOpen;

    renderConflictBody(c);
  }

  function renderConflictBody(c) {
    $("btn-cfl-view-diff").classList.toggle("active", state.conflictViewMode === "diff");
    $("btn-cfl-view-base").classList.toggle("active", state.conflictViewMode === "base");

    if (state.conflictViewMode === "base") {
      $("cfl-diff-title").textContent = `共同打开基线版本 (base: ${shortHash(c.base_hash)})`;
      const baseText = c.base_text !== null && c.base_text !== undefined ? c.base_text : "(基线时文件尚不存在或无文本内容)";
      $("cfl-diff-container").innerHTML = `<pre style="margin:0;padding:14px;font-size:12.5px;white-space:pre-wrap;">${escapeHtml(baseText)}</pre>`;
    } else {
      $("cfl-diff-title").textContent = `被覆盖保护的冲突副本（左：prev · 会话 ${c.prev_session || "-"}） vs 主文件当前内容（右：curr · 会话 ${c.curr_session}）`;
      $("cfl-diff-container").innerHTML = renderSideBySideTable(
        {
          is_binary: Boolean(c.is_binary),
          truncated: false,
          rows: c.sidecar_diff_rows || [],
        },
        `被覆盖冲突副本 prev (${c.prev_session || "-"})`,
        `主文件当前内容 curr (${c.curr_session})`
      );
    }
  }

  async function resolveSelectedConflict(keepStrategy) {
    if (!state.selectedConflictId) return;
    const labelMap = {
      prev: "保留被覆盖副本（前版 prev）",
      curr: "保留主文件当前版（curr）",
      base: "回退至共同基线（base）",
    };
    try {
      const res = await apiRequest("/api/conflicts/resolve", {
        method: "POST",
        body: {
          branch: state.branch,
          target: state.selectedConflictId,
          keep: keepStrategy,
          force: false,
        },
      });
      const sidecarMsg = res.removed_sidecar ? `，已自动清理副本 ${res.removed_sidecar}` : "";
      showToast(`冲突 ${res.conflict_id} 已完成裁决（${labelMap[keepStrategy]}，审计事件 #${res.audit_seq}${sidecarMsg}）`, false);
      await Promise.all([pollOverview(), loadConflicts()]);
    } catch (err) {
      showToast("冲突裁决失败：" + err.message, true);
    }
  }

  /* =======================================================================
     视图 5：检查点差异预览恢复与一致性自检 (fsck)
     ======================================================================= */
  async function loadCheckpoints() {
    const branch = state.branch;
    try {
      const data = await apiRequest("/api/checkpoints?branch=" + encodeURIComponent(branch));
      if (branch !== state.branch) return;
      const list = (data && data.checkpoints) || [];
      const tbody = $("checkpoints-tbody");
      if (!list.length) {
        tbody.innerHTML = '<tr><td colspan="5" class="empty-cell">当前分支暂无命名检查点，可在上方创建</td></tr>';
        return;
      }
      tbody.innerHTML = list
        .slice()
        .reverse()
        .map((cp) => {
          return `<tr>
            <td class="mono"><strong>${escapeHtml(cp.name)}</strong></td>
            <td class="mono">@seq:${cp.seq}</td>
            <td class="mono">${escapeHtml(shortHash(cp.tree_root))}</td>
            <td>${escapeHtml(cp.note || "-")}</td>
            <td>
              <button type="button" class="btn btn-secondary btn-sm" data-preview-cp="${escapeHtml(cp.name)}">恢复前核对差异</button>
            </td>
          </tr>`;
        })
        .join("");
    } catch (err) {
      showToast("加载检查点列表失败：" + err.message, true);
    }
  }

  async function createCheckpoint(ev) {
    ev.preventDefault();
    const name = $("cp-name-input").value.trim();
    const note = $("cp-note-input").value.trim();
    if (!name) return;

    try {
      const res = await apiRequest("/api/checkpoints", {
        method: "POST",
        body: {
          branch: state.branch,
          name,
          note: note || null,
        },
      });
      const cp = res.checkpoint || res;
      $("cp-name-input").value = "";
      $("cp-note-input").value = "";
      showToast(`已创建检查点 "${cp.name}"（事件序号 @seq:${cp.seq}）`, false);
      await Promise.all([pollOverview(), loadCheckpoints()]);
    } catch (err) {
      showToast("创建检查点失败：" + err.message, true);
    }
  }

  // 作废当前预览并丢弃仍在途的预览响应；重新预览成功之前不能提交恢复
  function invalidateRestorePreview() {
    state.restorePreview = null;
    state.restorePreviewRequest += 1;
    $("btn-confirm-restore").disabled = true;
  }

  function closeRestorePreview() {
    invalidateRestorePreview();
    $("restore-preview-panel").hidden = true;
  }

  async function previewCheckpointRestore(cpName) {
    closeRestorePreview();
    const request = state.restorePreviewRequest;
    const branch = state.branch;
    $("restore-error-box").hidden = true;
    $("restore-force-checkbox").checked = false;

    const params = new URLSearchParams();
    params.set("branch", branch);
    params.set("preview_cp", cpName);

    try {
      const data = await apiRequest("/api/checkpoints?" + params.toString());
      if (request !== state.restorePreviewRequest) return;
      const files = data?.affected_files;
      if (!Array.isArray(files) || files.some((file) => typeof file?.rel_path !== "string" || !file.rel_path)) {
        throw new Error("恢复预览缺少有效的文件清单，请重新预览。");
      }
      if (data.branch !== branch || data.preview_cp !== cpName ||
          typeof data.preview_token !== "string" || !data.preview_token.trim()) {
        throw new Error("恢复预览与所选分支或检查点不符，或缺少校验令牌，请重新预览。");
      }
      $("restore-preview-title").textContent = `将分支 "${branch}" 恢复至检查点 "${cpName}" 前核对受影响文件（共 ${files.length} 项变更）`;
      const tbody = $("restore-preview-tbody");
      if (!files.length) {
        tbody.innerHTML = '<tr><td colspan="4" class="empty-cell">当前工作树与该检查点完全一致（0 个文件受影响，执行恢复将仅记录审计确认事件）</td></tr>';
      } else {
        tbody.innerHTML = files
          .map((f) => {
            return `<tr>
              <td class="mono"><strong>${escapeHtml(f.rel_path)}</strong></td>
              <td>${escapeHtml(f.delta_kind_zh)}</td>
              <td class="mono">${formatBytes(f.before_size)}</td>
              <td class="mono">${formatBytes(f.after_size)}</td>
            </tr>`;
          })
          .join("");
      }
      state.restorePreview = { branch, cpName, token: data.preview_token };
      $("btn-confirm-restore").disabled = state.restoreBusy;
      $("restore-preview-panel").hidden = false;
    } catch (err) {
      if (request !== state.restorePreviewRequest) return;
      showToast("预览检查点差异失败：" + err.message, true);
    }
  }

  async function confirmExecuteRestore() {
    // 只提交屏幕上这份预览的分支与检查点，不读取当前页面状态
    const preview = state.restorePreview;
    if (!preview || state.restoreBusy || preview.branch !== state.branch) return;
    state.restoreBusy = true;
    const force = $("restore-force-checkbox").checked;
    const errBox = $("restore-error-box");
    errBox.hidden = true;
    $("btn-confirm-restore").disabled = true;

    try {
      const rep = await apiRequest("/api/restore", {
        method: "POST",
        body: {
          branch: preview.branch,
          rev: preview.cpName,
          paths: [],
          force,
          preview_token: preview.token,
        },
      });
      if (state.restorePreview === preview) closeRestorePreview();
      showToast(
        `已将分支 "${preview.branch}" 安全恢复至 "${preview.cpName}"（还原 ${rep.restored_files} 个文件，删除 ${rep.deleted_files} 个多余文件，审计事件 #${rep.audit_seq}）`,
        false
      );
      await Promise.all([pollOverview(), loadCheckpoints()]);
    } catch (err) {
      if (state.restorePreview === preview) {
        errBox.textContent = err.message;
        errBox.hidden = false;
        if (err.payload && err.payload.code === "PREVIEW_STALE") {
          invalidateRestorePreview();
        } else {
          $("btn-confirm-restore").disabled = false;
        }
      }
      showToast("恢复受阻：" + err.message, true);
    } finally {
      state.restoreBusy = false;
      $("btn-confirm-restore").disabled = !state.restorePreview;
    }
  }

  async function runFsck(incremental, verifyContent) {
    const card = $("fsck-result-card");
    card.innerHTML = '<div class="empty-placeholder">正在执行存储一致性自检，请稍候...</div>';
    try {
      const rep = await apiRequest("/api/fsck", {
        method: "POST",
        timeoutMs: 25000,
        body: {
          branch: state.branch,
          incremental: Boolean(incremental),
          verify_content: Boolean(verifyContent),
        },
      });
      const okBadge = rep.ok
        ? '<span class="status-badge status-badge-fresh">一致性巡检通过 (OK)</span>'
        : '<span class="status-badge status-badge-stale">检出一致性错误 (FAILED)</span>';

      const incText = rep.incremental_used
        ? `已启用水位线增量（基线 @seq:${rep.watermark_seq ?? 0}）`
        : rep.incremental_requested
          ? "首次/无可用水位线，已平滑执行全量扫描"
          : "全量扫描模式";

      const modeMap = {
        online_verify: "挂载态在线只读巡检 (online_verify)",
        offline_check: "离线只读检查 (offline_check)",
        offline_repair: "离线自愈与水位线推进 (offline_repair)",
      };
      const wal = rep.wal || rep.wal_report || {};
      const cas = rep.cas || rep.cas_report || {};
      const elapsed = rep.elapsed_ms ?? rep.duration_ms ?? 0;

      const errHtml =
        rep.errors && rep.errors.length
          ? `<div class="inline-alert inline-alert-error" style="margin-top:10px;"><strong>错误明细：</strong><br>${rep.errors.map(escapeHtml).join("<br>")}</div>`
          : "";
      const warnHtml =
        rep.warnings && rep.warnings.length
          ? `<div class="muted-meta" style="margin-top:8px;">提示信息：${rep.warnings.map(escapeHtml).join("；")}</div>`
          : "";

      card.innerHTML = `
        <div class="attr-title-row">
          <h3>分支 <code>${escapeHtml(rep.branch)}</code> 一致性巡检报告</h3>
          ${okBadge}
        </div>
        <div class="fsck-kv-grid">
          <div class="attr-cell">
            <span class="attr-cell-label">巡检执行模式</span>
            <span class="attr-cell-val">${escapeHtml(modeMap[rep.mode] || rep.mode)}</span>
          </div>
          <div class="attr-cell">
            <span class="attr-cell-label">增量水位线状态</span>
            <span class="attr-cell-val">${escapeHtml(incText)}</span>
          </div>
          <div class="attr-cell">
            <span class="attr-cell-label">本次扫描 WAL 帧数 / 有效字节</span>
            <span class="attr-cell-val mono">${wal.frames ?? 0} 帧（${formatBytes(wal.valid_len ?? 0)}）</span>
          </div>
          <div class="attr-cell">
            <span class="attr-cell-label">CAS 引用核验 / 内容重算校验</span>
            <span class="attr-cell-val mono">引用 ${cas.referenced_hashes ?? 0} · 重算哈希 ${cas.objects_verified ?? 0} · 不符 ${cas.hash_mismatches ?? 0}</span>
          </div>
          <div class="attr-cell">
            <span class="attr-cell-label">悬空 CAS 引用数 (dangling_refs)</span>
            <span class="attr-cell-val mono">${rep.dangling_refs ?? 0}</span>
          </div>
          <div class="attr-cell">
            <span class="attr-cell-label">巡检总耗时</span>
            <span class="attr-cell-val mono">${elapsed} ms</span>
          </div>
        </div>
        ${errHtml}
        ${warnHtml}`;
    } catch (err) {
      card.innerHTML = `<div class="inline-alert inline-alert-error">自检执行失败：${escapeHtml(err.message)}</div>`;
    }
  }

  /* =======================================================================
     视图 6：分支合并的预览与执行
     ======================================================================= */
  const MERGE_KIND_ZH = {
    text: "两边改了相同的行",
    binary: "两边都改了，且不能按文本合并",
    both_added: "两边都新增了它，内容不同",
    type: "类型被改变",
    mode: "两边改成了不同的权限",
    symlink_target: "两边改了符号链接的目标",
    both_renamed: "两边改成了不同的名字",
    same_path: "两个不同的文件会落在这里",
    not_a_directory: "一边是文件，另一边是有内容的目录",
    ignore_rules: "两边的 .epochfsignore 对这个路径的规则不同",
    invalid_json: "两边都是有效的 JSON，合并后却不是",
  };
  // 与 core 的 ConflictKind::can_be_resolved_by_choice 一致
  const MERGE_NO_CHOICE = ["same_path", "not_a_directory", "ignore_rules"];

  function mergeConflictText(c) {
    if (c.kind === "deleted_and_changed") {
      return c.deleted_by_source ? "源分支删除了它，目标分支改了它" : "源分支改了它，目标分支删除了它";
    }
    if (c.kind === "content_unavailable") return "内容取不回来：" + c.reason;
    return MERGE_KIND_ZH[c.kind] || c.kind;
  }

  function mergeRefusalText(r) {
    switch (r && r.code) {
      case "needs_v3":
        return "只有 v3 格式的工作区可以合并。";
      case "same_branch":
        return "源分支和目标分支相同。";
      case "criss_cross":
        return "两个分支有多个最近的共同版本，无法确定各自改了什么。";
      case "unrelated":
        return "两个分支没有共同版本。";
      case "open_conflicts_in_source":
        return "源分支还有未解决的并发写冲突，请先裁决：";
      case "open_files_in_source":
        return "源分支有打开且未保存完的文件，请先关闭：";
      case "reintroduces":
        return "目标分支曾用恢复撤掉以下改动，合并会把它们带回来。确实需要时，勾选“允许带回”后重新预览：";
      case "target_not_ready":
        return r.reason;
      case "plan_changed":
        return "预览之后分支又有变化，没有执行合并。请重新预览并核对。";
      default:
        return (r && r.code) || "原因未知";
    }
  }

  function mergeNoticeText(n) {
    switch (n.kind) {
      case "left_in_old_directory":
        return `${n.path} 留在 ${n.old_dir}，另一边已把该目录改名为 ${n.new_dir}`;
      case "regenerate_lock_file":
        return `两边都改了 ${n.path}，请重新生成它`;
      case "unknown_merge_driver":
        return `${n.path} 指定了 EpochFS 没有的合并方式“${n.driver}”，已按文本合并`;
      case "stale_resolution":
        return `${n.path} 的选择是针对其他版本作出的，没有采用`;
      case "unused_resolution":
        return `${n.path} 的选择没有用到`;
      default:
        return `${n.kind} ${n.path || ""}`;
    }
  }

  // 作废屏幕上的预览，并丢弃仍在途的响应；重新预览成功之前不能确认
  function invalidateMergePreview() {
    state.mergePreview = null;
    state.mergeRequest += 1;
    $("btn-merge-execute").disabled = true;
    $("merge-confirm-bar").hidden = true;
  }

  function resetMergeResult() {
    invalidateMergePreview();
    $("merge-result").innerHTML = '<div class="empty-placeholder">设置已改变，请点击“预览合并”。</div>';
  }

  // 合并进行中不能改表单，否则结果会被当作过期而看不到
  function setMergeBusy(busy) {
    ["btn-merge-preview", "merge-source", "merge-target", "merge-reintroduce"].forEach((id) => {
      $(id).disabled = busy;
    });
    $("merge-run-test").disabled = busy || !state.mergeTestCommand;
  }

  function mergeAlertBox(kind, text) {
    return `<div class="inline-alert inline-alert-${kind}">${escapeHtml(text)}</div>`;
  }

  async function loadMergeTab() {
    await loadBranches();
    const fill = (id, fallback) => {
      const sel = $(id);
      const keep = state.branches.includes(sel.value) ? sel.value : fallback;
      sel.innerHTML = state.branches
        .map((b) => `<option value="${escapeHtml(b)}"${b === keep ? " selected" : ""}>${escapeHtml(b)}</option>`)
        .join("");
    };
    const target = state.branches.includes("main") ? "main" : state.branches[0];
    fill("merge-target", target);
    fill("merge-source", state.branches.find((b) => b !== target) || target);
    try {
      const data = await apiRequest("/api/merge");
      state.mergeTestCommand = data.test_command || null;
      setMergeBusy($("btn-merge-preview").disabled);
      $("merge-test-info").innerHTML = state.mergeTestCommand
        ? `确认合并时一定会运行测试：<code>${escapeHtml(state.mergeTestCommand)}</code>`
        : "没有配置测试。启动工作台时加 <code>--merge-test \"&lt;命令&gt;\"</code> 才能运行测试；出于安全考虑，不能在网页里填写命令。";
      // 页面刷新后，仍在进行的合并要看得到结果
      if (data.job && data.job.state === "running" && !$("btn-merge-preview").disabled) {
        invalidateMergePreview();
        await followMergeJob(data.job, null, state.mergeRequest);
      }
    } catch (err) {
      showToast("读取合并状态失败：" + err.message, true);
    }
  }

  function mergeBody() {
    const resolve = [];
    const union = [];
    state.mergeChoices.forEach((v, path) => {
      if (v.choice === "union") union.push(path);
      else resolve.push({ path, choice: v.choice, token: v.token });
    });
    return {
      source: $("merge-source").value,
      target: $("merge-target").value,
      union,
      resolve,
      allow_reintroduce: $("merge-reintroduce").checked,
    };
  }

  async function previewMerge() {
    invalidateMergePreview();
    const body = mergeBody();
    await startMergeJob(
      "/api/merge/preview",
      Object.assign({ run_test: $("merge-run-test").checked }, body),
      body
    );
  }

  async function executeMerge() {
    // 只提交屏幕上这份预览，不读取表单的当前值
    const preview = state.mergePreview;
    if (!preview) return;
    invalidateMergePreview();
    await startMergeJob(
      "/api/merge/execute",
      Object.assign({ plan_token: preview.token }, preview.body),
      preview.body
    );
  }

  async function startMergeJob(path, payload, body) {
    const request = state.mergeRequest;
    setMergeBusy(true);
    try {
      const started = await apiRequest(path, { method: "POST", body: payload, timeoutMs: 15000 });
      if (request !== state.mergeRequest) return;
      await followMergeJob(started.job, body, request);
    } catch (err) {
      if (request !== state.mergeRequest) return;
      setMergeBusy(false);
      const unknown = err.status
        ? ""
        : "。没有收到工作台的答复，不能确定是否已经开始；请重新预览，显示“无需合并”就说明已经合入";
      $("merge-result").innerHTML = mergeAlertBox("error", err.message + unknown);
    }
  }

  async function followMergeJob(job, body, request) {
    const doing = job.action === "execute" ? "合并" : "预览";
    setMergeBusy(true);
    $("merge-result").innerHTML = `<div class="empty-placeholder">正在${doing} ${escapeHtml(job.source)} → ${escapeHtml(job.target)}，有测试时可能需要较长时间...</div>`;
    let current = job;
    while (current && current.state === "running") {
      await new Promise((resolve) => setTimeout(resolve, 400));
      if (request !== state.mergeRequest) return;
      try {
        current = (await apiRequest("/api/merge")).job;
      } catch (_err) {
        // 断线由顶部横幅提示；恢复后继续查询
      }
      if (request !== state.mergeRequest) return;
    }
    setMergeBusy(false);
    if (!current || current.id !== job.id || current.action !== job.action) {
      $("merge-result").innerHTML = mergeAlertBox("error", `${doing}的结果已经查不到了。请重新预览，显示“无需合并”就说明已经合入。`);
    } else if (current.state === "failed") {
      $("merge-result").innerHTML = mergeAlertBox("error", `${doing}出错：${current.error}`);
    } else {
      renderMergeReport(current.report, body);
      if (current.action === "execute") pollOverview();
    }
  }

  function renderMergeReport(rep, body) {
    const src = rep.source.branch;
    const dst = rep.target.branch;
    const unresolved = rep.conflicts.length;
    const banner = {
      ready: ["ok", `可以合并：${src} → ${dst}，将改动 ${rep.changed_paths.length} 个路径。目前没有合并。`],
      merged: ["ok", `已合并：${src} → ${dst}，改动 ${rep.changed_paths.length} 个路径，事件 #${rep.merge_seq}。`],
      up_to_date: ["ok", `无需合并：${dst} 已包含 ${src} 的全部改动。`],
      conflict: ["error", `有 ${unresolved} 处冲突，没有合并。${dst} 没有变化。`],
      test_failed: ["error", `测试未通过，没有合并。${dst} 没有变化。`],
      refused: ["error", "没有合并：" + mergeRefusalText(rep.refusal)],
      target_busy: ["error", `没有合并：分支一直在变化，尝试 ${rep.attempts} 次后停止。`],
    }[rep.status] || ["error", "未知状态：" + rep.status];

    const parts = [`<div id="merge-status" data-status="${escapeHtml(rep.status)}">${mergeAlertBox(...banner)}</div>`];
    const list = (paths) => `<ul class="merge-list">${paths.map((p) => `<li class="mono">${escapeHtml(p)}</li>`).join("")}</ul>`;
    const block = (title, html) => parts.push(`<section class="merge-block"><h3>${title}</h3>${html}</section>`);

    if (rep.refusal && rep.refusal.paths) parts.push(list(rep.refusal.paths));
    if (rep.status === "refused" && rep.refusal && rep.refusal.code === "plan_changed") {
      parts.push('<button type="button" class="btn btn-primary" data-merge-again>重新预览</button>');
    }
    if (rep.base) {
      const at = (v) => `<code>${escapeHtml(v.branch)}@seq:${v.seq}</code>`;
      parts.push(`<p class="muted-meta">源版本 ${at(rep.source)} · 目标版本 ${at(rep.target)} · 共同版本 ${at(rep.base)}</p>`);
    }
    if (unresolved) block("冲突", renderMergeConflicts(rep));
    const union = body ? body.union : [];
    if (rep.base && (rep.resolved.length || union.length)) {
      const zh = { source: "采用源分支", target: "采用目标分支", base: "采用共同版本", file: "采用指定内容" };
      block(
        "已按你的选择处理",
        list(
          rep.resolved
            .map((r) => `${r.rel_path}：${zh[r.choice] || r.choice}`)
            .concat(union.map((p) => `${p}：冲突处两边的行都保留`))
        ) +
          (body && rep.status !== "merged" ? '<p><button type="button" class="btn btn-secondary btn-sm" data-merge-forget>清除选择并重新预览</button></p>' : "")
      );
    }
    // 有冲突时，提醒和测试都要等冲突解决后才有意义，与命令行一致
    if (rep.base && !unresolved) {
      block("接口变化提醒", renderMergeAlerts(rep));
      block("测试", renderMergeTest(rep));
    }
    if (rep.notices.length) block("注意", list(rep.notices.map(mergeNoticeText)));
    if (rep.reintroduced.length) block(`${escapeHtml(dst)} 曾用恢复撤掉、这次会带回来的改动`, list(rep.reintroduced));
    if (rep.not_brought_back.length) block(`${escapeHtml(dst)} 以前合并后单独恢复过、这次不会重新带入的路径`, list(rep.not_brought_back));
    if (rep.kept_dirs.length) block("源分支删除了、但因为里面有被忽略的文件而保留的目录", list(rep.kept_dirs));
    if (rep.text_merged.length) block("两边都改过、已按行合并的文件", list(rep.text_merged));
    if (rep.changed_paths.length) block(`目标分支${rep.status === "merged" ? "已" : "将"}改动的路径（${rep.changed_paths.length}）`, list(rep.changed_paths));
    if (rep.undo_revision) {
      block("撤销", `<p>在终端运行 <code>epochfs restore ${escapeHtml(rep.undo_revision)} --branch ${escapeHtml(dst)}</code>。${escapeHtml(dst)} 从现在起的新提交也会一并撤掉。</p>`);
    }
    $("merge-result").innerHTML = parts.join("");

    if (rep.status === "ready" && rep.plan_token && body) {
      state.mergePreview = { body, token: rep.plan_token };
      const test = state.mergeTestCommand ? "确认后先运行测试，通过才会合并。" : "没有配置测试，合并前不会运行测试。";
      $("merge-confirm-text").textContent = `将 ${src} 合入 ${dst}。${test}`;
      $("btn-merge-execute").disabled = false;
      $("merge-confirm-bar").hidden = false;
    } else if (rep.status === "ready") {
      parts.push(mergeAlertBox("warn", "这次预览是在页面刷新前开始的，请重新预览后再确认。"));
      $("merge-result").innerHTML = parts.join("");
    }
  }

  function renderMergeConflicts(rep) {
    const texts = new Map((rep.conflict_texts || []).map((t) => [t.path, t]));
    const items = rep.conflicts.map((c, i) => {
      const chosen = state.mergeChoices.get(c.path);
      const isText = c.kind === "text";
      const option = (value, label) =>
        `<label class="checkbox-label"><input type="radio" name="merge-choice-${i}" value="${value}" data-merge-path="${escapeHtml(c.path)}" data-merge-token="${escapeHtml(c.token)}"${chosen && chosen.token === c.token && chosen.choice === value ? " checked" : ""}> <span>${label}</span></label>`;
      const choices = MERGE_NO_CHOICE.includes(c.kind)
        ? '<p class="muted-meta">这种冲突不能靠选择一边解决，请在分支里修改后重新预览。</p>'
        : `<fieldset class="merge-choices" aria-label="${escapeHtml(c.path)} 的处理方式">
            ${option("source", "整个文件采用源分支")}
            ${option("target", "整个文件采用目标分支")}
            ${option("base", "退回共同版本")}
            ${isText ? option("union", "冲突处两边的行都保留") : ""}
          </fieldset>`;
      const hint = c.only_insertions ? "<p>两边都只是新增行，例如更新日志。如果都要，可选“两边的行都保留”。</p>" : "";
      const text = texts.get(c.path);
      return `<div class="merge-item" data-merge-conflict="${escapeHtml(c.path)}">
        <strong class="mono">${escapeHtml(c.path)}</strong>：${escapeHtml(mergeConflictText(c))}
        ${hint}${text ? renderMarkedText(text) : isText ? '<p class="muted-meta">冲突较多，这个文件的内容没有显示。</p>' : ""}${choices}</div>`;
    });
    return (
      items.join("") +
      `<p class="muted-meta">需要改写内容时，可先把 ${escapeHtml(rep.target.branch)} 合入 ${escapeHtml(rep.source.branch)}，在那里改好并测试，再回来合并。</p>
      <button type="button" class="btn btn-primary" data-merge-again>按以上选择重新预览</button>`
    );
  }

  function renderMarkedText(t) {
    let side = "";
    const lines = t.text.replace(/\n$/, "").split("\n").map((line) => {
      let cls = side;
      if (line.startsWith("<<<<<<< ")) {
        cls = "merge-line-mark";
        side = "merge-line-target";
      } else if (side === "merge-line-target" && line.replace(/\r$/, "") === "=======") {
        cls = "merge-line-mark";
        side = "merge-line-source";
      } else if (side && line.startsWith(">>>>>>> ")) {
        cls = "merge-line-mark";
        side = "";
      }
      return `<span class="${cls}">${escapeHtml(line) || " "}</span>`;
    });
    const cut = t.truncated ? '<p class="muted-meta">内容较长，后面的部分没有显示。</p>' : "";
    return `<div class="merge-text" tabindex="0" role="region" aria-label="${escapeHtml(t.path)} 的冲突内容">${lines.join("")}</div>${cut}`;
  }

  function renderMergeAlerts(rep) {
    const complete = rep.readset_coverage === "complete";
    const items = rep.alerts.map((a) => {
      const remover = a.removed_by_source ? rep.source.branch : rep.target.branch;
      const user = a.removed_by_source ? rep.target.branch : rep.source.branch;
      const reads = rep.stale_reads.filter((r) => r.path === a.removed_in);
      const evidence = reads.map((r) => {
        const when = r.first_read_ns > 0 ? formatNsTimestamp(r.first_read_ns) : "时间未知";
        const shared = r.shared_session ? "（多个 Claude 共用这个会话，无法区分）" : "";
        return `<li>会话 <code>${escapeHtml(r.session_id)}</code>（${escapeHtml(r.branch)}）读过旧版本，首次读取：${escapeHtml(when)}${shared}</li>`;
      });
      if (!complete) {
        evidence.push(`<li><strong>无法确认</strong>${reads.length ? "是否还有其他会话" : "是否有会话"}读过旧版本：读取记录不完整</li>`);
      } else if (!reads.length) {
        evidence.push("<li>读取记录完整，没有写过代码的会话读过旧版本</li>");
      }
      const more = [];
      if (a.still_elsewhere === true) more.push(`${remover} 的其他文件里仍有这个名字，可能只是移动了。`);
      if (a.language_unverified) more.push("这项检查没有在该语言上试验过。");
      return `<div class="merge-item" data-merge-alert="${escapeHtml(a.name)}">
        <strong class="mono">${escapeHtml(a.name)}</strong> 已从 ${escapeHtml(remover)} 的 <code>${escapeHtml(a.removed_in)}</code> 里消失，但 ${escapeHtml(user)} 的新代码用到了它：<code>${escapeHtml(a.used_in)}</code> 第 ${a.lines.slice(0, 5).join("、")} 行
        ${more.length ? `<p>${escapeHtml(more.join(""))}</p>` : ""}
        <p>读取证据：</p><ul class="merge-list">${evidence.join("")}</ul></div>`;
    });
    if (!items.length) {
      items.push('<p>没有发现一边删掉、另一边新用到的名字。</p>');
      if (!complete) items.push('<p>读取记录不完整，<strong>无法确认</strong>有没有会话读过已被改动的旧版本。</p>');
    }
    if (rep.alerts_not_checked.length) {
      items.push(`<p>以下文件无法检查：${rep.alerts_not_checked.map((p) => `<code>${escapeHtml(p)}</code>`).join("、")}</p>`);
    }
    items.push('<p class="muted-meta">这项检查发现不了“名字没变、行为变了”的情况，只有测试能发现。</p>');
    return items.join("");
  }

  function renderMergeTest(rep) {
    const t = rep.test;
    if (!t) return mergeAlertBox("warn", "未运行测试");
    if (t.passed) return mergeAlertBox("ok", "通过：" + t.command);
    const how = t.exit_code !== null ? `退出码 ${t.exit_code}` : t.timed_out ? "超时" : "被终止";
    const copy = t.copy ? `<p>测试用的副本保留到下次合并：<code>${escapeHtml(t.copy)}</code></p>` : "";
    return `${mergeAlertBox("error", `失败（${how}）：${t.command}`)}${copy}<p class="muted-meta">测试的输出在运行 epochfs ui 的终端里。</p>`;
  }

  /* =======================================================================
     页签切换与全局事件绑定
     ======================================================================= */
  function switchTab(tabName, shouldLoad) {
    state.activeTab = tabName;
    $("view-title").textContent = $("tab-btn-" + tabName).querySelector("span").textContent;
    $("btn-toggle-compare").hidden = tabName !== "timeline";
    document.querySelectorAll(".main-tab-btn").forEach((btn) => {
      const isAct = btn.getAttribute("data-tab") === tabName;
      btn.classList.toggle("active", isAct);
      btn.tabIndex = isAct ? 0 : -1;
      btn.setAttribute("aria-selected", isAct ? "true" : "false");
    });
    ["timeline", "claims", "conflicts", "checkpoints", "merge"].forEach((name) => {
      const panel = $("panel-" + name);
      if (panel) panel.hidden = name !== tabName;
    });
    if (shouldLoad !== false) {
      refreshActiveTab();
    }
  }

  function refreshActiveTab() {
    if (state.activeTab === "timeline") {
      loadTimeline();
    } else if (state.activeTab === "claims") {
      loadClaimsAndReadsets();
    } else if (state.activeTab === "conflicts") {
      loadConflicts();
    } else if (state.activeTab === "checkpoints") {
      loadCheckpoints();
    } else if (state.activeTab === "merge") {
      loadMergeTab();
    }
  }

  function bindEvents() {
    const tabButtons = Array.from(document.querySelectorAll(".main-tab-btn"));
    tabButtons.forEach((btn, idx) => {
      btn.addEventListener("click", () => {
        state.highlightedCulpritSeq = null;
        switchTab(btn.getAttribute("data-tab"), true);
      });
      btn.addEventListener("keydown", (e) => {
        if (
          e.key !== "ArrowRight" &&
          e.key !== "ArrowLeft" &&
          e.key !== "ArrowDown" &&
          e.key !== "ArrowUp" &&
          e.key !== "Home" &&
          e.key !== "End"
        ) {
          return;
        }
        e.preventDefault();
        let nextIdx = idx;
        if (e.key === "ArrowRight" || e.key === "ArrowDown") {
          nextIdx = (idx + 1) % tabButtons.length;
        } else if (e.key === "ArrowLeft" || e.key === "ArrowUp") {
          nextIdx = (idx - 1 + tabButtons.length) % tabButtons.length;
        } else if (e.key === "Home") {
          nextIdx = 0;
        } else if (e.key === "End") {
          nextIdx = tabButtons.length - 1;
        }
        const targetBtn = tabButtons[nextIdx];
        if (targetBtn) {
          state.highlightedCulpritSeq = null;
          switchTab(targetBtn.getAttribute("data-tab"), true);
          targetBtn.focus();
        }
      });
    });

    const narrow = window.matchMedia?.("(max-width: 1080px)");
    const orient = () => document.querySelector(".main-tabs-bar").setAttribute(
      "aria-orientation", narrow.matches ? "horizontal" : "vertical"
    );
    if (narrow) {
      narrow.addEventListener("change", orient);
      orient();
    }
    $("btn-toggle-compare").addEventListener("click", () => {
      const panel = $("compare-panel");
      panel.hidden = !panel.hidden;
      $("btn-toggle-compare").setAttribute("aria-expanded", String(!panel.hidden));
      if (!panel.hidden) $("rev-from-input").focus();
    });
    const expand = $("diff-expand");
    const setWide = (wide) => {
      $("panel-timeline").classList.toggle("wide", wide);
      expand.setAttribute("aria-pressed", String(wide));
      expand.title = wide ? "返回变更列表" : "展开差异";
      expand.setAttribute("aria-label", expand.title);
    };
    expand.addEventListener("click", () => {
      const wide = expand.getAttribute("aria-pressed") !== "true";
      setWide(wide);
      const target = wide ? $("diff-attribution-card") : $("timeline-list");
      target.scrollIntoView({ block: "nearest" });
    });
    document.addEventListener("keydown", (event) => {
      if (event.key === "Escape" && state.activeTab === "timeline") setWide(false);
    });
    const menu = document.querySelector(".mount-picker");
    document.addEventListener("click", (event) => {
      if (!menu.contains(event.target)) menu.open = false;
    });
    document.addEventListener("keydown", (event) => {
      if (event.key === "Escape" && menu.open) {
        menu.open = false;
        menu.querySelector("summary").focus();
      }
    });

    $("branch-select").addEventListener("change", async (e) => {
      state.branch = e.target.value || "main";
      ++state.historyRequest;
      ++state.diffRequest;
      state.events = [];
      state.selectedSeq = null;
      state.highlightedCulpritSeq = null;
      state.selectedConflictId = null;
      state.conflicts = [];
      closeRestorePreview();
      if (!$("btn-merge-preview").disabled) resetMergeResult();
      $("timeline-list").textContent = "";
      $("diff-attribution-card").textContent = "";
      $("diff-sbs-container").textContent = "";
      $("diff-stats-summary").textContent = "";
      $("restore-delta-files-bar").hidden = true;
      $("conflict-actions-bar").hidden = true;
      $("checkpoints-tbody").textContent = "";
      $("tl-filter-session").value = "";
      $("tl-filter-actor").value = "";
      refreshActiveTab();
      await pollOverview();
    });

    $("btn-refresh-now").addEventListener("click", async () => {
      await loadBranches();
      await pollOverview();
      refreshActiveTab();
    });

    $("btn-reconnect").addEventListener("click", async () => {
      await loadBranches();
      await pollOverview();
    });

    $("metric-card-conflicts").addEventListener("click", () => switchTab("conflicts", true));
    $("metric-card-claims").addEventListener("click", () => switchTab("claims", true));

    // 视图 2 事件
    $("btn-tl-apply").addEventListener("click", () => loadTimeline());
    $("tl-sort-order").addEventListener("change", () => {
      if (state.events.length > 0) {
        applyTimelineEventsState(state.events, state.timelineHasMore);
        renderTimelineList();
      } else {
        loadTimeline();
      }
    });
    const loadMoreBtn = $("btn-tl-load-more");
    if (loadMoreBtn) {
      loadMoreBtn.addEventListener("click", loadMoreTimeline);
    }
    $("btn-tl-reset").addEventListener("click", () => {
      $("tl-filter-path").value = "";
      $("tl-filter-session").value = "";
      $("tl-filter-actor").value = "";
      $("tl-filter-op").value = "";
      state.highlightedCulpritSeq = null;
      loadTimeline();
    });
    $("tl-filter-path").addEventListener("keydown", (e) => {
      if (e.key === "Enter") loadTimeline();
    });
    $("btn-rev-compare").addEventListener("click", runCustomRevCompare);

    $("timeline-list").addEventListener("click", (e) => {
      const li = e.target.closest(".timeline-item[data-seq]");
      if (li) {
        state.highlightedCulpritSeq = null;
        selectTimelineEvent(Number(li.getAttribute("data-seq")), "");
      }
    });
    $("timeline-list").addEventListener("keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") {
        const li = e.target.closest(".timeline-item[data-seq]");
        if (li) {
          e.preventDefault();
          selectTimelineEvent(Number(li.getAttribute("data-seq")), "");
        }
      }
    });

    $("restore-delta-files-bar").addEventListener("click", (e) => {
      const rBtn = e.target.closest("button[data-restore-seq]");
      if (rBtn) {
        selectTimelineEvent(
          Number(rBtn.getAttribute("data-restore-seq")),
          rBtn.getAttribute("data-restore-path") || ""
        );
        return;
      }
      const fBtn = e.target.closest("button[data-rev-file]");
      if (fBtn) {
        $("rev-path-input").value = fBtn.getAttribute("data-rev-file") || "";
        runCustomRevCompare();
      }
    });

    // 视图 3 事件（含点击“已过期”跳转到致失效事件并排差异）
    $("btn-claims-refresh").addEventListener("click", loadClaims);
    $("claims-filter-status").addEventListener("change", loadClaims);
    $("btn-readsets-refresh").addEventListener("click", loadReadsets);
    $("claims-tbody").addEventListener("click", (e) => {
      const jumpTrigger = e.target.closest("[data-jump-seq]");
      if (jumpTrigger) {
        jumpToTimelineEvent(Number(jumpTrigger.getAttribute("data-jump-seq")));
      }
    });

    // 视图 4 事件
    $("cfl-filter-status").addEventListener("change", loadConflicts);
    $("btn-cfl-refresh").addEventListener("click", loadConflicts);
    $("conflicts-list").addEventListener("click", (e) => {
      const li = e.target.closest(".timeline-item[data-conflict-id]");
      if (li) renderSelectedConflict(li.getAttribute("data-conflict-id"));
    });
    $("btn-resolve-prev").addEventListener("click", () => resolveSelectedConflict("prev"));
    $("btn-resolve-curr").addEventListener("click", () => resolveSelectedConflict("curr"));
    $("btn-resolve-base").addEventListener("click", () => resolveSelectedConflict("base"));
    $("btn-cfl-view-diff").addEventListener("click", () => {
      state.conflictViewMode = "diff";
      const c = state.conflicts.find((x) => x.conflict_id === state.selectedConflictId);
      if (c) renderConflictBody(c);
    });
    $("btn-cfl-view-base").addEventListener("click", () => {
      state.conflictViewMode = "base";
      const c = state.conflicts.find((x) => x.conflict_id === state.selectedConflictId);
      if (c) renderConflictBody(c);
    });

    // 视图 5 事件
    $("form-create-checkpoint").addEventListener("submit", createCheckpoint);
    $("checkpoints-tbody").addEventListener("click", (e) => {
      const pBtn = e.target.closest("button[data-preview-cp]");
      if (pBtn) previewCheckpointRestore(pBtn.getAttribute("data-preview-cp"));
    });
    $("btn-close-preview").addEventListener("click", closeRestorePreview);
    $("btn-confirm-restore").addEventListener("click", confirmExecuteRestore);
    $("btn-fsck-incremental").addEventListener("click", () => runFsck(true, false));
    $("btn-fsck-full").addEventListener("click", () => runFsck(false, true));

    // 视图 6 事件：改动表单或裁决后，屏幕上的预览作废
    $("form-merge").addEventListener("submit", (e) => {
      e.preventDefault();
      previewMerge();
    });
    ["merge-source", "merge-target"].forEach((id) =>
      $(id).addEventListener("change", () => {
        state.mergeChoices.clear();
        resetMergeResult();
      })
    );
    ["merge-run-test", "merge-reintroduce"].forEach((id) =>
      $(id).addEventListener("change", resetMergeResult)
    );
    $("merge-result").addEventListener("change", (e) => {
      const radio = e.target.closest("input[data-merge-path]");
      if (!radio) return;
      invalidateMergePreview();
      state.mergeChoices.set(radio.dataset.mergePath, {
        choice: radio.value,
        token: radio.dataset.mergeToken,
      });
    });
    $("merge-result").addEventListener("click", (e) => {
      if (e.target.closest("[data-merge-again]")) {
        previewMerge();
      } else if (e.target.closest("[data-merge-forget]")) {
        state.mergeChoices.clear();
        previewMerge();
      }
    });
    $("btn-merge-execute").addEventListener("click", executeMerge);
  }

  async function bootstrap() {
    bindEvents();
    await loadBranches();
    await Promise.all([pollOverview(), loadTimeline()]);
    // Keep background tabs idle and never pile up polling requests on slow workspaces.
    const tick = async () => {
      if (document.hidden || state.pendingPoll) return;
      state.pendingPoll = pollOverview();
      try {
        await state.pendingPoll;
      } finally {
        state.pendingPoll = null;
      }
    };
    document.addEventListener("visibilitychange", tick);
    state.pollTimer = setInterval(tick, POLL_INTERVAL_MS);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bootstrap);
  } else {
    bootstrap();
  }
})();
