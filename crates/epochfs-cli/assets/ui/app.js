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
    previewCheckpointName: null,
    restorePreviewReqSeq: 0,
    confirmedRestorePreview: null,
    restoreSubmitInFlight: false,
    pollTimer: null,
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
        data = text ? JSON.parse(text) : {};
      } catch (_e) {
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
      const prev = state.branch;
      sel.innerHTML = list
        .map((b) => {
          const tag = b.is_mounted ? " (已挂载)" : "";
          const selected = b.branch_id === prev ? " selected" : "";
          return `<option value="${escapeHtml(b.branch_id)}"${selected}>${escapeHtml(b.branch_id + tag)}</option>`;
        })
        .join("");
      if (!list.some((b) => b.branch_id === prev)) {
        state.branch = list[0].branch_id;
        sel.value = state.branch;
      }
    } catch (_err) {
      // 由 overview 轮询统一接管断线横幅
    }
  }

  async function pollOverview() {
    try {
      const q = "?branch=" + encodeURIComponent(state.branch);
      const ov = await apiRequest("/api/overview" + q);
      state.lastSuccessTimeStr = formatHHMMSS(new Date());
      $("last-refresh-time").textContent = state.lastSuccessTimeStr;
      setDisconnectedState(false);

      $("ov-workspace-id").textContent = ov.workspace_id || "-";
      const statusEl = $("ov-mount-status");
      const views = ov.views || [];
      if (ov.daemon_online) {
        statusEl.className = "status-badge status-badge-online";
        statusEl.textContent = `在线挂载（${views.length} 个活跃视图）`;
      } else {
        statusEl.className = "status-badge status-badge-offline";
        statusEl.textContent = "离线审阅模式（未挂载）";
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
      $("ov-coalesce-sub").textContent = `写合并折叠比：${Number(st.coalescing_ratio ?? 1).toFixed(2)}x（原始写 ${st.raw_write_ops ?? 0} 次）`;

      if (st.dedup_saving_pct !== null && st.dedup_saving_pct !== undefined) {
        $("ov-dedup-pct").textContent = Number(st.dedup_saving_pct).toFixed(2) + "%";
      } else {
        $("ov-dedup-pct").textContent = "N/A";
      }
      $("ov-cas-sub").textContent = `CAS 对象：${st.cas_objects ?? 0} 个（${formatBytes(st.cas_physical_bytes ?? 0)}）`;

      if (ov.daemon_online) {
        const avgMs = Number(st.lock_wait_avg_ms ?? 0).toFixed(3);
        const maxMs = Number(st.lock_wait_max_ms ?? 0).toFixed(3);
        const avgUs = Number(st.lock_wait_avg_us ?? 0).toFixed(1);
        const maxUs = Number(st.lock_wait_max_us ?? 0).toFixed(1);
        $("ov-lock-wait").textContent = `${avgMs} / ${maxMs} ms`;
        $("ov-lock-sub").textContent = `${avgUs} / ${maxUs} µs · 获取 ${st.lock_acquire_count ?? 0} 次 · 争用 ${st.lock_contended_count ?? 0} 次`;
      } else {
        $("ov-lock-wait").textContent = "离线 (0 / 0 ms)";
        $("ov-lock-sub").textContent = "挂载后实时采集守护进程锁等待耗时";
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
      setDisconnectedState(true);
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
    const params = buildTimelineQueryParams(null);

    try {
      const data = await apiRequest("/api/history?" + params.toString());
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

      if (targetSeq !== null) {
        await selectTimelineEvent(targetSeq, "");
      } else if (state.selectedSeq && state.events.some((e) => e.seq === state.selectedSeq)) {
        await selectTimelineEvent(state.selectedSeq, "");
      } else if (state.events.length > 0) {
        await selectTimelineEvent(state.events[0].seq, "");
      } else {
        $("diff-attribution-card").innerHTML = '<div class="empty-placeholder">当前筛选条件下无历史事件</div>';
        $("diff-sbs-container").innerHTML = '<div class="empty-placeholder">无差异可显示</div>';
        $("restore-delta-files-bar").hidden = true;
      }
    } catch (err) {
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
        return `<li class="${cls}" data-seq="${ev.seq}" tabindex="0">
          <div class="tl-item-top">
            <span><span class="tl-seq">#${ev.seq}</span> <span class="tl-op-tag">${escapeHtml(ev.op_label_zh || ev.op)}</span></span>
            ${cflBadge}
          </div>
          <div class="tl-path">${escapeHtml(pathDisp)}</div>
          <div class="tl-sub">
            <span>会话: <strong>${escapeHtml(ev.session_id)}</strong></span>
            <span>PID: <strong>${ev.pid}</strong></span>
            <span class="${trustBadgeClass(ev.trust_level)}">${escapeHtml(ev.trust_level)} ${escapeHtml(ev.evidence_label_zh || ev.evidence)}</span>
          </div>
        </li>`;
      })
      .join("");
  }

  async function selectTimelineEvent(seq, optionalRestorePath) {
    state.selectedSeq = Number(seq);
    renderTimelineList();

    const activeItem = document.querySelector(`.timeline-item[data-seq="${state.selectedSeq}"]`);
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
      renderEventAttribution(diff);
      renderRestoreDeltasBar(seq, diff.restore_deltas || [], diff.selected_path || "");

      const bHash = shortHash(diff.before_meta && diff.before_meta.hash);
      const aHash = shortHash(diff.after_meta && diff.after_meta.hash);
      $("diff-pane-title").textContent = `事件 #${seq} 并排差异 · ${diff.selected_path || (diff.attribution && diff.attribution.rel_path) || "(全局事件)"}`;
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
        <h3>事件 #${a.seq} · ${escapeHtml(a.op_label_zh || a.op)} <code>${escapeHtml(a.rel_path || ".")}</code></h3>
        <span class="muted-meta">提交时间：${escapeHtml(formatNsTimestamp(a.timestamp_ns))}</span>
      </div>
      <div class="attr-grid">
        <div class="attr-cell">
          <span class="attr-cell-label">1. 操作主体 (Actor)</span>
          <span class="attr-cell-val mono">${escapeHtml(a.actor_id)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">2. 所属会话 (Session)</span>
          <span class="attr-cell-val mono">${escapeHtml(a.session_id)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">3. 进程工具与 PID（同 PID 区分依据）</span>
          <span class="attr-cell-val mono">${escapeHtml(a.tool_name)} (PID: ${a.pid}, PPID: ${a.ppid})</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">4. 归因可信等级</span>
          <span class="attr-cell-val"><span class="${trustBadgeClass(a.trust_level)}">${escapeHtml(a.trust_label_zh || a.trust_level)}</span></span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">5. 归因证据来源</span>
          <span class="attr-cell-val">${escapeHtml(a.evidence_label_zh || a.evidence)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">6. 写合并次数与内容摘要</span>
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
    params.set("from", fromRev);
    params.set("to", toRev);
    if (path) params.set("path", path);

    try {
      const diff = await apiRequest("/api/diff?" + params.toString());
      renderEventAttribution(diff);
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
            reasonCell = `<div>${escapeHtml(sr.cause_zh || "")}</div>${jumpBtn}`;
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
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    params.set("status", $("cfl-filter-status").value || "all");

    try {
      const data = await apiRequest("/api/conflicts?" + params.toString());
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
    state.selectedConflictId = conflictId;
    renderConflictsList();
    const c = state.conflicts.find((x) => x.conflict_id === conflictId);
    if (!c) return;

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
    try {
      const data = await apiRequest("/api/checkpoints?branch=" + encodeURIComponent(state.branch));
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

  function clearConfirmedRestorePreview(hidePanel) {
    state.restorePreviewReqSeq = (state.restorePreviewReqSeq || 0) + 1;
    state.confirmedRestorePreview = null;
    state.previewCheckpointName = null;
    const confirmBtn = $("btn-confirm-restore");
    if (confirmBtn) confirmBtn.disabled = true;
    if (hidePanel) {
      const panel = $("restore-preview-panel");
      if (panel) panel.hidden = true;
    }
  }

  async function previewCheckpointRestore(cpName) {
    const reqSeq = (state.restorePreviewReqSeq || 0) + 1;
    state.restorePreviewReqSeq = reqSeq;
    const reqBranch = state.branch;
    const reqTarget = String(cpName || "").trim();
    const reqMode = "checkpoint";
    const reqPaths = Object.freeze([]);

    state.confirmedRestorePreview = null;
    state.previewCheckpointName = null;
    const confirmBtn = $("btn-confirm-restore");
    if (confirmBtn) confirmBtn.disabled = true;
    $("restore-error-box").hidden = true;
    $("restore-force-checkbox").checked = false;
    $("restore-preview-title").textContent = `正在加载分支 "${reqBranch}" 检查点 "${reqTarget}" 的恢复差异预览...`;
    $("restore-preview-tbody").innerHTML =
      '<tr><td colspan="4" class="empty-cell">正在获取恢复差异预览，确认按钮已暂时禁用...</td></tr>';
    $("restore-preview-panel").hidden = false;

    const params = new URLSearchParams();
    params.set("branch", reqBranch);
    params.set("preview_cp", reqTarget);

    try {
      const data = await apiRequest("/api/checkpoints?" + params.toString());
      if (reqSeq !== state.restorePreviewReqSeq || state.branch !== reqBranch) {
        return;
      }
      const files = (data && data.affected_files) || [];
      state.confirmedRestorePreview = Object.freeze({
        branch: reqBranch,
        target: reqTarget,
        mode: reqMode,
        paths: reqPaths,
      });
      state.previewCheckpointName = reqTarget;
      $("restore-preview-title").textContent = `恢复分支 "${reqBranch}" 至检查点 "${reqTarget}" 前核对受影响文件（共 ${files.length} 项变更）`;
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
      $("restore-preview-panel").hidden = false;
      if (confirmBtn) confirmBtn.disabled = Boolean(state.restoreSubmitInFlight);
    } catch (err) {
      if (reqSeq !== state.restorePreviewReqSeq || state.branch !== reqBranch) {
        return;
      }
      state.confirmedRestorePreview = null;
      state.previewCheckpointName = null;
      if (confirmBtn) confirmBtn.disabled = true;
      $("restore-preview-tbody").innerHTML = "";
      $("restore-preview-title").textContent = `分支 "${reqBranch}" 检查点 "${reqTarget}" 预览加载失败`;
      const errBox = $("restore-error-box");
      errBox.textContent = "预览检查点差异失败：" + err.message;
      errBox.hidden = false;
      $("restore-preview-panel").hidden = false;
      showToast("预览检查点差异失败：" + err.message, true);
    }
  }

  async function confirmExecuteRestore() {
    const confirmed = state.confirmedRestorePreview;
    if (!confirmed || state.restoreSubmitInFlight) return;
    if (state.branch !== confirmed.branch) {
      clearConfirmedRestorePreview(true);
      showToast("分支已切换，请重新预览差异后再确认恢复", true);
      return;
    }
    const force = $("restore-force-checkbox").checked;
    const errBox = $("restore-error-box");
    const confirmBtn = $("btn-confirm-restore");
    errBox.hidden = true;
    state.restoreSubmitInFlight = true;
    if (confirmBtn) confirmBtn.disabled = true;

    try {
      const rep = await apiRequest("/api/restore", {
        method: "POST",
        body: {
          branch: confirmed.branch,
          rev: confirmed.target,
          target: confirmed.target,
          mode: confirmed.mode,
          paths: Array.from(confirmed.paths),
          force,
        },
      });
      clearConfirmedRestorePreview(true);
      showToast(
        `已安全恢复分支 "${confirmed.branch}" 至 "${confirmed.target}"（还原 ${rep.restored_files} 个文件，删除 ${rep.deleted_files} 个多余文件，审计事件 #${rep.audit_seq}）`,
        false
      );
      await Promise.all([pollOverview(), loadCheckpoints()]);
    } catch (err) {
      errBox.textContent = err.message;
      errBox.hidden = false;
      showToast("恢复受阻：" + err.message, true);
    } finally {
      state.restoreSubmitInFlight = false;
      if (confirmBtn) {
        confirmBtn.disabled = !state.confirmedRestorePreview;
      }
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
     页签切换与全局事件绑定
     ======================================================================= */
  function switchTab(tabName, shouldLoad) {
    state.activeTab = tabName;
    document.querySelectorAll(".main-tab-btn").forEach((btn) => {
      const isAct = btn.getAttribute("data-tab") === tabName;
      btn.classList.toggle("active", isAct);
      btn.setAttribute("aria-selected", isAct ? "true" : "false");
    });
    ["timeline", "claims", "conflicts", "checkpoints"].forEach((name) => {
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
          e.key !== "Home" &&
          e.key !== "End"
        ) {
          return;
        }
        e.preventDefault();
        let nextIdx = idx;
        if (e.key === "ArrowRight") {
          nextIdx = (idx + 1) % tabButtons.length;
        } else if (e.key === "ArrowLeft") {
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

    $("branch-select").addEventListener("change", async (e) => {
      state.branch = e.target.value || "main";
      state.selectedSeq = null;
      state.selectedConflictId = null;
      clearConfirmedRestorePreview(true);
      await pollOverview();
      refreshActiveTab();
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
    $("btn-close-preview").addEventListener("click", () => {
      clearConfirmedRestorePreview(true);
    });
    const confirmBtn = $("btn-confirm-restore");
    if (confirmBtn) {
      confirmBtn.disabled = true;
      confirmBtn.addEventListener("click", confirmExecuteRestore);
    }
    $("btn-fsck-incremental").addEventListener("click", () => runFsck(true, false));
    $("btn-fsck-full").addEventListener("click", () => runFsck(false, true));
  }

  async function bootstrap() {
    bindEvents();
    await loadBranches();
    await pollOverview();
    await loadTimeline();
    state.pollTimer = setInterval(pollOverview, POLL_INTERVAL_MS);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bootstrap);
  } else {
    bootstrap();
  }
})();
