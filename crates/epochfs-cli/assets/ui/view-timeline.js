/* 变更时间线:历史事件列表、单个事件的归因和差异、任意两版本对比。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, region, toast, state } = UI;

  const TIMELINE_PAGE_SIZE = 250;
  const FILTERS = ["tl-filter-path", "tl-filter-session", "tl-filter-actor", "tl-filter-op"];
  const diffHtml = UI.diff.html;
  let listRegion;

  const own = {
    events: [],
    timelineHasMore: false,
    timelineOldestSeq: null,
    timelineLoadingMore: false,
    selectedSeq: null,
    highlightedCulpritSeq: null,
    historyRequest: 0,
    diffRequest: 0,
  };

  function populateTimelineFilterDropdowns(actors, sessions) {
    const fill = (selId, items, allLabel) => {
      const el = $(selId);
      const cur = el.value;
      const opts = [`<option value="">${allLabel}</option>`].concat(
        (items || []).map(
          (v) => `<option value="${esc(v)}"${v === cur ? " selected" : ""}>${esc(v)}</option>`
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
    own.timelineOldestSeq = minEventSeq(deduped);
    own.timelineHasMore = Boolean(hasMore && own.timelineOldestSeq !== null && own.timelineOldestSeq > 1);

    if ($("tl-sort-order").value === "asc") {
      deduped.sort((x, y) => x.seq - y.seq);
    } else {
      deduped.sort((x, y) => y.seq - x.seq);
    }
    own.events = deduped;

    const countLabel = own.timelineHasMore ? `${deduped.length}+ 条记录` : `${deduped.length} 条记录`;
    $("tl-count-label").textContent = countLabel;
    const moreWrap = $("timeline-load-more-wrap");
    if (moreWrap) {
      moreWrap.hidden = !own.timelineHasMore;
    }
  }

  async function loadTimeline(targetSeqToSelect) {
    const request = ++own.historyRequest;
    listRegion.loading("正在读取历史…");
    // A list refresh can fail. Keep any pending diff alive until the list
    // actually replaces it, and respect later manual comparisons.
    const diffAtStart = own.diffRequest;
    const params = buildTimelineQueryParams(null);

    try {
      const data = await api("/api/history?" + params.toString());
      if (request !== own.historyRequest) return;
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
          const olderData = await api(
            "/api/history?" + buildTimelineQueryParams(oldest).toString()
          );
          if (request !== own.historyRequest) return;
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
          const targetedData = await api(
            "/api/history?" + buildTimelineQueryParams(targetSeq + 1).toString()
          );
          if (request !== own.historyRequest) return;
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
      if (diffAtStart !== own.diffRequest) return;

      if (targetSeq !== null) {
        await selectTimelineEvent(targetSeq, "");
      } else if (own.selectedSeq && own.events.some((e) => e.seq === own.selectedSeq)) {
        await selectTimelineEvent(own.selectedSeq, "");
      } else if (own.events.length > 0) {
        await selectTimelineEvent(own.events[0].seq, "");
      } else {
        ++own.diffRequest;
        own.selectedSeq = null;
        $("diff-pane-title").textContent = "内容差异";
        $("diff-stats-summary").textContent = "";
        $("diff-attribution-card").innerHTML = '<div class="empty-placeholder">没有可显示的事件</div>';
        $("diff-sbs-container").innerHTML = '<div class="empty-placeholder">无差异可显示</div>';
        $("restore-delta-files-bar").hidden = true;
      }
    } catch (err) {
      if (request !== own.historyRequest) return;
      listRegion.error("历史记录", err, () => loadTimeline(targetSeqToSelect));
    }
  }

  async function loadMoreTimeline() {
    if (
      own.timelineLoadingMore ||
      !own.timelineHasMore ||
      own.timelineOldestSeq === null ||
      own.timelineOldestSeq <= 1
    ) {
      return;
    }
    const btn = $("btn-tl-load-more");
    const request = own.historyRequest;
    own.timelineLoadingMore = true;
    if (btn) {
      btn.disabled = true;
      btn.textContent = "正在加载...";
    }
    try {
      const data = await api(
        "/api/history?" + buildTimelineQueryParams(own.timelineOldestSeq).toString()
      );
      const olderEvents = (data && data.events) || [];
      if (request !== own.historyRequest) return;
      const merged = own.events.concat(olderEvents);
      const oldest = minEventSeq(merged);
      const hasMore = olderEvents.length >= TIMELINE_PAGE_SIZE && oldest !== null && oldest > 1;
      applyTimelineEventsState(merged, hasMore);
      renderTimelineList();
    } catch (err) {
      toast("加载更早历史事件失败：" + err.message, true);
    } finally {
      own.timelineLoadingMore = false;
      if (btn) {
        btn.disabled = false;
        btn.textContent = "加载更多历史";
      }
    }
  }

  function renderTimelineList() {
    const ul = $("timeline-list");
    if (!own.events.length) {
      ul.innerHTML = "";
      const filtered = FILTERS.some((id) => $(id).value.trim());
      listRegion.empty(
        filtered
          ? { title: "没有符合筛选条件的事件", action: { label: "清除筛选", run: resetFilters } }
          : { title: "还没有历史事件", hint: "挂载工作区并修改文件后，改动会出现在这里。", cmd: `epochfs mount --workspace ${state.overview?.workspace_id || "<工作区>"} --mountpoint <目录>` }
      );
      return;
    }
    listRegion.ready();
    ul.innerHTML = own.events
      .map((ev) => {
        const isSel = ev.seq === own.selectedSeq;
        const isCulprit = ev.seq === own.highlightedCulpritSeq;
        const cls =
          "timeline-item" +
          (isSel ? " selected" : "") +
          (isCulprit ? " culprit-highlight" : "");
        const pathDisp = ev.dst_path
          ? `${ev.rel_path} -> ${ev.dst_path}`
          : ev.rel_path || "(工作区级事件)";
        const cflBadge = ev.has_conflict
          ? '<span class="badge need">含冲突副本</span>'
          : "";
        return `<div class="${cls}" data-op="${esc(ev.op)}" data-seq="${ev.seq}" role="button" aria-pressed="${isSel}" tabindex="0">
          <div class="tl-item-top">
            <span><span class="tl-seq">#${ev.seq}</span> <span class="tl-op-tag">${esc(ev.op_label_zh || ev.op)}</span></span>
            ${cflBadge}
            <time title="${esc(fmt.datetime(ev.timestamp_ns))}">${ev.timestamp_ns ? fmt.hms(ev.timestamp_ns) : ""}</time>
          </div>
          <div class="tl-path">${esc(pathDisp)}</div>
          <div class="tl-sub">
            <span>${esc(ev.actor_id || ev.session_id)}</span>
            <span aria-hidden="true">·</span>
            <span>${esc(ev.tool_name || ev.session_id)}</span>
          </div>
        </div>`;
      })
      .join("");
  }

  async function selectTimelineEvent(seq, optionalRestorePath) {
    const request = ++own.diffRequest;
    // Keep the list and keyboard focus intact when only the selection changes.
    const previous = document.querySelector("#timeline-list .selected");
    if (previous) {
      previous.classList.remove("selected", "culprit-highlight");
      previous.setAttribute("aria-pressed", "false");
    }
    own.selectedSeq = Number(seq);

    const activeItem = document.querySelector(`.timeline-item[data-seq="${own.selectedSeq}"]`);
    if (activeItem) {
      activeItem.classList.add("selected");
      activeItem.setAttribute("aria-pressed", "true");
    }
    $("restore-delta-files-bar").hidden = true;
    $("diff-attribution-card").textContent = "正在读取事件 #" + seq + "…";
    $("diff-sbs-container").textContent = "";
    $("diff-pane-title").textContent = "内容差异";
    $("diff-stats-summary").textContent = "";
    if (activeItem && own.highlightedCulpritSeq === own.selectedSeq) {
      activeItem.scrollIntoView({ block: "nearest", behavior: "smooth" });
    }

    const params = new URLSearchParams();
    params.set("branch", state.branch);
    params.set("seq", String(seq));
    if (optionalRestorePath) {
      params.set("path", optionalRestorePath);
    }

    try {
      const diff = await api("/api/diff?" + params.toString());
      if (request !== own.diffRequest) return;
      renderEventAttribution(diff);
      renderRestoreDeltasBar(seq, diff.restore_deltas || [], diff.selected_path || "");

      const bHash = fmt.hash(diff.before_meta && diff.before_meta.hash);
      const aHash = fmt.hash(diff.after_meta && diff.after_meta.hash);
      $("diff-pane-title").textContent = "内容差异";
      $("diff-stats-summary").innerHTML = `
        <span class="diff-pill-mod">修改 ${diff.modified_lines ?? 0} 行</span>
        <span class="diff-pill-add">+新增 ${diff.added_lines ?? 0} 行</span>
        <span class="diff-pill-del">-删除 ${diff.deleted_lines ?? 0} 行</span>`;
      $("diff-sbs-container").innerHTML = diffHtml(diff, { left: `修改前文本 (${bHash})`, right: `修改后文本 (${aHash})` });
    } catch (err) {
      if (request !== own.diffRequest) return;
      $("diff-attribution-card").textContent = "未能读取此事件的差异，请重试。";
      toast("加载事件差异失败：" + err.message, true);
    }
  }

  function renderEventAttribution(diff) {
    const a = diff.attribution;
    if (!a) {
      $("diff-attribution-card").innerHTML = `<div class="attr-title-row"><h3>跨版本并排差异对比：<code>${esc(diff.from_rev || "")}</code> → <code>${esc(diff.to_rev || "")}</code></h3></div>`;
      return;
    }
    const reasonHtml = a.audit_reason
      ? `<div class="muted small">审计说明 / 备注：<code>${esc(a.audit_reason)}</code></div>`
      : "";
    const bHash = fmt.hash(diff.before_meta && diff.before_meta.hash);
    const aHash = fmt.hash(diff.after_meta && diff.after_meta.hash);

    $("diff-attribution-card").innerHTML = `
      <div class="attr-title-row">
        <h3><span class="tl-seq">#${a.seq}</span> <span class="tl-op-tag">${esc(a.op_label_zh || a.op)}</span> <code>${esc(diff.selected_path || a.rel_path || ".")}</code></h3>
        <span class="muted small">${esc(fmt.datetime(a.timestamp_ns))}</span>
      </div>
      <div class="attr-grid">
        <div class="attr-cell">
          <span class="attr-cell-label">操作主体</span>
          <span class="attr-cell-val mono">${esc(a.actor_id)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">所属会话</span>
          <span class="attr-cell-val mono">${esc(a.session_id)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">进程工具</span>
          <span class="attr-cell-val mono">${esc(a.tool_name)} (PID: ${a.pid}, PPID: ${a.ppid})</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">归因可信度</span>
          <span class="attr-cell-val"><span class="badge">${esc(a.trust_label_zh || a.trust_level)}</span></span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">证据来源</span>
          <span class="attr-cell-val">${esc(a.evidence_label_zh || a.evidence)}</span>
        </div>
        <div class="attr-cell">
          <span class="attr-cell-label">合并次数与摘要</span>
          <span class="attr-cell-val mono">合并 ${a.coalesced_count} 次 · ${esc(bHash)} → ${esc(aHash)}</span>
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
      `<span class="muted small">本次恢复涉及 ${deltas.length} 个文件，点击切换对比：</span>` +
      deltas
        .map((p) => {
          const active = p === selectedPath ? " active" : "";
          return `<button type="button" class="btn sm" aria-pressed="${Boolean(active)}" data-restore-seq="${seq}" data-restore-path="${esc(p)}">${esc(p)}</button>`;
        })
        .join("");
  }

  async function runCustomRevCompare() {
    const fromRev = $("rev-from-input").value.trim();
    const toRev = $("rev-to-input").value.trim() || "@work";
    const path = $("rev-path-input").value.trim();
    if (!fromRev) {
      toast("请输入起始版本（如 @cp:名称 或 @seq:1）", true);
      return;
    }
    const params = new URLSearchParams();
    params.set("branch", state.branch);
    const request = ++own.diffRequest;
    params.set("from", fromRev);
    params.set("to", toRev);
    if (path) params.set("path", path);

    try {
      const diff = await api("/api/diff?" + params.toString());
      if (request !== own.diffRequest) return;
      renderEventAttribution(diff);
      $("diff-stats-summary").textContent = "";
      const files = diff.changed_files || [];
      const bar = $("restore-delta-files-bar");
      if (files.length > 1) {
        bar.hidden = false;
        bar.innerHTML =
          `<span class="muted small">共 ${files.length} 个差异文件：</span>` +
          files
            .map((f) => {
              const active = f === diff.selected_path ? " active" : "";
              return `<button type="button" class="btn sm" aria-pressed="${Boolean(active)}" data-rev-file="${esc(f)}">${esc(f)}</button>`;
            })
            .join("");
      } else {
        bar.hidden = true;
      }
      $("diff-pane-title").textContent = `${fromRev} → ${toRev} · ${diff.selected_path || "(无变更文件)"}`;
      $("diff-sbs-container").innerHTML = diffHtml(diff, { left: fromRev, right: toRev });
    } catch (err) {
      if (request !== own.diffRequest) return;
      toast("跨版本对比失败：" + err.message, true);
    }
  }

  function resetFilters() {
    FILTERS.forEach((id) => ($(id).value = ""));
    own.highlightedCulpritSeq = null;
    loadTimeline();
  }

  // 用户自己选的事件写进地址,刷新后还在
  function pickEvent(seq) {
    own.highlightedCulpritSeq = null;
    UI.setParams({ seq, culprit: null });
    selectTimelineEvent(seq, "");
  }

  function setWide(wide) {
    const expand = $("diff-expand");
    $("panel-timeline").classList.toggle("wide", wide);
    expand.setAttribute("aria-pressed", String(wide));
    expand.title = wide ? "返回变更列表" : "展开差异";
    expand.setAttribute("aria-label", expand.title);
    expand.textContent = wide ? "收起" : "展开";
  }

  function mount() {
    listRegion = region($("timeline-region"));
    UI.splitter($("timeline-split"), {
      cssVar: "--list-w",
      initial: 28,
      min: 18,
      max: 50,
      key: "timeline",
    });
    $("btn-toggle-compare").addEventListener("click", () => {
      const panel = $("compare-panel");
      panel.hidden = !panel.hidden;
      $("btn-toggle-compare").setAttribute("aria-expanded", String(!panel.hidden));
      if (!panel.hidden) $("rev-from-input").focus();
    });
    $("diff-expand").addEventListener("click", () => {
      const wide = $("diff-expand").getAttribute("aria-pressed") !== "true";
      setWide(wide);
      $(wide ? "diff-attribution-card" : "timeline-list").scrollIntoView({ block: "nearest" });
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape" && state.view === "timeline") setWide(false);
    });
    $("btn-tl-apply").addEventListener("click", () => loadTimeline());
    $("tl-sort-order").addEventListener("change", () => {
      if (own.events.length > 0) {
        applyTimelineEventsState(own.events, own.timelineHasMore);
        renderTimelineList();
      } else {
        loadTimeline();
      }
    });
    $("btn-tl-load-more").addEventListener("click", loadMoreTimeline);
    $("btn-tl-reset").addEventListener("click", resetFilters);
    $("tl-filter-path").addEventListener("keydown", (e) => {
      if (e.key === "Enter") loadTimeline();
    });
    $("btn-rev-compare").addEventListener("click", runCustomRevCompare);
    $("timeline-list").addEventListener("click", (e) => {
      const li = e.target.closest(".timeline-item[data-seq]");
      if (li) pickEvent(Number(li.getAttribute("data-seq")));
    });
    $("timeline-list").addEventListener("keydown", (e) => {
      const li = e.target.closest(".timeline-item[data-seq]");
      if (!li || (e.key !== "Enter" && e.key !== " ")) return;
      e.preventDefault();
      pickEvent(Number(li.getAttribute("data-seq")));
    });
    $("restore-delta-files-bar").addEventListener("click", (e) => {
      const restored = e.target.closest("button[data-restore-seq]");
      if (restored) {
        selectTimelineEvent(Number(restored.getAttribute("data-restore-seq")), restored.getAttribute("data-restore-path") || "");
        return;
      }
      const compared = e.target.closest("button[data-rev-file]");
      if (compared) {
        $("rev-path-input").value = compared.getAttribute("data-rev-file") || "";
        runCustomRevCompare();
      }
    });
  }

  // 地址参数:seq=选中的事件;culprit=1 表示从“结论溯源”跳过来,要突出显示
  async function load({ reason, params }) {
    const seq = Number(params.seq) || undefined;
    own.highlightedCulpritSeq = params.culprit ? seq : null;
    // 筛选可能挡住要找的事件
    if (seq && (reason === "open" || reason === "history")) FILTERS.forEach((id) => ($(id).value = ""));
    await loadTimeline(seq);
  }

  function reset() {
    ++own.historyRequest;
    ++own.diffRequest;
    own.events = [];
    own.selectedSeq = null;
    own.highlightedCulpritSeq = null;
    listRegion.reset();
    $("timeline-list").textContent = "";
    $("diff-attribution-card").textContent = "";
    $("diff-sbs-container").textContent = "";
    $("diff-stats-summary").textContent = "";
    $("restore-delta-files-bar").hidden = true;
    $("tl-filter-session").value = "";
    $("tl-filter-actor").value = "";
  }

  const HTML = `
    <div class="filter-toolbar">
      <div class="labeled">
        <label class="sr-only" for="tl-filter-path">路径筛选</label>
        <input id="tl-filter-path" type="text" class="field" placeholder="搜索文件路径…">
      </div>
      <div class="labeled">
        <label class="sr-only" for="tl-filter-session">会话标识</label>
        <select id="tl-filter-session" class="field">
          <option value="">全部会话</option>
        </select>
      </div>
      <div class="labeled">
        <label class="sr-only" for="tl-filter-actor">操作主体</label>
        <select id="tl-filter-actor" class="field">
          <option value="">全部主体</option>
        </select>
      </div>
      <div class="labeled">
        <label class="sr-only" for="tl-filter-op">操作类型</label>
        <select id="tl-filter-op" class="field">
          <option value="">全部操作</option>
          <option value="Create">新建文件 (Create)</option>
          <option value="Write">改写文件 (Write)</option>
          <option value="Truncate">截断文件 (Truncate)</option>
          <option value="Unlink">删除文件 (Unlink)</option>
          <option value="Rename">重命名/移动 (Rename)</option>
          <option value="Chmod">修改权限 (Chmod)</option>
          <option value="Checkpoint">创建检查点 (Checkpoint)</option>
          <option value="Restore">检查点恢复/裁决 (Restore)</option>
          <option value="Merge">合并分支 (Merge)</option>
          <option value="Fork">派生分支 (Fork)</option>
          <option value="GitTransition">Git 版本跃迁 (GitTransition)</option>
          <option value="BypassWrite">构建旁路写入 (BypassWrite)</option>
          <option value="RecoverySync">崩溃恢复隔离 (RecoverySync)</option>
        </select>
      </div>
      <div class="labeled">
        <label class="sr-only" for="tl-sort-order">序号排序</label>
        <select id="tl-sort-order" class="field">
          <option value="desc">最新优先</option>
          <option value="asc">最早优先</option>
        </select>
      </div>
      <div class="filter-actions">
        <button id="btn-toggle-compare" class="btn" type="button" aria-controls="compare-panel" aria-expanded="false">版本对比</button>
        <button id="btn-tl-apply" type="button" class="btn go">筛选</button>
        <button id="btn-tl-reset" type="button" class="btn">重置</button>
      </div>
    </div>

    <!-- 任意两版本对比快捷栏 -->
    <div id="compare-panel" class="rev-compare-bar" hidden>
      <strong>对比版本</strong>　可输入检查点 <code>@cp:名称</code>、事件 <code>@seq:序号</code>、<code>@head</code> 或 <code>@work</code>
      <div class="rev-compare-inputs">
        <label>起始版本 <input id="rev-from-input" type="text" class="field" placeholder="如 @cp:cp-base 或 @seq:1"></label>
        <label>目标版本 <input id="rev-to-input" type="text" class="field" value="@work" placeholder="如 @head 或 @work"></label>
        <label>指定路径 <input id="rev-path-input" type="text" class="field" placeholder="可选，如 limit.conf"></label>
        <button id="btn-rev-compare" type="button" class="btn go">对比两版本差异</button>
      </div>
    </div>

    <div class="split-workspace">
      <aside id="timeline-region" class="timeline-sidebar" aria-label="按序号排序的历史事件时间线">
        <div class="pane-header">
          <h2>变更记录</h2>
          <span id="tl-count-label" class="muted small">0 条记录</span>
        </div>
        <div id="timeline-list" class="timeline-list" role="group" aria-label="变更列表"></div>
        <div id="timeline-load-more-wrap" class="timeline-more-bar" hidden>
          <button id="btn-tl-load-more" type="button" class="btn sm">加载更多历史</button>
        </div>
      </aside>

      <div id="timeline-split" class="split" data-axis="x" aria-label="调整列表宽度"></div>

      <div class="diff-viewer-pane" aria-label="事件六要素归因与左右并排差异对照">
        <div id="diff-attribution-card" class="attribution-card">
          <div class="empty-placeholder">请从左侧时间线选择一条事件查看六要素归因证据与修改前后并排文本差异</div>
        </div>

        <div id="restore-delta-files-bar" class="delta-files-bar" hidden></div>

        <div class="sbs-diff-wrapper">
          <div class="pane-header">
            <h3 id="diff-pane-title">修改前后并排文本对比</h3>
            <div class="diff-tools">
              <span id="diff-stats-summary" class="diff-stats-pills"></span>
              <button class="btn sm" id="diff-expand" aria-pressed="false" title="展开差异" aria-label="展开差异" type="button">展开</button>
            </div>
          </div>
          <div id="diff-sbs-container" class="sbs-diff-container" tabindex="0" role="region" aria-label="文本差异">
            <div class="empty-placeholder">尚未选中事件</div>
          </div>
        </div>
      </div>
    </div>
  `;

  UI.view({ id: "timeline", title: "变更时间线", html: HTML, mount, load, reset });
})();
