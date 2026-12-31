/* 检查点与恢复:先看清会删什么、改什么,再按键。
   安全规则:只能提交屏幕上那份清单。它的分支、目标、路径和令牌存在 own.preview 里一起交出去;
   换目标、换分支、重新核对、文件又变了,都先把它作废。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, query, gate, region, toast, state } = UI;

  // 大仓库的核对和恢复都可能要几十秒;恢复执行到一半断开,不等于没有执行
  const PREVIEW_TIMEOUT_MS = 60000;
  const RESTORE_TIMEOUT_MS = 600000;
  const EVENT_LIMIT = 2000;
  const MAX_ROWS = 40; // 清单一开始最多排这么多行,再多就按目录折起来
  const FOLD_OVER = 6; // 同一目录里同一种动作超过几个就折成一行
  const CHUNK = 500; // 展开折叠行时一次写入多少个

  // 动作种类,按危险程度排列。tally 用在大数字后面,brief 用在确认栏里
  const KINDS = {
    DeleteExtra: { label: "删除", cls: "cut", tally: "个文件会被删除", brief: "删除" },
    TypeChanged: { label: "换类型", cls: "back1", tally: "个换回原来的类型", brief: "换类型" },
    Modified: { label: "退回", cls: "back1", tally: "个退回旧内容", brief: "退回" },
    RestoreDeleted: { label: "找回", cls: "bring", tally: "个被删的会找回", brief: "找回" },
    ModeChanged: { label: "改回权限", cls: "mode", tally: "个改回旧权限", brief: "改回权限" },
    Other: { label: "改动", cls: "back1", tally: "个会被改动", brief: "改动" },
    Skipped: { label: "跳过", cls: "mode", tally: "个会跳过", brief: "跳过" },
  };
  const ORDER = Object.keys(KINDS);

  let listRegion;
  let previewRegion;
  const listGate = gate();
  const eventGate = gate();
  const previewGate = gate();
  const fsckGate = gate();
  const own = {
    checkpoints: [],
    events: [], // 这个分支最近的事件,从旧到新
    older: false, // events 之前还有更早的
    head: null, // events 截止到哪个序号
    target: null, // 正在看的目标 { cp } 或 { seq },外加 file(只恢复这一处)、label(怎么称呼它)
    // 屏幕上那份可以提交的清单;没有可提交的就是 null
    // { branch, rev, paths, token, deletes, head }
    preview: null,
    shown: null, // 正在显示的清单 { target, files },只用来画图;作废以后仍在屏幕上
    groups: [], // 折叠行里还没写进页面的文件
    busy: false,
  };

  /* ---- 小工具 ---- */
  // 文件名里的换行、方向控制符会让屏幕上的路径和真实路径不一样,一律写成转义
  const visible = (s) =>
    String(s).replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u2028-\u202e\u2060-\u206f\ufeff]/g, (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`);
  const pathHTML = (p) => {
    const dir = fmt.dir(p);
    return `<bdi class="path"><span class="dir">${esc(visible(dir ? `${dir}/` : ""))}</span><span class="file">${esc(visible(fmt.base(p)))}</span></bdi>`;
  };
  const isMark = (e) => e.op === "Checkpoint" || e.op === "Fork";
  const checkpoint = (name) => own.checkpoints.find((c) => c.name === name);
  const targetName = (t) => t.cp || t.label || `第 ${t.seq} 号改动之后`;
  // 接在“恢复到”“回到”后面:英文名字前空一格,中文说法不空
  const toTarget = (t) => (t.cp ? ` ${t.cp}` : targetName(t));
  const targetSeq = (t) => (t.cp ? checkpoint(t.cp)?.seq : t.seq);
  const lastTime = () => Math.max(...own.checkpoints.map((c) => c.created_ns), ...own.events.slice(-1).map((e) => e.timestamp_ns), 0);
  // 和最近一次改动同一天的只写钟点
  const when = (ns) => {
    const [a, b] = [new Date(ns / 1e6), new Date(lastTime() / 1e6)];
    return a.toDateString() === b.toDateString() ? fmt.hm(ns) : `${a.getMonth() + 1}月${a.getDate()}日 ${fmt.hm(ns)}`;
  };

  /* ---- 检查点列表 ---- */
  async function loadList() {
    const turn = listGate.next();
    const branch = state.branch;
    listRegion.loading("正在读取检查点…");
    try {
      const data = await api(query("/api/checkpoints", { branch }), { timeoutMs: PREVIEW_TIMEOUT_MS });
      if (!turn.current) return false;
      own.checkpoints = [...(data.checkpoints || [])].sort((a, b) => b.seq - a.seq);
      renderList();
      return true;
    } catch (err) {
      if (turn.current) listRegion.error("检查点", err, () => load({ reason: "refresh", params: { ...state.params } }));
      return false;
    }
  }

  function renderList() {
    $("cp-title").textContent = `${state.branch} 的检查点`;
    if (!own.checkpoints.length) {
      $("checkpoints-tbody").innerHTML = "";
      listRegion.empty({
        title: "还没有检查点",
        hint: "检查点记住某一刻的全部文件，之后可以整体退回来。大改之前先建一个，在下面填名称，或者运行：",
        cmd: "epochfs checkpoint create before-edit",
      });
      return;
    }
    const focused = document.activeElement?.dataset?.previewCp;
    $("checkpoints-tbody").innerHTML = own.checkpoints
      .map((c) => {
        const open = c.in_flight_handles?.length || 0;
        return `<li><button type="button" class="pick" data-preview-cp="${esc(c.name)}">
          <b>${esc(c.name)}</b><time>${esc(when(c.created_ns))}</time>
          ${c.note ? `<span class="d">${esc(c.note)}</span>` : ""}
          ${open ? `<span class="d">建的时候有 ${open} 个文件还在写</span>` : ""}</button></li>`;
      })
      .join("");
    listRegion.ready();
    markCurrent();
    if (focused) {
      [...$("checkpoints-tbody").querySelectorAll("button")].find((b) => b.dataset.previewCp === focused)?.focus();
    }
  }

  function markCurrent() {
    $("checkpoints-tbody").querySelectorAll("button").forEach((b) => {
      if (b.dataset.previewCp === own.target?.cp) b.setAttribute("aria-current", "true");
      else b.removeAttribute("aria-current");
    });
  }

  /* ---- 事件:画轨道,也用来发现清单已经过时 ---- */
  async function loadEvents() {
    const turn = eventGate.next();
    const fresh = own.head === null;
    try {
      let data = await api(query("/api/timeline", { branch: state.branch, limit: EVENT_LIMIT, after_seq: fresh ? null : own.head }));
      if (!turn.current) return;
      const append = !fresh && !data.has_more;
      if (!fresh && data.has_more) {
        // 落下太多,直接重取最近一页
        data = await api(query("/api/timeline", { branch: state.branch, limit: EVENT_LIMIT }));
        if (!turn.current) return;
      }
      const events = data.events || [];
      own.events = append ? own.events.concat(events) : events;
      if (!append) own.older = Boolean(data.next_before_seq);
      own.head = data.head_seq ?? null;
      expireIfChanged();
      drawTrack();
    } catch (_err) {
      // 轨道只是辅助:清单和确认不依赖它。断线由外壳提示
    }
  }

  // 核对之后分支又有改动:整体恢复的清单不再可信。只恢复一处时不受别的文件影响,由服务端核对令牌
  function expireIfChanged() {
    const p = own.preview;
    if (!p || p.paths.length || p.head === null || own.busy) return;
    if (own.events.some((e) => e.seq > p.head && !isMark(e))) {
      expire(`看到这份清单以后，${p.branch} 又有改动，它不能再用了。`);
    }
  }

  /* ---- 恢复清单 ---- */
  // 作废清单,同时丢弃还在路上的答复。没有新的清单之前不能提交
  function dropPreview() {
    own.preview = null;
    previewGate.next();
    syncConfirm();
  }

  function closePreview() {
    dropPreview();
    own.shown = null;
    own.groups = [];
    $("restore-preview-panel").hidden = true;
    $("restore-done").hidden = true;
    $("restore-force").hidden = true;
    $("restore-force-checkbox").checked = false;
    say("");
    drawTrack();
  }

  // 清单留在屏幕上供对照,但不能再提交
  function expire(reason) {
    dropPreview();
    say(reason, true);
  }

  function say(text, again = false) {
    $("restore-error-text").textContent = text;
    $("restore-error-box").hidden = !text;
    $("btn-preview-again").hidden = !again;
  }

  function syncConfirm() {
    const p = own.preview;
    const button = $("btn-confirm-restore");
    button.disabled = !p || own.busy || !p.count;
    button.setAttribute("aria-busy", String(own.busy));
  }

  const retry = () => own.target && openPreview(own.target);

  async function openPreview(target) {
    closePreview();
    own.target = target;
    markCurrent();
    const turn = previewGate.next();
    const branch = state.branch;
    const rev = target.cp || `@seq:${target.seq}`;
    const paths = target.file ? [target.file] : [];
    const whole = target.cp && !paths.length;
    UI.setParams({ cp: target.cp, seq: target.seq, file: target.file });
    previewRegion.reset();
    previewRegion.loading(`正在核对恢复到${toTarget(target)} 会改动什么…`);
    try {
      const data = whole
        ? await api(query("/api/checkpoints", { branch, preview_cp: rev }), { timeoutMs: PREVIEW_TIMEOUT_MS })
        : await api("/api/restore/preview", { method: "POST", timeoutMs: PREVIEW_TIMEOUT_MS, body: { branch, rev, paths } });
      if (!turn.current) return;
      const files = data?.affected_files;
      if (!Array.isArray(files) || files.some((f) => typeof f?.rel_path !== "string" || !f.rel_path)) {
        throw new Error("答复里没有完整的文件清单。");
      }
      const samePaths = whole || JSON.stringify(data.paths) === JSON.stringify(paths);
      if (data.branch !== branch || (whole ? data.preview_cp : data.rev) !== rev || !samePaths ||
          typeof data.preview_token !== "string" || !data.preview_token.trim()) {
        throw new Error("答复和所选的分支或检查点对不上，或者缺少校验值。");
      }
      renderPreview(target, files);
      const preview = { branch, rev, paths, target, token: data.preview_token, count: files.length, head: null };
      own.preview = preview;
      own.shown = { target, files };
      syncConfirm();
      $("restore-preview-panel").hidden = false;
      previewRegion.ready();
      drawTrack();
      // 核对本身会让攒着的写入落盘,所以从核对完的这一刻起算“又有改动”
      await loadEvents();
      if (own.preview === preview) preview.head = own.head;
    } catch (err) {
      if (!turn.current) return;
      previewRegion.error("恢复清单", err, retry);
    }
  }

  const kindOf = (f) => (f.content === "purged" ? "Skipped" : f.delta_kind in KINDS ? f.delta_kind : "Other");

  function detail(f) {
    const kind = kindOf(f);
    if (kind === "Skipped") return "旧内容已被清除，保持现状";
    if (kind === "DeleteExtra") return `现有 ${fmt.bytes(f.before_size)}`;
    if (kind === "RestoreDeleted") return fmt.bytes(f.after_size);
    if (kind === "ModeChanged") return `${mode(f.before_mode)} 变回 ${mode(f.after_mode)}`;
    return `${fmt.bytes(f.before_size)} 变回 ${fmt.bytes(f.after_size)}`;
  }
  const mode = (m) => (Number.isInteger(m) ? (m & 0o7777).toString(8) : "未知");

  const actHTML = (kind) => `<span class="do ${KINDS[kind].cls}">${KINDS[kind].label}</span>`;
  const onlyHTML = (path) =>
    own.target.file === path ? "" : `<button type="button" class="link" data-only="${esc(path)}" aria-label="只恢复 ${esc(visible(path))}">只恢复它</button>`;
  const rowHTML = (f) =>
    `<li>${actHTML(kindOf(f))}${pathHTML(f.rel_path)}<span class="d">${esc(detail(f))}${f.content === "missing" ? "，旧内容找不到" : ""}</span>${onlyHTML(f.rel_path)}</li>`;

  /* 把同一种动作的文件按目录归拢。先按各自所在的目录;行数还是太多,就往上一层层合并。 */
  function fold(files) {
    const dirs = files.map((f) => fmt.dir(f.rel_path).split("/"));
    let depth = 0;
    for (const d of dirs) depth = Math.max(depth, d.length);
    for (; ; depth -= 1) {
      const groups = new Map();
      files.forEach((f, i) => {
        const key = dirs[i].slice(0, depth).join("/");
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(f);
      });
      let rows = 0;
      for (const g of groups.values()) rows += g.length > FOLD_OVER ? 1 : g.length;
      if (rows <= MAX_ROWS || depth === 0) return [...groups].sort(([a], [b]) => (a < b ? -1 : 1));
    }
  }

  function listHTML(files) {
    own.groups = [];
    const byKind = new Map(ORDER.map((k) => [k, []]));
    for (const f of files) byKind.get(kindOf(f)).push(f);
    const rows = [];
    for (const [kind, list] of byKind) {
      if (!list.length) continue;
      for (const [dir, group] of fold(list)) {
        if (group.length <= FOLD_OVER) {
          rows.push(...group.map(rowHTML));
          continue;
        }
        const size = group.reduce((sum, f) => sum + (Number(kind === "DeleteExtra" ? f.before_size : f.after_size) || 0), 0);
        rows.push(`<li class="fold"><details data-group="${own.groups.length}"><summary>${actHTML(kind)}
          <span><b><bdi>${dir ? `${esc(visible(dir))}/` : "各目录"}</bdi> 里的 ${group.length} 个文件</b> <span class="link">逐个看</span></span>
          <span class="d">共 ${fmt.bytes(size)}</span></summary><ul></ul></details></li>`);
        own.groups.push({ files: group, next: 0 });
      }
    }
    return rows.join("");
  }

  function openGroup(details) {
    const group = own.groups[Number(details.dataset.group)];
    if (!group || !details.open) return;
    const end = Math.min(group.next + CHUNK, group.files.length);
    details.querySelector("[data-more]")?.parentElement.remove();
    const rest = group.files.length - end;
    details.querySelector("ul").insertAdjacentHTML(
      "beforeend",
      group.files.slice(group.next, end).map(rowHTML).join("") +
        (rest ? `<li class="more"><button type="button" class="btn sm" data-more>还有 ${rest} 个，接着显示</button></li>` : "")
    );
    group.next = end;
  }

  function counts(files) {
    const n = Object.fromEntries(ORDER.map((k) => [k, 0]));
    for (const f of files) n[kindOf(f)] += 1;
    return ORDER.filter((k) => n[k]).map((k) => [k, n[k]]);
  }

  function renderPreview(target, files) {
    const name = toTarget(target);
    const tally = counts(files);
    const cuts = tally.find(([k]) => k === "DeleteExtra")?.[1] || 0;
    const missing = files.filter((f) => f.content === "missing").length;
    const cp = target.cp && checkpoint(target.cp);
    const halfWritten = (cp?.in_flight_handles || []).filter((h) => !target.file || h.rel_path === target.file || h.rel_path.startsWith(`${target.file}/`));

    $("restore-preview-title").textContent = target.file ? `只把一处恢复到${name}` : `恢复到${name}`;
    $("restore-scope").hidden = !target.file;
    $("restore-scope-path").innerHTML = target.file ? pathHTML(target.file) : "";
    $("restore-tally").innerHTML = files.length
      ? tally.map(([k, n]) => `<span class="${KINDS[k].cls}"><b>${n}</b>${KINDS[k].tally}</span>`).join("")
      : `<span>${target.file ? "这里" : "全部文件"}和那时完全一样，不用恢复。</span>`;

    const risks = [];
    if (halfWritten.length) {
      const names = halfWritten.slice(0, 5).map((h) => `<li>${pathHTML(h.rel_path)}，${esc(h.session_id)}${h.dirty ? "，当时有没写完的内容" : ""}</li>`);
      if (halfWritten.length > 5) names.push(`<li>还有 ${halfWritten.length - 5} 个</li>`);
      risks.push(`<div class="note"><p><b>建这个检查点时，有 ${halfWritten.length} 个文件还开着在写。</b>检查点里存的可能是写了一半的内容，恢复后请检查：</p><ul>${names.join("")}</ul></div>`);
    }
    if (missing) {
      risks.push(`<div class="note"><b>有 ${missing} 个文件的旧内容在库里找不到。</b>这次恢复多半会被整个拒绝，可以改为只恢复其他文件。</div>`);
    }
    $("restore-risks").innerHTML = risks.join("");
    $("restore-preview-tbody").innerHTML = listHTML(files);

    const button = $("btn-confirm-restore");
    button.className = cuts ? "btn danger" : "btn go";
    button.textContent = cuts ? `恢复，并删除 ${cuts} 个文件` : files.length ? `恢复 ${files.length} 个文件` : "不用恢复";
    $("restore-consequence").innerHTML = files.length
      ? `${esc(state.branch)} 会${target.file ? "有一处" : ""}回到${esc(name)}：${tally
          .map(([k, n]) => `<b class="${KINDS[k].cls}">${KINDS[k].brief} ${n} 个</b>`)
          .join("，")}`
      : "没有文件要改动";
  }

  async function confirmRestore() {
    // 只用清单里存下来的东西,不看页面当前选了什么
    const preview = own.preview;
    if (!preview || !preview.count || own.busy || preview.branch !== state.branch) return;
    const force = !$("restore-force").hidden && $("restore-force-checkbox").checked;
    own.busy = true;
    say("");
    syncConfirm();
    const onScreen = () => own.preview === preview;
    try {
      const report = await api("/api/restore", {
        method: "POST",
        timeoutMs: RESTORE_TIMEOUT_MS,
        body: { branch: preview.branch, rev: preview.rev, paths: preview.paths, force, preview_token: preview.token },
      });
      if (onScreen()) await showDone(preview, report);
      else {
        toast(`${preview.branch} 已恢复到${toTarget(preview.target)}。`);
        if (preview.branch === state.branch) expire("刚才的恢复已经完成，文件变了，这份清单不能再用。");
      }
      await Promise.all([UI.refreshStatus(), loadEvents()]);
    } catch (err) {
      const text = explain(err);
      if (!onScreen()) toast(`恢复 ${preview.branch} 没有成功：${text}`, true);
      else if (err.offline || err.code === "PREVIEW_STALE") expire(text);
      else {
        say(text);
        if (err.code === "ACTIVE_WRITABLE_HANDLES") $("restore-force").hidden = false;
      }
    } finally {
      own.busy = false;
      syncConfirm();
    }
  }

  function explain(err) {
    if (err.offline) return "没有收到答复，不确定有没有恢复。请重新核对，看文件现在的样子再决定。";
    if (err.code === "PREVIEW_STALE") return "看到这份清单以后，文件又变了。没有执行恢复，请重新核对。";
    if (err.code === "ACTIVE_WRITABLE_HANDLES") return "有程序正开着要恢复的文件在写，所以没有恢复，文件都没有动。请先关掉它；实在关不掉，可以在下面勾选照样恢复。";
    return `没有恢复：${err.message}`;
  }

  async function showDone(preview, report) {
    const name = toTarget(preview.target);
    const moment = $("cp-track");
    if (window.matchMedia && !window.matchMedia("(prefers-reduced-motion:reduce)").matches) {
      moment.classList.add("join");
      await new Promise((r) => setTimeout(r, 280));
      moment.classList.remove("join");
      if (own.preview !== preview) return;
    }
    closePreview();
    const seq = report.audit_seq;
    $("restore-done").innerHTML = `<h2 tabindex="-1">${preview.paths.length ? `已把 ${pathHTML(preview.paths[0])} 恢复到${esc(name)}` : `已恢复到${esc(name)}`}</h2>
      <p class="line">删除了 ${Number(report.deleted_files) || 0} 个文件，写回了 ${Number(report.restored_files) || 0} 个。${report.detached_handles ? `${report.detached_handles} 个还开着的文件已断开，那些程序之后的写入会失败。` : ""}</p>
      ${report.skipped_git ? '<p class="line">.git 目录没有动。</p>' : ""}
      <p class="line">这次恢复也记进了历史，之前的改动仍可查到。</p>
      <div class="acts-row">${seq ? `<button type="button" class="btn" data-open-seq="${seq}">在时间线里看</button>
      <button type="button" class="btn" data-undo-seq="${seq - 1}">反悔：看看怎么退回恢复之前</button>` : ""}</div>`;
    $("restore-done").hidden = false;
    $("restore-done").querySelector("h2")?.focus();
  }

  /* ---- 建检查点 ---- */
  function suggestCheckpoint() {
    const taken = new Set(own.checkpoints.map((c) => c.name));
    let name = "before-restore";
    for (let i = 2; taken.has(name); i += 1) name = `before-restore-${i}`;
    const input = $("cp-name-input");
    input.value = name;
    input.scrollIntoView({ block: "center" });
    input.focus({ preventScroll: true });
    input.select();
  }

  async function createCheckpoint(ev) {
    ev.preventDefault();
    const name = $("cp-name-input").value.trim();
    const note = $("cp-note-input").value.trim();
    const button = $("btn-create-cp");
    if (!name || button.disabled) return;
    const branch = state.branch;
    const told = $("cp-said");
    button.disabled = true;
    told.textContent = "正在建…";
    try {
      const res = await api("/api/checkpoints", { method: "POST", timeoutMs: PREVIEW_TIMEOUT_MS, body: { branch, name, note: note || null } });
      const open = res.checkpoint?.in_flight_handles?.length || 0;
      if (branch !== state.branch) return toast(`${branch} 上的检查点 ${name} 建好了。`);
      $("cp-name-input").value = "";
      $("cp-note-input").value = "";
      told.textContent = `${name} 建好了。${open ? `有 ${open} 个文件还开着在写，它们在检查点里可能只有一半内容。` : ""}`;
      await Promise.all([UI.refreshStatus(), loadList(), loadEvents()]);
      if (!own.target && own.checkpoints.length) openPreview({ cp: own.checkpoints[0].name });
    } catch (err) {
      const text = err.offline ? "没有收到答复，不确定有没有建成，请刷新后看列表。" : `没有建成：${err.message}`;
      if (branch === state.branch) told.textContent = text;
      else toast(`${branch}：${text}`, true);
    } finally {
      button.disabled = false;
    }
  }

  /* ---- 存储自检 ---- */
  async function runFsck(full) {
    const turn = fsckGate.next();
    const card = $("fsck-result-card");
    const buttons = [$("btn-fsck-incremental"), $("btn-fsck-full")];
    buttons.forEach((b) => (b.disabled = true));
    card.innerHTML = `<p>${full ? "正在逐个重新计算文件内容，仓库大时要几分钟…" : "正在检查…"}</p>`;
    try {
      // check_only:没挂载时也只检查,不顺手修复,和页面上写的一致
      const rep = await api("/api/fsck", {
        method: "POST",
        timeoutMs: RESTORE_TIMEOUT_MS,
        body: { branch: state.branch, incremental: !full, verify_content: full, check_only: true },
      });
      if (turn.current) card.innerHTML = fsckHTML(rep, full);
    } catch (err) {
      if (turn.current) card.innerHTML = `<div class="note">没有检查完：${esc(err.message)}</div>`;
    } finally {
      if (turn.current) buttons.forEach((b) => (b.disabled = false));
    }
  }

  function fsckHTML(rep, full) {
    const { wal = {}, cas = {}, lower_sync: work = {}, errors = [], warnings = [], damaged_checkpoints: damaged = [] } = rep;
    const lost = Number(rep.dangling_refs) || 0;
    const bad = Number(cas.hash_mismatches) || 0;
    const drift = Number(work.drifted_paths) || 0;
    const problems = [];
    if (bad) problems.push(`${bad} 份内容和记录的不一样，可能已损坏。`);
    if (lost) problems.push(`历史里有 ${lost} 处用到的内容找不到了。`);
    if (damaged.length) problems.push(`这些检查点已经不能完整恢复：${damaged.map((n) => esc(n)).join("、")}。`);
    if (!rep.ok && !problems.length) problems.push("历史记录本身有问题，见下面的原文。");
    const facts = [
      ["历史日志", `${Number(wal.frames) || 0} 条，${rep.incremental_used ? "上次之后的部分" : "全部"}`],
      ["文件内容", full ? `重新计算了 ${Number(cas.objects_verified) || 0} 份，${bad} 份不符` : `${Number(cas.referenced_hashes) || 0} 份都在，没有重新计算`],
      ["工作目录", `${Number(work.checked_paths) || 0} 个路径，${drift ? `${drift} 个和历史对不上` : "和历史一致"}`],
    ];
    if (lost) facts[1][1] = `${lost} 处找不到${full ? `，重新计算了 ${Number(cas.objects_verified) || 0} 份` : ""}`;
    if (rep.tombstoned_refs) facts.push(["主动清除的内容", `${rep.tombstoned_refs} 处，不算问题`]);
    const raw = [...errors, ...warnings];
    return `${rep.ok
      ? `<p><b>${drift || warnings.length ? "存储完好，但有要留意的地方。" : "通过，没有发现问题。"}</b>用了 ${Number(rep.elapsed_ms) || 0} 毫秒。</p>`
      : `<div class="note"><p><b>发现问题。</b>${problems.join("")}</p><p>先不要恢复或清理。卸载后可以试着修复，损坏的内容不一定找得回来：</p><code class="cmd">epochfs fsck --state-dir ${esc(rep.state_dir || "<状态目录>")}${rep.branch === "main" ? "" : ` --branch ${esc(rep.branch)}`}</code></div>`}
      <dl class="kv">${facts.map(([k, v]) => `<dt>${k}</dt><dd>${esc(v)}</dd>`).join("")}</dl>
      ${raw.length ? `<details${rep.ok ? "" : " open"}><summary class="link">自检原文 ${raw.length} 条</summary><ul class="raw">${raw.map((t) => `<li>${esc(t)}</li>`).join("")}</ul></details>` : ""}`;
  }

  /* ---- 轨道图 ---- */
  const STEPS = [1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600, 43200, 86400, 172800, 604800, 2592000].map((s) => s * 1000);
  function axis(X, t0, t1, width, top, bottom) {
    const step = STEPS.find((s) => (width * s) / (t1 - t0) >= 120) || STEPS.at(-1) * Math.ceil((120 * (t1 - t0)) / width / STEPS.at(-1));
    const zone = new Date(t0).getTimezoneOffset() * 60000;
    let out = "";
    for (let t = Math.ceil((t0 - zone) / step) * step + zone; t <= t1; t += step) {
      const x = X(t).toFixed(1);
      const d = new Date(t);
      const day = step >= 86400000 || d.getHours() + d.getMinutes() + d.getSeconds() === 0;
      const strong = day || (step < 3600000 && d.getMinutes() + d.getSeconds() === 0);
      const text = day ? `${d.getMonth() + 1}月${d.getDate()}日` : step < 60000 ? fmt.hms(d) : fmt.hm(d);
      out += `<path class="tick${strong ? " strong" : ""}" d="M${x} ${top}V${bottom}"/><text class="${strong ? "" : "m"}" x="${x}" y="${top - 8}" text-anchor="middle"${strong ? ' font-weight="600"' : ""}>${text}</text>`;
    }
    return out;
  }

  function drawTrack() {
    const svg = $("cp-track");
    const [W, H] = [svg.clientWidth, svg.clientHeight];
    if (!W || !H) return;
    const { checkpoints: cps, events } = own;
    if (!cps.length && !events.length) {
      svg.innerHTML = "";
      svg.setAttribute("aria-label", "还没有历史");
      return;
    }
    const small = W < 520;
    const [L, R] = small ? [16, 40] : [60, 90];
    const ms = (ns) => Number(ns) / 1e6;
    const times = [...cps.map((c) => ms(c.created_ns)), ...events.map((e) => ms(e.timestamp_ns))];
    let t0 = Infinity;
    let t1 = -Infinity;
    for (const t of times) {
      t0 = Math.min(t0, t);
      t1 = Math.max(t1, t);
    }
    if (t1 - t0 < 1000) t0 = t1 - 1000;
    const X = (t) => L + ((t - t0) / (t1 - t0)) * (W - L - R);
    const y = Math.round(H * 0.6);
    const now = W - R;
    const shown = own.shown;
    const seq = shown && targetSeq(shown.target);
    const back = shown && shown.files.length && seq !== undefined;
    const partial = Boolean(back && shown.target.file);
    const undone = (e) => back && !partial && e.seq > seq && !isMark(e);
    const known = events.length ? X(ms(events[0].timestamp_ns)) : now;

    let g = axis(X, t0, t1, W - L - R, 26, H - 8);
    g += `<g class="trunk">${own.older && known > L ? `<path class="run un" d="M${L} ${y}H${known}"/>` : ""}<path class="bleed" d="M${own.older ? known : L} ${y}H${now}"/><path class="run" d="M${own.older ? known : L} ${y}H${now}"/></g>`;
    // 要撤掉的放进同一组再变淡,挤在一起时不会叠深
    const nick = (e) => `<path class="nick ${UI.who(e.actor_id)}" d="M${X(ms(e.timestamp_ns)).toFixed(1)} ${y + 9}v${small ? 8 : 12}"/>`;
    const changes = events.filter((e) => !isMark(e));
    g += changes.filter((e) => !undone(e)).map(nick).join("");
    g += `<g class="gone">${changes.filter(undone).map(nick).join("")}</g>`;
    g += `<g class="trunk"><circle class="sh" cx="${now + 0.8}" cy="${y + 1.6}" r="6.6"/><circle class="dot" cx="${now}" cy="${y}" r="6"/><circle class="hi" cx="${now - 1.8}" cy="${y - 1.9}" r="1.9"/></g><text class="halo" x="${now + 12}" y="${y + 5}" font-weight="600">现在</text>`;

    let label = `${state.branch} 上有 ${cps.length} 个检查点`;
    if (back) {
      const cp = shown.target.cp && checkpoint(shown.target.cp);
      const at = cp || events.find((e) => e.seq > seq) || events.at(-1);
      const x0 = Math.min(at ? X(ms(at.created_ns ?? at.timestamp_ns)) : L, now - 28);
      const n = events.filter(undone).length;
      const all = !own.older || events[0]?.seq <= seq + 1;
      const words = partial ? "只退回一处" : `${small ? "" : "退回去，"}撤掉${all ? "" : "至少"} ${n} 次改动`;
      const mid = Math.max(L + 60, Math.min((x0 + now) / 2, W - 80));
      g += `<g class="back"><path class="arc" d="M${now} ${y - 9}V${y - 30}Q${now} ${y - 38} ${now - 8} ${y - 38}H${x0 + 8}Q${x0} ${y - 38} ${x0} ${y - 30}V${y - 18}"/><path class="tip" d="M${x0 - 5} ${y - 20}h10l-5 9z"/></g><text class="halo loss" x="${mid}" y="${y - 45}" text-anchor="middle" font-weight="600">${words}</text>`;
      label = `从现在退回${toTarget(shown.target)}，${words}`;
    }

    // 名字挤在一起时只写得下的几个,选中的一定写
    const taken = [];
    const current = own.target?.cp;
    const posts = [...cps].sort((a, b) => (b.name === current) - (a.name === current));
    g += posts
      .map((c) => {
        const x = X(ms(c.created_ns));
        const on = c.name === current;
        const name = c.name.length > 24 ? `${c.name.slice(0, 23)}…` : c.name;
        const half = name.length * 3.2 + 4;
        const cx = Math.max(half, Math.min(x, W - half));
        const fits = taken.every(([a, b]) => cx + half < a || cx - half > b);
        if (fits) taken.push([cx - half, cx + half]);
        return `<g class="post${on ? " on" : ""}" data-preview-cp="${esc(c.name)}"><rect x="${x - 12}" y="${y - 14}" width="24" height="${H - y + 10}"/><path d="M${x} ${y + 7}V${H - 24}"/><circle cx="${x}" cy="${y}" r="${on ? 8 : 6}"/>${fits ? `<text class="halo ${on ? "" : "m"}" x="${cx}" y="${H - 10}" text-anchor="middle"${on ? ' font-weight="600"' : ""}>${esc(name)}</text>` : ""}</g>`;
      })
      .reverse()
      .join("");
    svg.innerHTML = g;
    svg.setAttribute("aria-label", label);
  }

  /* ---- 视图接口 ---- */
  function mount(panel) {
    listRegion = region($("checkpoints-region"));
    previewRegion = region($("restore-region"));
    const pick = (e) => {
      const b = e.target.closest("[data-preview-cp]");
      if (b) openPreview({ cp: b.getAttribute("data-preview-cp") });
    };
    $("checkpoints-tbody").addEventListener("click", pick);
    $("cp-track").addEventListener("click", pick);
    $("form-create-checkpoint").addEventListener("submit", createCheckpoint);
    $("btn-safe-first").addEventListener("click", suggestCheckpoint);
    $("btn-confirm-restore").addEventListener("click", confirmRestore);
    $("btn-preview-again").addEventListener("click", retry);
    $("btn-whole").addEventListener("click", () => openPreview({ ...own.target, file: undefined }));
    $("btn-fsck-incremental").addEventListener("click", () => runFsck(false));
    $("btn-fsck-full").addEventListener("click", () => runFsck(true));
    const files = $("restore-preview-tbody");
    files.addEventListener("click", (e) => {
      const only = e.target.closest("[data-only]");
      if (only) openPreview({ ...own.target, file: only.getAttribute("data-only") });
      if (e.target.closest("[data-more]")) openGroup(e.target.closest("details"));
    });
    // toggle 不冒泡,在捕获阶段接
    files.addEventListener("toggle", (e) => {
      const group = own.groups[Number(e.target.dataset?.group)];
      if (group && !group.next) openGroup(e.target);
    }, true);
    $("restore-done").addEventListener("click", (e) => {
      const { openSeq, undoSeq } = e.target.closest("button")?.dataset || {};
      if (openSeq) UI.go("timeline", { seq: openSeq });
      if (undoSeq) openPreview({ seq: Number(undoSeq), label: "上次恢复之前" });
    });
    if (window.ResizeObserver) new ResizeObserver(drawTrack).observe($("cp-track"));
    const handle = panel?.querySelector?.(".split");
    if (handle) UI.splitter(handle, { target: panel.querySelector(".two"), cssVar: "--top", initial: 36, min: 20, max: 60, key: "checkpoints" });
  }

  function wanted(params) {
    const seq = Number(params.seq);
    const file = params.file || undefined;
    if (params.cp) return { cp: params.cp, file };
    if (Number.isInteger(seq) && seq > 0) return { seq, file };
    return null;
  }

  async function load({ reason, params }) {
    const keep = own.target;
    const events = loadEvents();
    // 断线又连上:屏幕上的清单留着,有没有过时由 loadEvents 和服务端判断
    if (!(await loadList()) || (reason === "reconnect" && own.shown)) return events;
    if (own.target !== keep) return events; // 读取期间用户已经选了别的
    const target = wanted(params) || keep || (own.checkpoints[0] && { cp: own.checkpoints[0].name });
    if (target) await openPreview(target);
    else {
      closePreview();
      previewRegion.empty({ title: "先建一个检查点", hint: "之后选中它，这里会先列出恢复要删除和改动的每个文件，确认之后才执行。" });
    }
    return events;
  }

  // 切换分支后,旧分支的清单不能再提交
  function reset() {
    listGate.next();
    eventGate.next();
    fsckGate.next();
    Object.assign(own, { checkpoints: [], events: [], older: false, head: null, target: null });
    closePreview();
    listRegion.reset();
    previewRegion.reset();
    $("checkpoints-tbody").innerHTML = "";
    $("cp-said").textContent = "";
    $("fsck-result-card").innerHTML = FSCK_INTRO;
    $("btn-fsck-incremental").disabled = $("btn-fsck-full").disabled = false;
  }

  function pulse(now, before) {
    if (now.head_seq !== before.head_seq || (own.head !== null && now.head_seq > own.head)) loadEvents();
    if (now.checkpoints !== before.checkpoints) loadList();
  }

  const FSCK_INTRO = "<p class=\"d\">检查历史和文件内容是否对得上，不会改动任何东西。</p>";
  const HTML = `
  <div class="two">
    <section class="chart">
      <div class="bar"><h2 id="cp-title">检查点</h2><div class="key" aria-hidden="true"><span>下面的短线是每一次改动，颜色是谁改的</span></div></div>
      <div class="plan sheetof"><svg id="cp-track" role="img" aria-label="检查点"></svg></div>
    </section>
    <section class="detail">
      <div class="split" data-axis="y" aria-label="调整图的高度"></div>
      <div class="facts">
        <div class="pick-cp">
          <h2>退回哪一个</h2>
          <div id="checkpoints-region"><ul id="checkpoints-tbody" class="cps"></ul></div>
        </div>
        <form id="form-create-checkpoint" class="mk">
          <h2>给现在建一个</h2>
          <label class="labeled"><span>名称，用字母、数字和 . _ -</span><input id="cp-name-input" class="field" type="text" required pattern="[A-Za-z0-9._\\-]+" autocomplete="off" spellcheck="false"></label>
          <label class="labeled"><span>备注，可以不填</span><input id="cp-note-input" class="field" type="text" autocomplete="off"></label>
          <button id="btn-create-cp" type="submit" class="btn" data-write>建检查点</button>
          <p id="cp-said" role="status"></p>
        </form>
        <div class="fsck">
          <h2>存储自检</h2>
          <div id="fsck-result-card" role="status">${FSCK_INTRO}</div>
          <div class="acts-row">
            <button id="btn-fsck-incremental" type="button" class="btn sm">快速检查</button>
            <button id="btn-fsck-full" type="button" class="btn sm">检查全部内容</button>
          </div>
        </div>
      </div>
      <div class="pane" id="restore-region">
        <div id="restore-done" class="scroll" hidden></div>
        <div id="restore-preview-panel" class="preview" hidden>
          <div class="scroll" tabindex="0" role="region" aria-label="恢复会改动的文件">
            <h2 id="restore-preview-title">恢复</h2>
            <p id="restore-scope" class="line" hidden><span id="restore-scope-path"></span> <button id="btn-whole" type="button" class="link">改回恢复全部文件</button></p>
            <div id="restore-tally" class="tally"></div>
            <div id="restore-risks"></div>
            <ul id="restore-preview-tbody" class="acts"></ul>
          </div>
          <div class="confirm">
            <div id="restore-error-box" class="note" role="alert" hidden><span id="restore-error-text"></span> <button id="btn-preview-again" type="button" class="link">重新核对</button></div>
            <div class="confirm-text">
              <p id="restore-consequence"></p>
              <label id="restore-force" class="check" hidden><input id="restore-force-checkbox" type="checkbox"><span>照样恢复。那些程序之后的写入会失败，没保存的内容会丢。</span></label>
            </div>
            <div class="confirm-acts">
              <button id="btn-safe-first" type="button" class="btn">先给现在建检查点</button>
              <button id="btn-confirm-restore" type="button" class="btn go" data-write disabled>恢复</button>
            </div>
          </div>
        </div>
      </div>
    </section>
  </div>`;

  UI.view({ id: "checkpoints", title: "检查点与恢复", fill: true, html: HTML, mount, load, reset, pulse });
})();
