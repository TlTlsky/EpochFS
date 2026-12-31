/* 并发冲突:两个会话从同一个旧版本出发改了同一个文件。先选一份,看清结果和会被舍弃的内容,再确认。
   界面上只说“谁的版本”;接口里的 prev、curr、base 只出现在“详情”里。 */
(() => {
  "use strict";
  const { $, esc, fmt, who, api, query, gate, region, toast, state } = UI;

  const SIDES = ["prev", "base", "curr"];
  const RESOLVE_TIMEOUT_MS = 30000;
  const JOIN_MS = 280; // 与 --d-moment 一致
  const FOLD_FROM = 60; // 短文件整份显示,长文件折起没改的部分
  const PURGED = "[PURGED]\n"; // 内容被彻底清除后,接口用它占位

  const loads = gate();
  const checks = gate();
  let page; // 整个视图
  let body; // 图和三栏

  const fresh = () => ({
    list: [], // 不含全文
    cur: null, // 屏幕上这条,含全文;裁决只能用它的 preview_token
    pick: null, // 选了还没确认:prev | base | curr
    pickedAt: 0,
    busy: false,
    blocked: false, // 屏幕上的内容已经不可靠,重新读取之前不能裁决
    note: null, // { text, detail, actions: [{ label, run, write, danger }] }
    last: null, // 刚完成的裁决 { id, text }
    incoming: 0,
    cursor: 0, // 已经查过这个文件在此序号之前有没有新改动
  });
  let own = fresh();

  /* ---- 数据的说法 ---- */
  const isOpen = (c) => c.status === "Open";
  const pending = () => own.list.filter(isOpen);
  const settled = () => own.list.filter((c) => !isOpen(c)).sort((a, b) => (b.resolved_seq || 0) - (a.resolved_seq || 0));
  const name = (c, k) => (k === "prev" ? c.prev_session || "先写入的一方" : c.curr_session);
  const tone = (c, k) => who(k === "prev" ? c.prev_actor : c.curr_actor);
  const chosen = (c) => (isOpen(c) ? own.pick : String(c.resolved_strategy || "").toLowerCase());
  // 会话名是英文,前后留空;换成中文说法时不留
  const tidy = (s) => s.replace(/([\u4e00-\u9fff]) (?=[\u4e00-\u9fff])/g, "$1");
  const verb = (c, k) => (k === "base" ? (c.base_hash ? "退回共同起点" : "两份都不要，删除文件") : tidy(`采用 ${name(c, k)} 的版本`));

  // 一份内容:kind 是 text、none(当时没有这个文件)、binary、purged;cut 表示全文太长,接口只给了开头
  function version(c, k) {
    if (k === "now") {
      if (c.current_is === "deleted") return { kind: "none", text: null };
      if (c.current_is !== "other") return version(c, c.current_is);
    }
    const hash = k === "now" ? c.current_hash : c[`${k}_hash`];
    const text = k === "now" ? c.current_text : c[`${k}_text`];
    if (!hash) return { kind: "none", text: null };
    if (text === PURGED) return { kind: "purged", text: null };
    return text === null || text === undefined ? { kind: "binary", text: null } : { kind: "text", text, k, cut: Boolean(c.texts_truncated?.[k === "now" ? "current" : k]) };
  }

  // 左右对调:接口只给一个方向的比较
  const TURN = { add: "delete", delete: "add" };
  const flip = (d) => ({
    ...d,
    rows: d.rows.map((r) => ({ change_kind: TURN[r.change_kind] || r.change_kind, left_lineno: r.right_lineno, left_text: r.right_text ?? r.left_text, right_lineno: r.left_lineno, right_text: r.left_text ?? r.right_text })),
    omitted: (d.omitted || []).map((o) => ({ ...o, left_start: o.right_start, left_lines: o.right_lines, right_start: o.left_start, right_lines: o.left_lines })),
    left_unread_bytes: d.right_unread_bytes,
    right_unread_bytes: d.left_unread_bytes,
    added_lines: d.deleted_lines,
    deleted_lines: d.added_lines,
  });

  // 全文不完整时改用服务端按整个文件算的比较;没有就返回 null
  function served(c, from, to) {
    let d = null;
    if (from.k === "prev" && to.k === "curr") d = { ...c, rows: c.sidecar_diff_rows || [] };
    else if (from.k === "curr" && to.k === "prev") d = flip({ ...c, rows: c.sidecar_diff_rows || [] });
    else if (from.k === "curr" && to.k === "now") d = c.current_diff;
    if (!d) return null;
    const { rows, omitted, truncated, omitted_changed_rows, left_unread_bytes, right_unread_bytes } = d;
    return { rows, omitted, truncated, omitted_changed_rows, left_unread_bytes, right_unread_bytes, changed: (d.added_lines || 0) + (d.deleted_lines || 0) + (d.modified_lines || 0) };
  }

  function compare(c, from, to) {
    if ([from.kind, to.kind].some((k) => k === "binary" || k === "purged")) return null;
    if (from.cut || to.cut) {
      const whole = served(c, from, to);
      if (whole) return whole;
    }
    const d = UI.diff.lines(from.text, to.text);
    d.partial = Boolean(from.cut || to.cut); // 行数也不准了;只是显示不下时行数仍是准的
    d.truncated ||= d.partial;
    return d;
  }

  // “改了 2 行”“删除了它”:一边从共同起点出发做了什么
  function deed(c, k) {
    const from = version(c, "base");
    const to = version(c, k);
    if (to.kind === "none") return "删除了它";
    const d = compare(c, from, to);
    if (!d || d.partial) return "改了内容";
    if (from.kind === "none") return `新建了它，共 ${d.changed} 行`;
    if (d.eol_only) return "只改了换行符";
    return d.changed ? `改了 ${d.changed} 行` : "没有改动文字";
  }

  function lossOf(c, k) {
    const count = (s) => {
      const d = compare(c, version(c, "base"), version(c, s));
      return tidy(`${name(c, s)} 的${d && d.changed && !d.partial ? ` ${d.changed} 行` : ""}改动`);
    };
    const lost = ["prev", "curr"].filter((s) => s !== k).map(count);
    if (c.current_is === "other") lost.push("冲突之后的改动");
    const joined = lost.length > 1 ? `${lost.slice(0, -1).join("、")}和${lost.at(-1)}都` : lost[0];
    const out = c.outcomes?.[k];
    const effect = out?.deletes_file ? "这个文件会被删除。" : out && !out.changes_file ? "文件内容不变。" : c.current_is === "deleted" ? "文件会被找回。" : "";
    return `${effect}${joined}不保留，历史里仍可查到。`;
  }

  function span(ns) {
    const s = Math.max(0, ns / 1e9);
    if (s < 1) return "不到 1 秒";
    if (s < 60) return `${Math.round(s)} 秒`;
    if (s < 3600) return `${Math.round(s / 60)} 分钟`;
    return s < 86400 ? `${Math.round(s / 3600)} 小时` : `${Math.round(s / 86400)} 天`;
  }

  // 不是今天的带上日期
  function clock(ns) {
    if (!(Number(ns) > 0)) return "时间未知";
    const d = new Date(Number(ns) / 1e6);
    const today = d.toDateString() === new Date().toDateString();
    return (today ? "" : `${d.getMonth() + 1}月${d.getDate()}日 `) + fmt.hm(d);
  }

  /* ---- 取数 ---- */
  const listUrl = () => query("/api/conflicts", { branch: state.branch, texts: 0 });

  /* 读列表,再读一条的全文。id 不给时打开第一条待裁决的。
     同一条、内容也没变时保留已经选好的那一份,断线重连和刷新都不会丢。 */
  async function open(id, { list = true } = {}) {
    const turn = loads.next();
    const seen = state.pulse?.head_seq ?? 0;
    if (list) {
      page.loading("正在读取冲突…");
      try {
        const data = await api(listUrl());
        if (!turn.current) return;
        own.list = data.conflicts || [];
        own.incoming = 0;
      } catch (err) {
        if (turn.current) page.error("冲突", err, () => open(id));
        return;
      }
      if (!own.list.length) {
        own.cur = null;
        own.pick = null;
        own.note = null;
        page.empty({
          title: "这个分支还没有冲突",
          hint: "两个会话从同一个旧版本出发，改了同一个文件，就会出现在这里。两份内容都会保留，由你决定用哪一份。",
        });
        return;
      }
      page.ready();
    }
    const wanted = own.list.find((c) => c.conflict_id === id);
    const target = wanted || pending()[0] || settled()[0];
    if (id && !wanted) own.note = { text: "链接里的那个冲突不在这个分支，下面是另一个。" };
    const same = own.cur?.conflict_id === target.conflict_id;
    renderQueue(target.conflict_id);
    // 换一条时先留着旧画面,很快就到;超过 0.3 秒才换成等待
    const slow = same ? 0 : setTimeout(() => turn.current && body.reset(), 300);
    try {
      const data = await api(query("/api/conflicts", { branch: state.branch, conflict_id: target.conflict_id }));
      if (!turn.current) return;
      const c = (data.conflicts || [])[0];
      if (!c) throw new Error("这个冲突已经不在了，请点“刷新”。");
      if (!same || own.cur.preview_token !== c.preview_token) {
        if (same && own.pick && isOpen(c) && !own.note) {
          own.note = { text: "文件的内容变了，刚才选的那一份已取消。请看过最新内容再选。" };
        }
        own.pick = null;
      }
      own.cur = c;
      own.blocked = false;
      own.cursor = Math.max(seen, c.event_seq);
      own.list = own.list.map((x) => (x.conflict_id === c.conflict_id ? { ...x, ...c } : x));
      body.ready();
      render();
    } catch (err) {
      if (!turn.current) return;
      if (!same) {
        own.cur = null;
        body.reset();
      }
      own.blocked = true;
      body.error("这个冲突的内容", err, () => open(target.conflict_id));
      renderActs();
    } finally {
      clearTimeout(slow);
    }
  }

  /* 轮询发现分支有动静时才来问。只比对,不动用户正在看的内容。 */
  async function check() {
    const turn = checks.next();
    let list;
    try {
      list = (await api(listUrl())).conflicts || [];
    } catch (_err) {
      return; // 断线和服务端错误由外壳报告
    }
    if (!turn.current || own.busy) return;
    const known = new Set(own.list.map((c) => c.conflict_id));
    own.incoming = list.filter((c) => !known.has(c.conflict_id)).length;
    const now = new Map(list.map((c) => [c.conflict_id, c]));
    own.list = own.list.map((c) => now.get(c.conflict_id) || c);
    const mine = own.cur && now.get(own.cur.conflict_id);
    if (mine && !own.blocked && mine.preview_token !== own.cur.preview_token) {
      own.blocked = true;
      own.note = {
        text: isOpen(mine) ? "你在看的时候，这个文件又变了。下面已经不是最新内容。" : "这个冲突刚刚已在别处裁决。",
        actions: [{ label: isOpen(mine) ? "重新核对" : "看结果", run: recheck }],
      };
      renderNote();
      renderActs();
    }
    renderQueue();
  }

  // 只查这个文件有没有新事件;不经过冲突接口,不会打断正在合并的写入
  async function watchFile(head) {
    const c = own.cur;
    const from = own.cursor;
    own.cursor = head;
    try {
      let after = from;
      for (let pages = 0; pages < 5 && after < head; pages += 1) {
        const data = await api(query("/api/timeline", { branch: state.branch, file: c.rel_path, after_seq: after, limit: 2000 }));
        if (own.cur !== c) return;
        if (data.events.length) return check();
        if (!data.has_more) return;
        after = data.next_after_seq;
      }
    } catch (_err) {
      if (own.cur === c) own.cursor = from; // 下次再查;提交时服务端还会核对一遍
    }
  }

  function recheck() {
    own.note = null;
    return open(own.cur?.conflict_id);
  }

  /* ---- 裁决 ---- */
  function choose(k) {
    if (!canDecide()) return;
    own.pick = k;
    own.pickedAt = performance.now();
    own.note = null;
    showSide("base");
    render({ sides: false });
    // “退回共同起点”会被确认键顶替;窄屏则跳到了结果那一栏
    if (k === "base" || $("cfl-side").offsetParent) $("cfl-mid-title").focus({ preventScroll: true });
  }

  function unchoose() {
    const k = own.pick;
    own.pick = null;
    render({ sides: false });
    if (!$("cfl-side").offsetParent) $(`cfl-use-${k}`).focus();
    else $("cfl-mid-title").focus({ preventScroll: true });
  }

  const canDecide = () => Boolean(own.cur && isOpen(own.cur) && !own.busy && !own.blocked);

  async function decide(force = false) {
    const c = own.cur;
    const k = own.pick;
    // 双击“退回共同起点”时,第二下会落在刚出现的确认键上
    if (!canDecide() || !k || performance.now() - own.pickedAt < 500) return;
    const mine = own; // 换分支会换掉 own
    own.busy = true;
    own.note = null;
    renderNote();
    renderActs();
    const done = `${fmt.base(c.rel_path)} 已${verb(c, k)}。`;
    const away = () => mine !== own || state.view !== "conflicts";
    try {
      const res = await api("/api/conflicts/resolve", {
        method: "POST",
        timeoutMs: RESOLVE_TIMEOUT_MS,
        body: { branch: c.branch_id, conflict_id: c.conflict_id, keep: k, force, preview_token: c.preview_token },
      });
      if (away()) toast(done);
      if (mine !== own) return;
      own.last = { id: c.conflict_id, text: done, seq: res.audit_seq };
      own.list = own.list.map((x) => (x === c || x.conflict_id === c.conflict_id ? { ...x, status: "Resolved" } : x));
      await join();
      if (mine !== own) return;
      own.busy = false;
      own.pick = null;
      const next = pending()[0]?.conflict_id || c.conflict_id;
      if (state.view === "conflicts") UI.setParams({ id: next });
      await open(next);
      if (state.view === "conflicts") $("cfl-title").focus({ preventScroll: true });
      UI.refreshStatus();
    } catch (err) {
      if (away()) toast(`${fmt.base(c.rel_path)} ${err.offline ? "的裁决没有收到答复，可能已经生效" : `没有裁决：${err.message}`}`, true);
      if (mine !== own) return;
      own.busy = false;
      await failed(err, c);
    }
  }

  async function failed(err, c) {
    if (err.code === "PREVIEW_STALE") {
      // 重新读取,让用户再看一遍;不替用户重试
      own.pick = null;
      own.blocked = true;
      own.note = { text: "你查看之后，这个文件又变了，所以没有执行裁决。下面是最新内容，请核对后重新选。" };
      await open(c.conflict_id);
    } else if (err.offline) {
      own.blocked = true;
      own.note = {
        text: "没有收到工作台的答复，裁决可能已经生效。先核对，再决定要不要重做。",
        actions: [{ label: "重新核对", run: recheck }],
      };
    } else if (err.code === "ACTIVE_WRITABLE_HANDLES") {
      own.note = {
        text: "有程序正开着文件写，没有执行裁决。关掉它再确认一次；强制裁决会断开它的写入，它没写完的内容会丢。",
        detail: err.message,
        actions: [{ label: "强制裁决", run: () => decide(true), write: true, danger: true }],
      };
    } else {
      own.note = { text: "没有执行裁决。", detail: err.message, actions: [{ label: "重新核对", run: recheck }] };
    }
    renderNote();
    renderActs();
    if (state.view === "conflicts") $("cfl-note").focus?.();
  }

  // 整个产品唯一一处隆重的反馈:服务端确认之后,两条线合拢到同一条轨道上
  function join() {
    if (window.matchMedia("(prefers-reduced-motion:reduce)").matches) return Promise.resolve();
    $("cfl-meet").classList.add("join");
    return new Promise((ok) => setTimeout(ok, JOIN_MS + 80));
  }

  /* ---- 画面 ---- */
  function render({ sides = true } = {}) {
    renderQueue();
    renderNote();
    if (!own.cur) return;
    renderMeet();
    if (sides) {
      renderSide("prev");
      renderSide("curr");
      renderDetails();
    }
    renderMiddle();
    renderActs();
  }

  function renderQueue(selected = own.cur?.conflict_id) {
    const open_ = pending();
    const old = settled();
    const names = own.list.map((c) => fmt.base(c.rel_path));
    // 同名文件带上目录,否则分不清
    const label = (c) => (names.filter((n) => n === fmt.base(c.rel_path)).length > 1 ? c.rel_path : fmt.base(c.rel_path));
    const at = document.activeElement?.dataset?.cfl;
    $("cfl-title").textContent = open_.length ? `${open_.length} 个冲突待裁决` : "没有待裁决的冲突";
    $("cfl-strip").innerHTML = open_
      .map((c) => `<button type="button" class="pick" data-cfl="${esc(c.conflict_id)}" title="${esc(c.rel_path)}" ${c.conflict_id === selected ? 'aria-current="true"' : ""}>${esc(label(c))}</button>`)
      .join("");
    // 选中的那条滚进可见范围;不用 scrollIntoView,它会带着整页一起动
    const strip = $("cfl-strip");
    const on = strip.querySelector?.("[aria-current]");
    if (on) strip.scrollLeft = Math.max(Math.min(strip.scrollLeft, on.offsetLeft - strip.offsetLeft), on.offsetLeft - strip.offsetLeft + on.offsetWidth - strip.clientWidth);
    const showing = old.find((c) => c.conflict_id === selected);
    $("cfl-old").hidden = !old.length;
    $("cfl-old-sum").textContent = `已裁决 ${old.length}${showing ? `：${label(showing)}` : ""}`;
    $("cfl-old").classList.toggle("on", Boolean(showing));
    $("cfl-old-list").innerHTML = old
      .map(
        (c) =>
          `<li><button type="button" class="pick" data-cfl="${esc(c.conflict_id)}" ${c === showing ? 'aria-current="true"' : ""}>${esc(c.rel_path)}<span class="d">${c.resolved_strategy ? `${clock(c.resolved_ns)} ${esc(verb(c, chosen(c)))}` : "刚刚裁决"}</span></button></li>`
      )
      .join("");
    $("cfl-fresh").hidden = !own.incoming;
    $("cfl-fresh").textContent = `${own.incoming} 个新冲突，显示`;
    // 朗读区域只在内容真的变了时才改
    const said = own.last ? own.last.text + (open_.length ? "" : "冲突都处理完了。") : "";
    if ($("cfl-last-text").textContent !== said) $("cfl-last-text").textContent = said;
    $("cfl-last").hidden = !own.last;
    $("cfl-last-see").hidden = !own.last || own.last.id === selected;
    if (at) document.querySelector(`#panel-conflicts [data-cfl="${CSS.escape(at)}"]`)?.focus();
  }

  function renderNote() {
    const n = own.note;
    const el = $("cfl-note");
    el.hidden = !n;
    if (!n) {
      el.innerHTML = "";
      return;
    }
    el.innerHTML =
      `<p>${esc(n.text)}${n.detail ? ` <span class="muted">${esc(n.detail)}</span>` : ""}</p>` +
      (n.actions || [])
        .map((a, i) => `<button type="button" class="btn sm${a.danger ? " danger" : ""}" data-note="${i}"${a.write ? " data-write" : ""}>${esc(a.label)}</button>`)
        .join("");
  }

  const say = (text) => `<p class="cfl-say">${esc(text)}</p>`;
  const MISSING = { binary: "这一份是二进制文件，不能逐行显示。", purged: "这一份的内容已被彻底清除，不能再用。" };

  // 只看一份内容,不比较
  function plain(c, v, label) {
    if (MISSING[v.kind]) return say(MISSING[v.kind]);
    if (v.kind === "none") return say("这里没有这个文件。");
    return v.text === "" ? say("这一份是空文件。") : (v.cut ? say("文件太大，下面只有开头的一部分。") : "") + UI.diff.text(v.text, { path: c.rel_path, label });
  }

  // from 改成 to 的样子。截断、只有换行不同等情况由差异组件说明
  function code(c, from, to, side, label) {
    if (MISSING[to.kind]) return say(MISSING[to.kind]);
    if (MISSING[from.kind]) return say("另一份不能逐行显示，比不出差别。") + plain(c, to, label);
    if (from.kind === "none" && to.kind === "none") return plain(c, to, label);
    const lead = to.kind === "none" ? "这一份里没有这个文件，下面是被删掉的内容。" : to.text === "" ? "这一份是空文件。" : "";
    const d = compare(c, from, to);
    const long = d.rows.length > FOLD_FROM;
    return (lead ? say(lead) : "") + (d.rows.length ? UI.diff.unified(d, { path: c.rel_path, tone: side, label, ...(long ? {} : { fold: false }) }) : "");
  }

  function renderSide(k) {
    const c = own.cur;
    const el = $(`cfl-code-${k}`);
    const when = clock(k === "prev" ? c.events?.prev?.timestamp_ns : c.created_ns);
    const here = c.current_is === k ? "，现在文件里是这一份" : k === "prev" && c.sidecar_exists_on_disk ? "，已另存" : "";
    $(`cfl-who-${k}`).className = `who ${tone(c, k)}`;
    $(`cfl-who-${k}`).textContent = name(c, k);
    $(`cfl-sub-${k}`).textContent = tidy(`${when} ${k === "prev" ? "先" : "后"}写入${here}`);
    const [from, to, other] = [version(c, "base"), version(c, k), k === "prev" ? "curr" : "prev"];
    const rival = version(c, other);
    // 和起点比需要两份全文;文件太长时只有两边之间的比较是完整的
    const direct = (from.cut || to.cut) && rival.kind === "text" && to.kind === "text";
    el.innerHTML = direct
      ? say(tidy(`文件太大，不能和共同起点逐行比。下面是它和 ${name(c, other)} 那一份的差别。`)) + code(c, rival, to, tone(c, k), `${name(c, k)} 的版本`)
      : code(c, from, to, tone(c, k), `${name(c, k)} 的改动`);
    el.scrollTop = 0;
    $(`cfl-seg-${k}`).textContent = name(c, k);
  }

  function renderMiddle() {
    const c = own.cur;
    const k = chosen(c);
    const el = $("cfl-code-base");
    let title;
    let sub = esc(c.rel_path);
    let html;
    if (k) {
      const to = version(c, k);
      // 和“裁决之后就没有了”的那一份比:划掉的行正是要舍弃的内容
      const now = isOpen(c) && c.outcomes?.[k]?.changes_file && c.current_is !== "deleted";
      const rival = now ? "now" : k === "curr" ? "prev" : "curr";
      const lostBy = rival === "now" ? (["prev", "curr"].includes(c.current_is) ? name(c, c.current_is) : "") : name(c, rival);
      const lost = lostBy ? tidy(`划掉的行来自 ${lostBy}`) : "划掉的行现在还在文件里";
      title = isOpen(c) ? "裁决后的文件" : "裁决结果";
      sub += [version(c, rival), to].some((v) => MISSING[v.kind]) ? "<br>内容不能逐行比较" : `<br>${esc(lost)}，${isOpen(c) ? "裁决后不再有" : "没有保留"}`;
      html = code(c, version(c, rival), to, k === "base" ? "sys" : tone(c, k), title);
    } else if (c.current_is === "other") {
      title = "现在的文件";
      sub += "<br>冲突之后又改过，和两边都不一样";
      html = code(c, version(c, "curr"), version(c, "now"), undefined, title);
    } else {
      title = "共同起点";
      sub += `<br>${c.base_hash ? "两边都从这一版开始改" : "两边开始写的时候，还没有这个文件"}`;
      html = plain(c, version(c, "base"), title);
    }
    $("cfl-mid-title").textContent = title;
    $("cfl-seg-base").textContent = k ? (isOpen(c) ? "裁决后" : "结果") : c.current_is === "other" ? "现在" : "起点";
    $("cfl-mid-sub").innerHTML = sub;
    el.innerHTML = html;
    el.scrollTop = 0;
  }

  function renderActs() {
    const c = own.cur;
    if (!c) return;
    const k = chosen(c);
    const live = isOpen(c);
    for (const s of SIDES) {
      const b = $(`cfl-use-${s}`);
      b.disabled = !canDecide() || version(c, s).kind === "purged";
      b.hidden = !live || (s === "base" && Boolean(k));
      b.setAttribute("aria-pressed", String(k === s));
      $(`cfl-act-${s}`).classList.toggle("lost", Boolean(k) && s !== "base" && s !== k);
    }
    $("cfl-use-base").textContent = verb(c, "base");
    for (const s of ["prev", "curr"]) {
      const kept = k === s;
      $(`cfl-fate-${s}`).textContent = !k ? "" : live ? (kept ? "" : "这一份不会保留") : kept ? "采用了这一份" : "没有采用，历史里仍可查到";
    }
    const commit = $("cfl-commit");
    commit.hidden = !live || !k;
    commit.disabled = !canDecide();
    commit.setAttribute("aria-busy", String(own.busy));
    const deletes = Boolean(k && c.outcomes?.[k]?.deletes_file);
    commit.classList.toggle("danger", deletes);
    commit.classList.toggle("go", !deletes);
    if (k) commit.textContent = own.busy ? "正在裁决…" : verb(c, k);
    $("cfl-undo").hidden = !live || !k;
    $("cfl-undo").disabled = own.busy;
    let text = "或从两边选一份，这里会先显示结果。";
    if (!live) {
      const moved = c.current_is !== k && !(k === "base" && !c.base_hash && c.current_is === "deleted");
      text = `${clock(c.resolved_ns)} 已${verb(c, k)}。${moved ? "之后这个文件又有改动。" : ""}`;
    } else if (k) text = lossOf(c, k);
    else if (c.current_is === "other") text = "无论选哪一份，都会丢掉冲突之后的改动。";
    if ($("cfl-loss").textContent !== text) $("cfl-loss").textContent = text;
  }

  // 内部名词和排查用的数据都收在这里
  function renderDetails() {
    const c = own.cur;
    const rows = [
      ["文件", c.rel_path],
      ["冲突编号", `${c.conflict_id}，事件 #${c.event_seq}`],
      ["先写入 prev", `${c.prev_session || "未知"}（${c.prev_actor || "未知"}），${fmt.hash(c.prev_hash)}`],
      ["后写入 curr", `${c.curr_session}（${c.curr_actor}），${fmt.hash(c.curr_hash)}`],
      ["共同起点 base", c.base_hash ? fmt.hash(c.base_hash) : "没有这个文件"],
      ["另存的副本", c.sidecar_path ? `${c.sidecar_path}${c.sidecar_exists_on_disk ? "，裁决后自动删除" : "，已删除"}` : "没有"],
    ];
    if (!isOpen(c)) rows.push(["裁决", `${c.resolved_strategy || "未知"}，事件 #${c.resolved_seq ?? "未知"}`]);
    const quote = (s) => (/^[\w@%+=:,./-]+$/.test(s) ? s : `'${s.replace(/'/g, "'\\''")}'`);
    $("cfl-facts").innerHTML =
      `<dl>${rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join("")}</dl>` +
      (isOpen(c) ? `<p class="muted">也可以在命令行裁决：</p><code class="cmd">${esc(`epochfs conflicts resolve ${quote(c.conflict_id)} --branch ${quote(c.branch_id)} --keep prev`)}</code>` : "") +
      `<button type="button" class="btn sm" id="cfl-to-timeline">在时间线里看</button>`;
  }

  // 把两条线分开又相遇的那一段放大。间隔不按比例,写成文字
  function renderMeet() {
    const c = own.cur;
    const svg = $("cfl-meet");
    const W = svg.clientWidth;
    if (!c || !W) return;
    const k = chosen(c);
    const live = isOpen(c);
    const small = W < 600;
    const cut = (s) => (small && s.length > 18 ? `${s.slice(0, 17)}…` : s);
    const y = 104;
    const pad = small ? 28 : 150;
    const x0 = pad;
    const xa = W * 0.62;
    const xb = W - pad;
    const hue = live ? "var(--red)" : "var(--mute)";
    const t0 = c.events?.base?.timestamp_ns;
    const ta = c.events?.prev?.timestamp_ns;
    const gap = ta ? `相隔${/^\d/.test(span(c.created_ns - ta)) ? " " : ""}${span(c.created_ns - ta)}` : "";
    const line = (s, end, up) => {
      const [near, far, bend] = up ? [54, 48, 40] : [154, 160, 181];
      const lost = k && k !== s ? " lost" : "";
      return `<g class="${tone(c, s)}${lost}"><path class="run big" d="M${x0} ${y}L${x0 + 52} ${near}Q${x0 + 58} ${far} ${x0 + 68} ${far}H${end - 68}Q${end - 58} ${far} ${end - 52} ${near}L${end} ${y}"/><text class="halo" x="${(x0 + end) / 2}" y="${bend}" text-anchor="middle">${esc(tidy(`${cut(name(c, s))} ${deed(c, s)}`))}</text></g>`;
    };
    svg.classList.remove("join");
    svg.setAttribute(
      "aria-label",
      `${name(c, "prev")} ${deed(c, "prev")}，${name(c, "curr")} ${deed(c, "curr")}。${gap ? `两次写入${gap}，` : ""}后写的没有看到先写的改动。`
    );
    const start = !c.base_hash ? "还没有这个文件" : t0 ? (small ? fmt.hm(t0) : `${clock(t0)} 的版本`) : small ? "起点" : "更早的版本";
    svg.innerHTML =
      `<line x1="0" x2="${W}" y1="${y}" y2="${y}" stroke="var(--rule2)" stroke-width="1.6"/>` +
      line("prev", xa, true) +
      line("curr", xb, false) +
      `<path d="M${xa} ${y}H${xb}" stroke="${hue}" stroke-width="${live ? 6 : 3}"/>` +
      `<text class="halo" x="${(xa + xb) / 2}" y="${y - 12}" text-anchor="middle" style="fill:${hue}" font-weight="600">${[gap, xb - xa < 220 ? "" : "互不知情"].filter(Boolean).join("，")}</text>` +
      `<circle cx="${x0}" cy="${y}" r="7" fill="var(--paper)" stroke="var(--ink)" stroke-width="2"/>` +
      `<text class="halo" x="${small ? 0 : x0}" y="${y + 28}" text-anchor="${small ? "start" : "end"}">${start}</text>` +
      `<g class="${tone(c, "prev")}"><circle class="dot" cx="${xa}" cy="${y}" r="7"/></g>` +
      `<text class="halo" x="${xa}" y="${y + 28}" text-anchor="middle">${small ? fmt.hm(ta) : clock(ta)}</text>` +
      `<circle cx="${xb}" cy="${y}" r="13" fill="${hue}"/><circle cx="${xb}" cy="${y}" r="5" fill="var(--paper)"/>` +
      `<text class="halo" x="${small ? W : xb + 22}" y="${small ? y + 28 : y + 4}" text-anchor="${small ? "end" : "start"}" font-weight="600">${small ? fmt.hm(c.created_ns) : `${clock(c.created_ns)}${live ? " 冲突" : " 已裁决"}`}</text>`;
  }

  let setSide = () => {};
  function showSide(s) {
    $("cfl-tri").dataset.side = s;
    setSide(s);
  }

  /* ---- 视图接口 ---- */
  function select(id) {
    own.note = null;
    if (id !== own.cur?.conflict_id) own.pick = null;
    showSide("base");
    UI.setParams({ id });
    $("cfl-old").open = false;
    return open(id, { list: false });
  }

  function mount(panel) {
    page = region($("cfl-page"));
    body = region($("cfl-body"));
    setSide = UI.segmented($("cfl-side"), (s) => {
      $("cfl-tri").dataset.side = s;
    });
    panel.addEventListener("click", (e) => {
      const chip = e.target.closest("[data-cfl]");
      if (chip && !own.busy) select(chip.dataset.cfl);
      const act = e.target.closest("[data-note]");
      if (act) own.note?.actions[Number(act.dataset.note)]?.run();
      if (e.target.closest("#cfl-to-timeline")) UI.go("timeline", { seq: own.cur.event_seq });
    });
    for (const s of SIDES) $(`cfl-use-${s}`).addEventListener("click", () => choose(s));
    $("cfl-commit").addEventListener("click", () => decide());
    $("cfl-undo").addEventListener("click", unchoose);
    $("cfl-fresh").addEventListener("click", () => open(own.cur?.conflict_id));
    $("cfl-last-see").addEventListener("click", () => select(own.last.id));
    if (typeof ResizeObserver === "function") new ResizeObserver(renderMeet).observe($("cfl-meet"));
  }

  // 地址参数:id=选中的冲突
  async function load({ reason, params }) {
    if (own.busy) return;
    // 从别的视图回来时,已经裁决完的那条不再占着位置
    const keep = own.cur && (reason !== "open" || isOpen(own.cur)) ? own.cur.conflict_id : undefined;
    if (reason !== "reconnect") own.last = null;
    if (reason === "refresh" || reason === "reconnect") own.note = null;
    await open(params.id || (reason === "history" ? undefined : keep));
  }

  function pulse(now, before) {
    if (own.busy) return;
    if (!own.cur) {
      if (now.open_conflicts !== before.open_conflicts) open();
    } else if (now.open_conflicts !== before.open_conflicts) check();
    else if (isOpen(own.cur) && !own.blocked && now.head_seq > own.cursor) watchFile(now.head_seq);
  }

  function reset() {
    loads.next();
    checks.next();
    own = fresh();
    page.reset();
    body.reset();
    showSide("base");
    renderNote();
  }

  const side = (k, act) => `
    <section class="cfl-col" data-col="${k}">
      <h3><span id="cfl-who-${k}" class="who"></span></h3>
      <p id="cfl-sub-${k}" class="cfl-sub"></p>
      <div id="cfl-code-${k}" class="cfl-code"></div>
      <div id="cfl-act-${k}" class="cfl-act">${act}</div>
    </section>`;
  const use = (k) =>
    `<button type="button" id="cfl-use-${k}" class="btn" data-write aria-pressed="false">用这一份</button><p id="cfl-fate-${k}"></p>`;

  const HTML = `
    <div id="cfl-page" class="cfl-page">
      <div class="cfl-queue">
        <h2 id="cfl-title" tabindex="-1">并发冲突</h2>
        <div id="cfl-strip" class="cfl-strip" role="group" aria-label="待裁决的冲突"></div>
        <p id="cfl-last" class="cfl-last" hidden><span id="cfl-last-text" role="status"></span> <button type="button" id="cfl-last-see" class="link">回看</button></p>
        <button type="button" id="cfl-fresh" class="btn sm" hidden></button>
        <details id="cfl-old" class="menu" hidden>
          <summary id="cfl-old-sum"></summary>
          <div class="menu-panel"><ul id="cfl-old-list" aria-label="已裁决的冲突"></ul></div>
        </details>
        <details class="menu"><summary>详情</summary><div id="cfl-facts" class="menu-panel"></div></details>
      </div>
      <div id="cfl-note" class="note cfl-note" role="alert" tabindex="-1" hidden></div>
      <div id="cfl-body" class="cfl-body">
        <div class="cfl-meet plan"><svg id="cfl-meet" role="img"></svg></div>
        <div class="cfl-pick"><div id="cfl-side" class="seg" role="group" aria-label="看哪一份">
          <button type="button" id="cfl-seg-prev" data-value="prev" aria-pressed="false"></button>
          <button type="button" id="cfl-seg-base" data-value="base" aria-pressed="true"></button>
          <button type="button" id="cfl-seg-curr" data-value="curr" aria-pressed="false"></button>
        </div></div>
        <div id="cfl-tri" class="cfl-tri" data-side="base">
          ${side("prev", use("prev"))}
          <section class="cfl-col" data-col="base">
            <h3 id="cfl-mid-title" tabindex="-1"></h3>
            <p id="cfl-mid-sub" class="cfl-sub"></p>
            <div id="cfl-code-base" class="cfl-code"></div>
            <div id="cfl-act-base" class="cfl-act">
              <button type="button" id="cfl-use-base" class="btn" data-write aria-pressed="false"></button>
              <button type="button" id="cfl-commit" class="btn go" data-write hidden></button>
              <button type="button" id="cfl-undo" class="btn quiet" hidden>重新选</button>
              <p id="cfl-loss" aria-live="polite"></p>
            </div>
          </section>
          ${side("curr", use("curr"))}
        </div>
      </div>
    </div>`;

  UI.view({ id: "conflicts", title: "并发冲突", html: HTML, fill: true, mount, load, reset, pulse });
})();
