/* 分支合并:选择两个分支,预览、处理冲突、确认。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, toast, state } = UI;

  const own = {
    // 屏幕上可以确认的合并预览 { body, token }；没有时为 null
    mergePreview: null,
    // 对冲突的选择：路径 -> { choice, token }；choice 为 "union" 时表示两边的行都保留
    mergeChoices: new Map(),
    mergeRequest: 0,
    mergeTestCommand: null,
  };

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
    own.mergePreview = null;
    own.mergeRequest += 1;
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
    $("merge-run-test").disabled = busy || !own.mergeTestCommand;
  }

  function mergeAlertBox(kind, text) {
    return `<div class="${kind === "error" ? "note" : "said"}">${esc(text)}</div>`;
  }

  async function load() {
    await UI.loadBranches();
    const branches = state.branches.map((b) => b.branch_id);
    const fill = (id, fallback) => {
      const sel = $(id);
      const keep = branches.includes(sel.value) ? sel.value : fallback;
      sel.innerHTML = branches
        .map((b) => `<option value="${esc(b)}"${b === keep ? " selected" : ""}>${esc(b)}</option>`)
        .join("");
    };
    const target = branches.includes("main") ? "main" : branches[0];
    fill("merge-target", target);
    fill("merge-source", branches.find((b) => b !== target) || target);
    try {
      const data = await api("/api/merge");
      own.mergeTestCommand = data.test_command || null;
      setMergeBusy($("btn-merge-preview").disabled);
      $("merge-test-info").innerHTML = own.mergeTestCommand
        ? `确认合并时一定会运行测试：<code>${esc(own.mergeTestCommand)}</code>`
        : "没有配置测试。启动工作台时加 <code>--merge-test \"&lt;命令&gt;\"</code> 才能运行测试；出于安全考虑，不能在网页里填写命令。";
      // 页面刷新后，仍在进行的合并要看得到结果
      if (data.job && data.job.state === "running" && !$("btn-merge-preview").disabled) {
        invalidateMergePreview();
        await followMergeJob(data.job, null, own.mergeRequest);
      }
    } catch (err) {
      toast("读取合并状态失败：" + err.message, true);
    }
  }

  function mergeBody() {
    const resolve = [];
    const union = [];
    own.mergeChoices.forEach((v, path) => {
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
    const preview = own.mergePreview;
    if (!preview) return;
    invalidateMergePreview();
    await startMergeJob(
      "/api/merge/execute",
      Object.assign({ plan_token: preview.token }, preview.body),
      preview.body
    );
  }

  async function startMergeJob(path, payload, body) {
    const request = own.mergeRequest;
    setMergeBusy(true);
    try {
      const started = await api(path, { method: "POST", body: payload, timeoutMs: 15000 });
      if (request !== own.mergeRequest) return;
      await followMergeJob(started.job, body, request);
    } catch (err) {
      if (request !== own.mergeRequest) return;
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
    $("merge-result").innerHTML = `<div class="empty-placeholder">正在${doing} ${esc(job.source)} → ${esc(job.target)}，有测试时可能需要较长时间...</div>`;
    let current = job;
    while (current && current.state === "running") {
      await new Promise((resolve) => setTimeout(resolve, 400));
      if (request !== own.mergeRequest) return;
      try {
        current = (await api("/api/merge")).job;
      } catch (_err) {
        // 断线由顶部横幅提示；恢复后继续查询
      }
      if (request !== own.mergeRequest) return;
    }
    setMergeBusy(false);
    if (!current || current.id !== job.id || current.action !== job.action) {
      $("merge-result").innerHTML = mergeAlertBox("error", `${doing}的结果已经查不到了。请重新预览，显示“无需合并”就说明已经合入。`);
    } else if (current.state === "failed") {
      $("merge-result").innerHTML = mergeAlertBox("error", `${doing}出错：${current.error}`);
    } else {
      renderMergeReport(current.report, body);
      if (current.action === "execute") UI.refreshOverview();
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

    const parts = [`<div id="merge-status" data-status="${esc(rep.status)}">${mergeAlertBox(...banner)}</div>`];
    const list = (paths) => `<ul class="merge-list">${paths.map((p) => `<li class="mono">${esc(p)}</li>`).join("")}</ul>`;
    const block = (title, html) => parts.push(`<section class="merge-block"><h3>${title}</h3>${html}</section>`);

    if (rep.refusal && rep.refusal.paths) parts.push(list(rep.refusal.paths));
    if (rep.status === "refused" && rep.refusal && rep.refusal.code === "plan_changed") {
      parts.push('<button type="button" class="btn go" data-merge-again>重新预览</button>');
    }
    if (rep.base) {
      const at = (v) => `<code>${esc(v.branch)}@seq:${v.seq}</code>`;
      parts.push(`<p class="muted small">源版本 ${at(rep.source)} · 目标版本 ${at(rep.target)} · 共同版本 ${at(rep.base)}</p>`);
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
          (body && rep.status !== "merged" ? '<p><button type="button" class="btn sm" data-merge-forget>清除选择并重新预览</button></p>' : "")
      );
    }
    // 有冲突时，提醒和测试都要等冲突解决后才有意义，与命令行一致
    if (rep.base && !unresolved) {
      block("接口变化提醒", renderMergeAlerts(rep));
      block("测试", renderMergeTest(rep));
    }
    if (rep.notices.length) block("注意", list(rep.notices.map(mergeNoticeText)));
    if (rep.reintroduced.length) block(`${esc(dst)} 曾用恢复撤掉、这次会带回来的改动`, list(rep.reintroduced));
    if (rep.not_brought_back.length) block(`${esc(dst)} 以前合并后单独恢复过、这次不会重新带入的路径`, list(rep.not_brought_back));
    if (rep.kept_dirs.length) block("源分支删除了、但因为里面有被忽略的文件而保留的目录", list(rep.kept_dirs));
    if (rep.text_merged.length) block("两边都改过、已按行合并的文件", list(rep.text_merged));
    if (rep.changed_paths.length) block(`目标分支${rep.status === "merged" ? "已" : "将"}改动的路径（${rep.changed_paths.length}）`, list(rep.changed_paths));
    if (rep.undo_revision) {
      block("撤销", `<p>在终端运行 <code>epochfs restore ${esc(rep.undo_revision)} --branch ${esc(dst)}</code>。${esc(dst)} 从现在起的新提交也会一并撤掉。</p>`);
    }
    $("merge-result").innerHTML = parts.join("");

    if (rep.status === "ready" && rep.plan_token && body) {
      own.mergePreview = { body, token: rep.plan_token };
      const test = own.mergeTestCommand ? "确认后先运行测试，通过才会合并。" : "没有配置测试，合并前不会运行测试。";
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
      const chosen = own.mergeChoices.get(c.path);
      const isText = c.kind === "text";
      const option = (value, label) =>
        `<label class="check"><input type="radio" name="merge-choice-${i}" value="${value}" data-merge-path="${esc(c.path)}" data-merge-token="${esc(c.token)}"${chosen && chosen.token === c.token && chosen.choice === value ? " checked" : ""}> <span>${label}</span></label>`;
      const choices = MERGE_NO_CHOICE.includes(c.kind)
        ? '<p class="muted small">这种冲突不能靠选择一边解决，请在分支里修改后重新预览。</p>'
        : `<fieldset class="merge-choices" aria-label="${esc(c.path)} 的处理方式">
            ${option("source", "整个文件采用源分支")}
            ${option("target", "整个文件采用目标分支")}
            ${option("base", "退回共同版本")}
            ${isText ? option("union", "冲突处两边的行都保留") : ""}
          </fieldset>`;
      const hint = c.only_insertions ? "<p>两边都只是新增行，例如更新日志。如果都要，可选“两边的行都保留”。</p>" : "";
      const text = texts.get(c.path);
      return `<div class="merge-item" data-merge-conflict="${esc(c.path)}">
        <strong class="mono">${esc(c.path)}</strong>：${esc(mergeConflictText(c))}
        ${hint}${text ? renderMarkedText(text) : isText ? '<p class="muted small">冲突较多，这个文件的内容没有显示。</p>' : ""}${choices}</div>`;
    });
    return (
      items.join("") +
      `<p class="muted small">需要改写内容时，可先把 ${esc(rep.target.branch)} 合入 ${esc(rep.source.branch)}，在那里改好并测试，再回来合并。</p>
      <button type="button" class="btn go" data-merge-again>按以上选择重新预览</button>`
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
      return `<span class="${cls}">${esc(line) || " "}</span>`;
    });
    const cut = t.truncated ? '<p class="muted small">内容较长，后面的部分没有显示。</p>' : "";
    return `<div class="merge-text" tabindex="0" role="region" aria-label="${esc(t.path)} 的冲突内容">${lines.join("")}</div>${cut}`;
  }

  function renderMergeAlerts(rep) {
    const complete = rep.readset_coverage === "complete";
    const items = rep.alerts.map((a) => {
      const remover = a.removed_by_source ? rep.source.branch : rep.target.branch;
      const user = a.removed_by_source ? rep.target.branch : rep.source.branch;
      const reads = rep.stale_reads.filter((r) => r.path === a.removed_in);
      const evidence = reads.map((r) => {
        const when = r.first_read_ns > 0 ? fmt.datetime(r.first_read_ns) : "时间未知";
        const shared = r.shared_session ? "（多个 Claude 共用这个会话，无法区分）" : "";
        return `<li>会话 <code>${esc(r.session_id)}</code>（${esc(r.branch)}）读过旧版本，首次读取：${esc(when)}${shared}</li>`;
      });
      if (!complete) {
        evidence.push(`<li><strong>无法确认</strong>${reads.length ? "是否还有其他会话" : "是否有会话"}读过旧版本：读取记录不完整</li>`);
      } else if (!reads.length) {
        evidence.push("<li>读取记录完整，没有写过代码的会话读过旧版本</li>");
      }
      const more = [];
      if (a.still_elsewhere === true) more.push(`${remover} 的其他文件里仍有这个名字，可能只是移动了。`);
      if (a.language_unverified) more.push("这项检查没有在该语言上试验过。");
      return `<div class="merge-item" data-merge-alert="${esc(a.name)}">
        <strong class="mono">${esc(a.name)}</strong> 已从 ${esc(remover)} 的 <code>${esc(a.removed_in)}</code> 里消失，但 ${esc(user)} 的新代码用到了它：<code>${esc(a.used_in)}</code> 第 ${a.lines.slice(0, 5).join("、")} 行
        ${more.length ? `<p>${esc(more.join(""))}</p>` : ""}
        <p>读取证据：</p><ul class="merge-list">${evidence.join("")}</ul></div>`;
    });
    if (!items.length) {
      items.push('<p>没有发现一边删掉、另一边新用到的名字。</p>');
      if (!complete) items.push('<p>读取记录不完整，<strong>无法确认</strong>有没有会话读过已被改动的旧版本。</p>');
    }
    if (rep.alerts_not_checked.length) {
      items.push(`<p>以下文件无法检查：${rep.alerts_not_checked.map((p) => `<code>${esc(p)}</code>`).join("、")}</p>`);
    }
    items.push('<p class="muted small">这项检查发现不了“名字没变、行为变了”的情况，只有测试能发现。</p>');
    return items.join("");
  }

  function renderMergeTest(rep) {
    const t = rep.test;
    if (!t) return mergeAlertBox("warn", "未运行测试");
    if (t.passed) return mergeAlertBox("ok", "通过：" + t.command);
    const how = t.exit_code !== null ? `退出码 ${t.exit_code}` : t.timed_out ? "超时" : "被终止";
    const copy = t.copy ? `<p>测试用的副本保留到下次合并：<code>${esc(t.copy)}</code></p>` : "";
    return `${mergeAlertBox("error", `失败（${how}）：${t.command}`)}${copy}<p class="muted small">测试的输出在运行 epochfs ui 的终端里。</p>`;
  }

  // 改动表单或裁决后，屏幕上的预览作废
  function mount() {
    $("form-merge").addEventListener("submit", (e) => {
      e.preventDefault();
      previewMerge();
    });
    ["merge-source", "merge-target"].forEach((id) =>
      $(id).addEventListener("change", () => {
        own.mergeChoices.clear();
        resetMergeResult();
      })
    );
    ["merge-run-test", "merge-reintroduce"].forEach((id) => $(id).addEventListener("change", resetMergeResult));
    $("merge-result").addEventListener("change", (e) => {
      const radio = e.target.closest("input[data-merge-path]");
      if (!radio) return;
      invalidateMergePreview();
      own.mergeChoices.set(radio.dataset.mergePath, { choice: radio.value, token: radio.dataset.mergeToken });
    });
    $("merge-result").addEventListener("click", (e) => {
      if (e.target.closest("[data-merge-again]")) {
        previewMerge();
      } else if (e.target.closest("[data-merge-forget]")) {
        own.mergeChoices.clear();
        previewMerge();
      }
    });
    $("btn-merge-execute").addEventListener("click", executeMerge);
  }

  // 合并不依赖当前分支;正在进行的合并继续显示
  function reset() {
    if (!$("btn-merge-preview").disabled) resetMergeResult();
  }

  const HTML = `
    <div class="section-card">
      <div class="pane-header">
        <div>
          <h2>安全合并（<code>epochfs merge</code>）</h2>
          <p class="section-desc">先预览，再确认。确认时只合并屏幕上的这一份预览；预览后任一分支有变化，都要重新预览。有冲突或测试失败时，目标分支不变。</p>
        </div>
      </div>
      <form id="form-merge" class="cp-create-form">
        <div class="labeled">
          <label for="merge-source">源分支（提供改动，不会被修改）</label>
          <select id="merge-source" class="field"></select>
        </div>
        <div class="labeled">
          <label for="merge-target">目标分支（接收改动）</label>
          <select id="merge-target" class="field"></select>
        </div>
        <div class="filter-actions">
          <button id="btn-merge-preview" type="submit" class="btn go">预览合并</button>
        </div>
        <div class="merge-options">
          <label class="check"><input id="merge-run-test" type="checkbox" disabled> <span>预览时也运行测试</span></label>
          <label class="check"><input id="merge-reintroduce" type="checkbox"> <span>允许带回目标分支曾用恢复撤掉的改动</span></label>
          <span id="merge-test-info" class="muted small"></span>
        </div>
      </form>
      <div id="merge-result" aria-live="polite">
        <div class="empty-placeholder">选择两个分支后点击“预览合并”。预览不会修改目标分支。</div>
      </div>
      <div id="merge-confirm-bar" class="confirm" hidden>
        <span id="merge-confirm-text" class="confirm-text"></span>
        <button id="btn-merge-execute" data-write type="button" class="btn go" disabled>确认合并</button>
      </div>
    </div>
  `;

  UI.view({ id: "merge", title: "分支合并", html: HTML, mount, load, reset });
})();
