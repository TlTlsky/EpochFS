/* 检查点与恢复:创建、预览并恢复,以及存储一致性检查。 */
(() => {
  "use strict";
  const { $, esc, fmt, api, region, toast, state } = UI;

  let listRegion;
  const own = {
    // 屏幕上已核对、可提交的恢复预览 { branch, cpName, token }；没有可提交的预览时为 null
    restorePreview: null,
    restorePreviewRequest: 0,
    restoreBusy: false,
  };

  async function loadCheckpoints() {
    const branch = state.branch;
    listRegion.loading("正在读取检查点…");
    try {
      const data = await api("/api/checkpoints?branch=" + encodeURIComponent(branch));
      if (branch !== state.branch) return;
      const list = (data && data.checkpoints) || [];
      const tbody = $("checkpoints-tbody");
      if (!list.length) {
        tbody.innerHTML = "";
        listRegion.empty({ title: "还没有检查点", hint: "在上方填写名称，记下当前版本，之后可以恢复到这里。" });
        return;
      }
      listRegion.ready();
      tbody.innerHTML = list
        .slice()
        .reverse()
        .map((cp) => {
          return `<tr>
            <td class="mono"><strong>${esc(cp.name)}</strong></td>
            <td class="mono">@seq:${cp.seq}</td>
            <td class="mono">${esc(fmt.hash(cp.tree_root))}</td>
            <td>${esc(cp.note || "-")}</td>
            <td>
              <button type="button" class="btn sm" data-preview-cp="${esc(cp.name)}">恢复前核对差异</button>
            </td>
          </tr>`;
        })
        .join("");
    } catch (err) {
      if (branch === state.branch) listRegion.error("检查点", err, loadCheckpoints);
    }
  }

  async function createCheckpoint(ev) {
    ev.preventDefault();
    const name = $("cp-name-input").value.trim();
    const note = $("cp-note-input").value.trim();
    if (!name) return;

    try {
      const res = await api("/api/checkpoints", {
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
      toast(`已创建检查点 "${cp.name}"（事件序号 @seq:${cp.seq}）`, false);
      await Promise.all([UI.refreshOverview(), loadCheckpoints()]);
    } catch (err) {
      toast("创建检查点失败：" + err.message, true);
    }
  }

  // 作废当前预览并丢弃仍在途的预览响应；重新预览成功之前不能提交恢复
  function invalidateRestorePreview() {
    own.restorePreview = null;
    own.restorePreviewRequest += 1;
    $("btn-confirm-restore").disabled = true;
  }

  function closeRestorePreview() {
    invalidateRestorePreview();
    $("restore-preview-panel").hidden = true;
  }

  async function previewCheckpointRestore(cpName) {
    closeRestorePreview();
    const request = own.restorePreviewRequest;
    const branch = state.branch;
    $("restore-error-box").hidden = true;
    $("restore-force-checkbox").checked = false;

    const params = new URLSearchParams();
    params.set("branch", branch);
    params.set("preview_cp", cpName);

    try {
      const data = await api("/api/checkpoints?" + params.toString());
      if (request !== own.restorePreviewRequest) return;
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
              <td class="mono"><strong>${esc(f.rel_path)}</strong></td>
              <td>${esc(f.delta_kind_zh)}</td>
              <td class="mono">${fmt.bytes(f.before_size)}</td>
              <td class="mono">${fmt.bytes(f.after_size)}</td>
            </tr>`;
          })
          .join("");
      }
      own.restorePreview = { branch, cpName, token: data.preview_token };
      $("btn-confirm-restore").disabled = own.restoreBusy;
      $("restore-preview-panel").hidden = false;
    } catch (err) {
      if (request !== own.restorePreviewRequest) return;
      toast("预览检查点差异失败：" + err.message, true);
    }
  }

  async function confirmExecuteRestore() {
    // 只提交屏幕上这份预览的分支与检查点，不读取当前页面状态
    const preview = own.restorePreview;
    if (!preview || own.restoreBusy || preview.branch !== state.branch) return;
    own.restoreBusy = true;
    const force = $("restore-force-checkbox").checked;
    const errBox = $("restore-error-box");
    errBox.hidden = true;
    $("btn-confirm-restore").disabled = true;

    try {
      const rep = await api("/api/restore", {
        method: "POST",
        body: {
          branch: preview.branch,
          rev: preview.cpName,
          paths: [],
          force,
          preview_token: preview.token,
        },
      });
      if (own.restorePreview === preview) closeRestorePreview();
      toast(
        `已将分支 "${preview.branch}" 安全恢复至 "${preview.cpName}"（还原 ${rep.restored_files} 个文件，删除 ${rep.deleted_files} 个多余文件，审计事件 #${rep.audit_seq}）`,
        false
      );
      await Promise.all([UI.refreshOverview(), loadCheckpoints()]);
    } catch (err) {
      if (own.restorePreview === preview) {
        errBox.textContent = err.message;
        errBox.hidden = false;
        if (err.payload && err.payload.code === "PREVIEW_STALE") {
          invalidateRestorePreview();
        } else {
          $("btn-confirm-restore").disabled = false;
        }
      }
      toast("恢复受阻：" + err.message, true);
    } finally {
      own.restoreBusy = false;
      $("btn-confirm-restore").disabled = !own.restorePreview;
    }
  }

  async function runFsck(incremental, verifyContent) {
    const card = $("fsck-result-card");
    card.innerHTML = '<div class="empty-placeholder">正在执行存储一致性自检，请稍候...</div>';
    try {
      const rep = await api("/api/fsck", {
        method: "POST",
        timeoutMs: 25000,
        body: {
          branch: state.branch,
          incremental: Boolean(incremental),
          verify_content: Boolean(verifyContent),
        },
      });
      const okBadge = rep.ok
        ? '<span class="badge whole">一致性巡检通过 (OK)</span>'
        : '<span class="badge broken">检出一致性错误 (FAILED)</span>';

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
          ? `<div class="said"><strong>错误明细：</strong><br>${rep.errors.map(esc).join("<br>")}</div>`
          : "";
      const warnHtml =
        rep.warnings && rep.warnings.length
          ? `<div class="muted small">提示信息：${rep.warnings.map(esc).join("；")}</div>`
          : "";

      card.innerHTML = `
        <div class="attr-title-row">
          <h3>分支 <code>${esc(rep.branch)}</code> 一致性巡检报告</h3>
          ${okBadge}
        </div>
        <div class="fsck-kv-grid">
          <div class="attr-cell">
            <span class="attr-cell-label">巡检执行模式</span>
            <span class="attr-cell-val">${esc(modeMap[rep.mode] || rep.mode)}</span>
          </div>
          <div class="attr-cell">
            <span class="attr-cell-label">增量水位线状态</span>
            <span class="attr-cell-val">${esc(incText)}</span>
          </div>
          <div class="attr-cell">
            <span class="attr-cell-label">本次扫描 WAL 帧数 / 有效字节</span>
            <span class="attr-cell-val mono">${wal.frames ?? 0} 帧（${fmt.bytes(wal.valid_len ?? 0)}）</span>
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
      card.innerHTML = `<div class="said">自检执行失败：${esc(err.message)}</div>`;
    }
  }

  function mount() {
    listRegion = region($("checkpoints-region"));
    $("form-create-checkpoint").addEventListener("submit", createCheckpoint);
    $("checkpoints-tbody").addEventListener("click", (e) => {
      const button = e.target.closest("button[data-preview-cp]");
      if (button) previewCheckpointRestore(button.getAttribute("data-preview-cp"));
    });
    $("btn-close-preview").addEventListener("click", closeRestorePreview);
    $("btn-confirm-restore").addEventListener("click", confirmExecuteRestore);
    $("btn-fsck-incremental").addEventListener("click", () => runFsck(true, false));
    $("btn-fsck-full").addEventListener("click", () => runFsck(false, true));
  }

  async function load() {
    await loadCheckpoints();
  }

  // 切换分支后,旧分支的预览不能再提交
  function reset() {
    closeRestorePreview();
    listRegion.reset();
    $("checkpoints-tbody").textContent = "";
  }

  const HTML = `
    <div class="two-col-grid">
      <!-- 左栏：新建检查点、列表与恢复前核对差异 -->
      <div class="section-card">
        <div class="pane-header">
          <div>
            <h2>检查点</h2>
            <p class="section-desc">确认前请核对受影响的文件。恢复会保留原有历史，并追加一条审计记录。</p>
          </div>
        </div>

        <form id="form-create-checkpoint" class="cp-create-form">
          <div class="labeled">
            <label for="cp-name-input">新建检查点名称</label>
            <input id="cp-name-input" type="text" class="field" required pattern="[A-Za-z0-9._-]+" placeholder="如 cp-before-edit（字母/数字/._-）">
          </div>
          <div class="labeled cp-note-field">
            <label for="cp-note-input">中文备注（可选）</label>
            <input id="cp-note-input" type="text" class="field" placeholder="如：批量重构前安全基线">
          </div>
          <div class="filter-actions">
            <button id="btn-create-cp" data-write type="submit" class="btn go">新建检查点</button>
          </div>
        </form>

        <div id="checkpoints-region" class="table-wrap" tabindex="0" role="region" aria-label="检查点列表">
          <table class="table" aria-label="命名检查点列表">
            <thead>
              <tr>
                <th>名称</th>
                <th>事件序号</th>
                <th>文件树根摘要</th>
                <th>备注</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody id="checkpoints-tbody"></tbody>
          </table>
        </div>

        <!-- 恢复前差异核对面板 -->
        <div id="restore-preview-panel" class="restore-preview-panel" hidden>
          <div class="pane-header">
            <h3 id="restore-preview-title">恢复前受影响文件核对</h3>
            <button id="btn-close-preview" type="button" class="btn">取消</button>
          </div>
          <div id="restore-error-box" class="note" role="alert" hidden></div>
          <div class="table-wrap" tabindex="0" role="region" aria-label="恢复影响的文件">
            <table class="table" aria-label="恢复受影响文件清单">
              <thead>
                <tr>
                  <th>受影响路径</th>
                  <th>恢复变更动作</th>
                  <th>当前工作树大小</th>
                  <th>恢复目标大小</th>
                </tr>
              </thead>
              <tbody id="restore-preview-tbody"></tbody>
            </table>
          </div>
          <div class="confirm">
            <label class="check">
              <input id="restore-force-checkbox" type="checkbox">
              <span>强制分离未关闭的写入文件句柄（<code>--force</code>，旧写句柄后续写入将返回 <code>ESTALE</code>）</span>
            </label>
            <button id="btn-confirm-restore" data-write type="button" class="btn danger">确认执行安全恢复</button>
          </div>
        </div>
      </div>

      <!-- 右栏：WAL / SQLite / CAS 一致性巡检 (fsck) -->
      <div class="section-card">
        <div class="pane-header">
          <div>
            <h2>一致性检查</h2>
            <p class="section-desc">增量检查关注上次检查后的变化。全量检查会重新计算文件的内容摘要。</p>
          </div>
        </div>

        <div class="fsck-actions-row">
          <button id="btn-fsck-incremental" type="button" class="btn go">快速增量自检（--incremental）</button>
          <button id="btn-fsck-full" type="button" class="btn">全量内容哈希自检（--verify-content）</button>
        </div>

        <div id="fsck-result-card" class="fsck-result-card">
          <div class="empty-placeholder">点击上方按钮执行增量或全量一致性自检，核验 WAL 帧、SQLite 索引、CAS 对象仓与工作目录状态。</div>
        </div>
      </div>
    </div>
  `;

  UI.view({ id: "checkpoints", title: "检查点与恢复", html: HTML, mount, load, reset });
})();
