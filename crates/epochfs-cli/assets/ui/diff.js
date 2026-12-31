/* 差异组件。冲突、合并、时间线都用它显示差异,不要在视图里另写一份。 */
(() => {
  "use strict";
  const { esc } = UI;

  /* payload 是 /api/diff 的返回,或自己拼的 { rows, is_binary, truncated }。
     rows: [{ change_kind: equal|add|delete|modify, left_lineno, left_text, right_lineno, right_text }]
     返回 HTML 字符串,内容已转义。 */
  function html(diffPayload, { left: leftHeader, right: rightHeader } = {}) {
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
          <td class="${lCodeCls}">${lHas ? esc(r.left_text ?? "") : ""}</td>
          <td class="${rNumCls}">${rHas ? r.right_lineno : ""}</td>
          <td class="sbs-sign ${rHas && rSign === "+" ? "sbs-cell-add" : ""}">${rHas ? rSign : ""}</td>
          <td class="${rCodeCls}">${rHas ? esc(r.right_text ?? "") : ""}</td>
        </tr>`;
      })
      .join("");

    const truncBanner = diffPayload.truncated
      ? '<div class="said">提示：文件较大，已对超出上限的行进行安全截断展示。</div>'
      : "";

    return `${truncBanner}
      <table class="sbs-diff-table" aria-label="左右双栏并排文本差异">
        <thead>
          <tr>
            <th class="sbs-col-num">行号</th>
            <th class="sbs-col-sign"><span class="sr-only">增删</span></th>
            <th class="sbs-left-end">${esc(leftHeader || "修改前文本")}</th>
            <th class="sbs-col-num">行号</th>
            <th class="sbs-col-sign"><span class="sr-only">增删</span></th>
            <th>${esc(rightHeader || "修改后文本")}</th>
          </tr>
        </thead>
        <tbody>${htmlRows}</tbody>
      </table>`;
  }

  UI.diff = { html };
})();
