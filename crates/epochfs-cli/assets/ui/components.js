/* 有行为的公共组件:区域状态、提示、分段控件、下拉面板、分栏、图纸颗粒。 */
(() => {
  "use strict";
  const { esc, fmt, store } = UI;

  function stateBox(kind, { title = "", hint = "", cmd = "", action } = {}) {
    const box = document.createElement("div");
    box.className = "state";
    box.dataset.kind = kind;
    box.setAttribute("role", kind === "error" || kind === "stale" ? "alert" : "status");
    box.innerHTML =
      `<p class="state-title">${esc(title)}</p>` +
      (hint ? `<p class="state-hint">${esc(hint)}</p>` : "") +
      (cmd ? `<code class="cmd">${esc(cmd)}</code>` : "") +
      (action ? `<div class="state-act"><button type="button" class="btn sm">${esc(action.label)}</button></div>` : "");
    if (action) box.querySelector("button")?.addEventListener("click", action.run);
    return box;
  }

  /* 一块会取数的区域。内容照常写在 el 的子元素里,状态由这里加在最前面:
     loading/empty/error 会盖住内容;已有内容时出错只加一条“数据过时”,内容保留。 */
  function region(el) {
    let box = null;
    let loadedAt = null;
    const put = (kind, options) => {
      box?.remove();
      box = null;
      if (options) {
        box = stateBox(kind, options);
        el.prepend(box);
      }
      el.dataset.region = kind;
      el.setAttribute("aria-busy", "false");
    };
    put("loading", { title: "正在读取…" }); // 首次取数之前不露出空表格
    return {
      // 刷新已有内容时不清空、不闪,只标记 aria-busy
      loading(title = "正在读取…") {
        if (loadedAt) el.setAttribute("aria-busy", "true");
        else put("loading", { title });
      },
      ready() {
        loadedAt = new Date();
        put("ready");
      },
      // options: { title, hint, cmd: 可复制的命令, action: { label, run } }
      empty(options) {
        loadedAt = null;
        put("empty", options);
      },
      // what 写成“历史记录”这样的名词;retry 是重新取数的函数
      error(what, err, retry) {
        const action = retry && { label: "重试", run: retry };
        if (loadedAt) {
          put("stale", { title: `没能刷新${what}，下面是 ${fmt.hms(loadedAt)} 的内容`, hint: err.message, action });
        } else {
          put("error", { title: `没能读取${what}`, hint: err.message, action });
        }
      },
      // 切换分支时调用:旧内容不再有效
      reset() {
        loadedAt = null;
        put("loading", { title: "正在读取…" });
      },
    };
  }

  const TOAST_MS = 6000;
  /* 右下角提示。成功的 6 秒后消失,悬停或聚焦时不走;出错的要手动关。切换视图时全部清掉。 */
  function toast(message, isError = false) {
    const item = document.createElement("div");
    item.className = "toast";
    if (isError) item.setAttribute("role", "alert");
    const text = document.createElement("p");
    text.textContent = message;
    const close = document.createElement("button");
    close.type = "button";
    close.textContent = "×";
    close.setAttribute("aria-label", "关闭提示");
    close.addEventListener("click", () => item.remove());
    item.append(text, close);
    UI.$("toast-container").append(item);
    if (isError) return;
    const expire = () => {
      if (item.matches(":hover,:focus-within")) setTimeout(expire, 1000);
      else item.remove();
    };
    setTimeout(expire, TOAST_MS);
  }

  /* 分段控件:<div class="seg"><button data-value="a" aria-pressed="true">…。返回 set(value)。 */
  function segmented(el, onChange) {
    const set = (value) => {
      el.querySelectorAll("button").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.value === value)));
    };
    el.addEventListener("click", (e) => {
      const b = e.target.closest("button[data-value]");
      if (!b || b.getAttribute("aria-pressed") === "true") return;
      set(b.dataset.value);
      onChange(b.dataset.value);
    });
    return set;
  }

  /* 分栏。handle 是 .split;拖动、方向键调整,双击复位。
     结果以百分比写进 target 的 cssVar;key 给出时记住位置。onResize 可用来重画图。 */
  function splitter(handle, { target = handle.parentElement, cssVar, initial, min, max, key, onResize }) {
    const vertical = handle.dataset.axis === "y";
    let value = initial;
    let grab = null;
    const apply = (next, save) => {
      value = Math.min(max, Math.max(min, next));
      target.style.setProperty(cssVar, `${value}%`);
      handle.setAttribute("aria-valuenow", String(Math.round(value)));
      if (save && key) store.set(`split-${key}`, value);
      onResize?.(value);
    };
    handle.tabIndex = 0;
    handle.setAttribute("role", "separator");
    handle.setAttribute("aria-orientation", vertical ? "horizontal" : "vertical");
    handle.setAttribute("aria-valuemin", String(min));
    handle.setAttribute("aria-valuemax", String(max));
    const at = (e) => (vertical ? e.clientY : e.clientX);
    handle.addEventListener("pointerdown", (e) => {
      e.preventDefault();
      handle.setPointerCapture(e.pointerId);
      handle.classList.add("held");
      document.body.classList.add("splitting");
      grab = { from: at(e), value, size: target[vertical ? "clientHeight" : "clientWidth"] };
    });
    handle.addEventListener("pointermove", (e) => {
      if (grab) apply(grab.value + ((at(e) - grab.from) / grab.size) * 100);
    });
    const drop = () => {
      if (!grab) return;
      grab = null;
      handle.classList.remove("held");
      document.body.classList.remove("splitting");
      apply(value, true);
    };
    handle.addEventListener("pointerup", drop);
    handle.addEventListener("pointercancel", drop);
    handle.addEventListener("dblclick", () => apply(initial, true));
    handle.addEventListener("keydown", (e) => {
      const step = { ArrowLeft: -2, ArrowUp: -2, ArrowRight: 2, ArrowDown: 2 }[e.key];
      const wanted = vertical ? ["ArrowUp", "ArrowDown"] : ["ArrowLeft", "ArrowRight"];
      if (e.key === "Home") apply(min, true);
      else if (e.key === "End") apply(max, true);
      else if (wanted.includes(e.key)) apply(value + step, true);
      else return;
      e.preventDefault();
    });
    const saved = key ? Number.parseFloat(store.get(`split-${key}`)) : Number.NaN;
    apply(Number.isFinite(saved) ? saved : initial);
  }

  // 下拉面板:点外面或按 Escape 收起
  document.addEventListener("click", (e) => {
    document.querySelectorAll(".menu[open]").forEach((m) => {
      if (!m.contains(e.target)) m.open = false;
    });
  });
  document.addEventListener("keydown", (e) => {
    if (e.key !== "Escape") return;
    document.querySelectorAll(".menu[open]").forEach((m) => {
      m.open = false;
      m.querySelector("summary").focus();
    });
  });

  // 断线时不发出修改请求:会改数据的按键都要带 data-write
  document.addEventListener(
    "click",
    (e) => {
      if ((UI.state.connected && !UI.state.expired) || !e.target.closest?.("[data-write]")) return;
      e.preventDefault();
      e.stopPropagation();
    },
    true
  );

  // 图纸的颗粒:本地生成一小块,供 .plan 使用;没有 canvas 时就是平的纸
  const canvas = document.createElement("canvas");
  const pen = canvas.getContext?.("2d");
  if (pen) {
    const n = 160;
    canvas.width = canvas.height = n;
    const noise = pen.createImageData(n, n);
    for (let i = 0, k = 7; i < n * n; i += 1) {
      k = (k * 16807) % 2147483647;
      noise.data.set([k % 255, k % 255, k % 255, 10], i * 4);
    }
    pen.putImageData(noise, 0, 0);
    document.documentElement.style.setProperty("--grain", `url(${canvas.toDataURL()})`);
  }

  Object.assign(UI, { region, toast, segmented, splitter });
})();
