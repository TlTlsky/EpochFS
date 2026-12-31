/* 公共底座:取数、格式化、共享状态、视图登记。只建立一个全局名 UI。
   脚本按 index.html 里的顺序加载,没有构建步骤;公开接口见 README.md。 */
const UI = (() => {
  "use strict";

  const REQUEST_TIMEOUT_MS = 4500;
  const meta = (name) => document.querySelector(`meta[name="${name}"]`)?.getAttribute("content") || "";
  const csrfToken = meta("epochfs-ui-token");

  // 只有外壳可以写;视图只读,切换分支和视图要走 UI.go / UI.setBranch
  const state = {
    defaultBranch: meta("epochfs-default-branch") || "main",
    branch: meta("epochfs-default-branch") || "main",
    branches: [], // /api/branches 返回的原始行
    pulse: null, // 最近一次成功的 /api/pulse;换分支时清空
    overview: null, // 最近一次 /api/overview,只在启动、点刷新和打开状态面板时更新
    connected: true,
    expired: false, // 工作台重启过,这个页面的令牌已作废:还能看,不能改
    lastSuccess: null, // Date:最近一次成功刷新
    view: "",
    params: {},
  };

  const $ = (id) => document.getElementById(id);

  const ESCAPES = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
  const esc = (raw) => String(raw ?? "").replace(/[&<>"']/g, (c) => ESCAPES[c]);

  const pad = (n) => String(n).padStart(2, "0");
  const toDate = (t) => (t instanceof Date ? t : new Date(Number(t) / 1e6));
  const known = (t) => t instanceof Date || Number(t) > 0;
  const fmt = {
    // 时间参数可以是 Date,也可以是接口里的纳秒时间戳;0 和缺失表示未知
    hm: (t) => (known(t) ? `${pad(toDate(t).getHours())}:${pad(toDate(t).getMinutes())}` : "--:--"),
    hms: (t) => (known(t) ? `${fmt.hm(t)}:${pad(toDate(t).getSeconds())}` : "--:--:--"),
    datetime: (t) => (known(t) ? toDate(t).toLocaleString("zh-CN", { hour12: false }) : "时间未知"),
    bytes(n) {
      if (n === null || n === undefined || Number.isNaN(Number(n))) return "-";
      if (n < 1024) return `${n} B`;
      return n < 1024 * 1024 ? `${(n / 1024).toFixed(1)} KiB` : `${(n / 1024 / 1024).toFixed(2)} MiB`;
    },
    hash: (h) => (h ? String(h).slice(0, 10) : "-"),
    base: (path) => String(path).split("/").pop(),
    dir: (path) => String(path).split("/").slice(0, -1).join("/"),
  };

  // 会话属于谁:返回 .codex / .claude / .agy / .sys,颜色由 CSS 里的 --c 给出
  function who(actorId) {
    const id = String(actorId || "").toLowerCase();
    if (id.includes("codex")) return "codex";
    if (id.includes("claude")) return "claude";
    if (id.includes("antigravity") || id.includes("agy")) return "agy";
    return "sys";
  }

  /* 请求一个接口。抛出的错误带有:
     offline = true   没有收到答复(连不上或超时),POST 可能已经执行
     status / code / payload   服务端给出的错误 */
  async function api(path, { method = "GET", body, timeoutMs = REQUEST_TIMEOUT_MS } = {}) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    const headers = {};
    if (method === "POST") {
      headers["Content-Type"] = "application/json";
      headers["X-EpochFS-UI-Token"] = csrfToken;
    }
    let resp;
    let text;
    try {
      resp = await fetch(path, {
        method,
        headers,
        body: body ? JSON.stringify(body) : undefined,
        signal: controller.signal,
        cache: "no-store",
      });
      text = await resp.text();
    } catch (_err) {
      throw Object.assign(new Error("没有收到工作台服务的答复。"), { offline: true });
    } finally {
      clearTimeout(timer);
    }
    let data;
    try {
      data = JSON.parse(text);
    } catch (_err) {
      if (resp.ok) throw new Error("工作台返回了无效数据，请刷新后重试。");
      data = { error: text };
    }
    if (!resp.ok) {
      if (resp.status === 403 && method === "POST" && !(await sameSession())) {
        state.expired = true;
        data.error = "工作台重启过，这个请求没有执行，重新载入页面后再试。";
      }
      throw Object.assign(new Error(data?.error || `请求失败（HTTP ${resp.status}）`), {
        status: resp.status,
        code: data?.code,
        payload: data,
      });
    }
    return data;
  }

  // 令牌每次启动都会换。问不到时当作没换,由服务端把关
  async function sameSession() {
    try {
      const html = await (await fetch("/", { cache: "no-store" })).text();
      const now = new DOMParser().parseFromString(html, "text/html").querySelector('meta[name="epochfs-ui-token"]')?.content;
      return !now || now === csrfToken;
    } catch (_err) {
      return true;
    }
  }

  // 拼查询串,跳过空值:UI.query("/api/history", { branch, path: "" })
  function query(path, params) {
    const q = new URLSearchParams();
    for (const [k, v] of Object.entries(params || {})) {
      if (v !== null && v !== undefined && v !== "") q.set(k, String(v));
    }
    const s = q.toString();
    return s ? `${path}?${s}` : path;
  }

  /* 丢弃迟到的答复:
       const turn = gate.next();  const data = await UI.api(...);  if (!turn.current) return;
     gate.next() 会让之前发出的全部作废,切换分支时在 reset() 里调一次。 */
  function gate() {
    let latest = 0;
    return {
      next() {
        const mine = ++latest;
        return {
          get current() {
            return mine === latest;
          },
        };
      },
    };
  }

  const store = {
    get(key) {
      try {
        return window.localStorage?.getItem(`epochfs-${key}`) ?? null;
      } catch (_err) {
        return null;
      }
    },
    set(key, value) {
      try {
        if (value === null) window.localStorage?.removeItem(`epochfs-${key}`);
        else window.localStorage?.setItem(`epochfs-${key}`, String(value));
      } catch (_err) {
        // 浏览器禁用了存储:本次有效,刷新后不保留
      }
    },
  };

  const views = new Map();
  /* 登记一个视图。各方法见 README.md 的“视图接口”。 */
  function view(def) {
    views.set(def.id, def);
  }

  return { $, esc, fmt, who, api, sameSession, query, gate, store, state, view, views };
})();
