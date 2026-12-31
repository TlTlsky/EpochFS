/* 在首屏绘制之前套用用户选过的主题。必须放在 <head> 里、不带 defer,否则会闪。 */
(function () {
  "use strict";
  let saved = null;
  try {
    saved = window.localStorage.getItem("epochfs-theme");
  } catch (_err) {
    // 浏览器禁用了存储:跟随系统
  }
  if (saved === "light" || saved === "dark") document.documentElement.dataset.theme = saved;
})();
