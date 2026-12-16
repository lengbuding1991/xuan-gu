/* ══ app.js ═══════════════════════════════════════════════════════════
   三个页面（列表 / 详情 / 进度）共用的那一层，只放一份：

     · 小工具      $ / esc / isNil / fmtNum
     · 图标表      IC + icon()；静态 HTML 写 <svg data-ic="x">，启动时 hydrate
     · 抽屉        打开 / 关闭 / toggle，aria-expanded + 焦点进面板 +
                   打开时 .shell 加 inert + Escape 关闭
     · 导航高亮    按 location.pathname 补 .on / aria-current，
                   三页的边栏 HTML 保持逐字一致

   无构建、无框架。页面在 <link theme.css> 之后、内联 <script> 之前引入本文件。
   这里的顶层 const/function 是全局词法绑定，后面的内联脚本直接用，
   页面里不要再重复声明（重复声明 const 会直接 SyntaxError）。 */
"use strict";

/* ══ 小工具 ═══════════════════════════════════════════════════════════ */
const $ = (id) => document.getElementById(id);
const isNil = (v) => v === null || v === undefined || v === "";
/* 五个字符全转义：属性值里用单引号包着的内容也要安全 */
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => (
  { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

/* 一屏里数字只有一种写法：千分位 + 等宽。
   fmt 是字符串（pct / price / num2 / num4 / int / mv），列表页传 f.fmt。 */
function fmtNum(v, fmt) {
  if (isNil(v)) return null;
  const n = Number(v);
  if (!Number.isFinite(n)) return String(v);
  switch (fmt) {
    case "pct":   return n.toFixed(2) + "%";
    case "price": return n.toFixed(2);
    case "num2":  return n.toFixed(2);
    case "num4":  return n.toFixed(4);
    case "int":   return Math.round(n).toLocaleString("en-US");
    case "mv": {
      const a = Math.abs(n);
      if (a >= 1e8) return (n / 1e8).toFixed(2) + "亿";
      if (a >= 1e4) return (n / 1e4).toFixed(2) + "万";
      return n.toFixed(0);
    }
    default: return String(n);
  }
}

/* ══ 图标 ═════════════════════════════════════════════════════════════
   全站一套 lucide 线性图标，18px / 描边 1.5（logo 用 2.2），颜色跟文字角色走。 */
const IC = {
  logo:     '<path d="m3 17 5-6 4 4 7-9"/>',
  filter:   '<path d="M3 6h18"/><path d="M7 12h10"/><path d="M10 18h4"/>',
  trend:    '<path d="M3 3v18h18"/><path d="m19 9-5 5-4-4-3 3"/>',
  x:        '<path d="M18 6 6 18"/><path d="m6 6 12 12"/>',
  plus:     '<path d="M5 12h14"/><path d="M12 5v14"/>',
  search:   '<circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/>',
  calendar: '<path d="M8 2v4"/><path d="M16 2v4"/><rect width="18" height="18" x="3" y="4" rx="2"/><path d="M3 10h18"/>',
  refresh:  '<path d="M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/><path d="M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16"/><path d="M8 16H3v5"/>',
  download: '<path d="M12 3v12"/><path d="m7 10 5 5 5-5"/><path d="M4 17v2a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-2"/>',
  user:     '<path d="M19 21v-2a4 4 0 0 0-4-4H9a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/>',
  lock:     '<rect width="18" height="11" x="3" y="11" rx="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/>',
  columns:  '<rect width="18" height="18" x="3" y="3" rx="2"/><path d="M9 3v18"/><path d="M15 3v18"/>',
  export:   '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><path d="m7 10 5 5 5-5"/><path d="M12 15V3"/>',
  prev:     '<path d="m15 18-6-6 6-6"/>',
  next:     '<path d="m9 18 6-6-6-6"/>',
  /* 列表页五关漏斗的六张阶段卡 */
  funnel_universe:         '<path d="m12 2 9 5-9 5-9-5 9-5Z"/><path d="m3 12 9 5 9-5"/><path d="m3 17 9 5 9-5"/>',
  funnel_dividend_yield:   '<path d="M19 5 5 19"/><circle cx="6.5" cy="6.5" r="2.5"/><circle cx="17.5" cy="17.5" r="2.5"/>',
  funnel_payout_ratio_fy:  '<path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/>',
  funnel_fcf:              '<rect width="20" height="12" x="2" y="6" rx="2"/><circle cx="12" cy="12" r="2"/><path d="M6 12h.01M18 12h.01"/>',
  funnel_div_years:        '<path d="M8 2v4"/><path d="M16 2v4"/><rect width="18" height="18" x="3" y="4" rx="2"/><path d="M3 10h18"/><path d="m9 16 2 2 4-4"/>',
  funnel_div_growth_years: '<path d="M16 7h6v6"/><path d="m22 7-8.5 8.5-5-5L2 17"/>',
};
const IC_SW = { logo: 2.2 };

/* JS 生成图标用：icon("x") → 16px 小图标，icon("logo", "") → 18px */
const icon = (n, cls = "ic-sm") =>
  `<svg class="ic${cls ? " " + cls : ""}" viewBox="0 0 24 24" fill="none" stroke-width="${IC_SW[n] || 1.5}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${IC[n] || ""}</svg>`;

/* 静态 HTML 里的 <svg class="ic" data-ic="x"> 在这里补上 path。
   描边宽度等属性留在 HTML 里（只有 logo 是 2.2）。 */
function hydrateIcons(root = document) {
  root.querySelectorAll("svg[data-ic]").forEach((svg) => {
    const n = svg.getAttribute("data-ic");
    if (IC[n]) svg.innerHTML = IC[n];
  });
}

/* ══ 抽屉 ═════════════════════════════════════════════════════════════
   桌面（≥1024px）边栏常驻、没有抽屉；手机（<1024px）边栏变抽屉。
   打开时：aria-expanded 翻成 true、label 换成「收起」、焦点移进面板第一个可聚焦
   元素、给 .shell 加 inert（否则 Tab 会在被 scrim 盖住的正文里乱跑）。
   关闭时把 inert 摘掉，焦点还给汉堡。 */
const DRAWER_MQ = "(max-width: 1023px)";
let _panel = null, _scrim = null, _burger = null, _shell = null;
let _burgerLabel = "", _restoreFocus = null;

function _firstFocusable(root) {
  const list = root.querySelectorAll(
    'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]),' +
    ' textarea:not([disabled]), [tabindex]:not([tabindex="-1"])');
  for (const el of list) if (el.offsetParent !== null) return el;
  return null;
}

function setPanel(on) {
  if (!_panel) return;
  // 桌面宽度下没有抽屉可言：只清状态，不动焦点、不碰 inert
  const open = !!on && matchMedia(DRAWER_MQ).matches;
  _panel.classList.toggle("open", open);
  if (_scrim) _scrim.classList.toggle("open", open);
  if (_burger) {
    _burger.setAttribute("aria-expanded", String(open));
    _burger.setAttribute("aria-label", open ? _burgerLabel.replace(/^打开/, "收起") : _burgerLabel);
  }
  if (_shell) _shell.inert = open;
  if (open) {
    _restoreFocus = document.activeElement;
    const f = _firstFocusable(_panel);
    if (f) f.focus();
  } else if (_restoreFocus) {
    const el = _restoreFocus;
    _restoreFocus = null;
    if (el && typeof el.focus === "function" && document.contains(el)) el.focus();
  }
}
function openPanel() { setPanel(true); }
function closePanel() { setPanel(false); }
function togglePanel() { setPanel(!(_panel && _panel.classList.contains("open"))); }

function initDrawer() {
  _panel = $("panel");
  _scrim = $("scrim");
  _burger = $("btnMenu");
  _shell = document.querySelector(".shell");
  if (!_panel) return;

  if (_burger) {
    _burgerLabel = _burger.getAttribute("aria-label") || "打开侧栏";
    _burger.setAttribute("aria-expanded", "false");
    _burger.addEventListener("click", togglePanel);
  }
  const closeBtn = $("btnPanelClose");
  if (closeBtn) closeBtn.addEventListener("click", closePanel);
  if (_scrim) _scrim.addEventListener("click", closePanel);

  addEventListener("keydown", (e) => {
    if (e.key === "Escape" && _panel.classList.contains("open")) closePanel();
  });

  // 抽屉开着的时候把窗口拉宽到桌面：抽屉模式失效，必须把 inert 摘掉，
  // 否则整页正文点不动。
  const mq = matchMedia(DRAWER_MQ);
  const sync = () => { if (!mq.matches && _panel.classList.contains("open")) closePanel(); };
  if (mq.addEventListener) mq.addEventListener("change", sync);
  addEventListener("resize", sync);
}

/* ══ 导航当前页 ═══════════════════════════════════════════════════════
   三页的 .side-nav HTML 逐字相同，「当前页」在这里按地址补，
   少一份手工维护，也就不会再漂移。详情页不在导航里，谁都不高亮。 */
function markNav() {
  const p = location.pathname;
  const cur = (p === "/progress" || p.startsWith("/progress/")) ? "/progress"
            : (p === "/" || p === "/index.html") ? "/"
            : "";
  document.querySelectorAll(".side-nav a[href]").forEach((a) => {
    const on = a.getAttribute("href") === cur;
    a.classList.toggle("on", on);
    if (on) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
}

/* ══ 启动 ═════════════════════════════════════════════════════════════ */
function boot() {
  hydrateIcons();
  markNav();
  initDrawer();
}
if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot);
else boot();
