"use strict";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

function toast(msg) {
  const el = $("#toast");
  el.textContent = msg;
  el.classList.add("show");
  clearTimeout(toast._t);
  toast._t = setTimeout(() => el.classList.remove("show"), 4000);
}

// A styled modal confirm — resolves true (confirm) / false (cancel/backdrop/Esc).
// Replaces window.confirm for a cleaner look. Supports HTML body + danger style.
function confirmDialog({ title = "请确认", bodyHtml = "", okText = "确定", cancelText = "取消", danger = false } = {}) {
  return new Promise((resolve) => {
    const back = document.createElement("div");
    back.className = "modal-backdrop";
    back.innerHTML =
      `<div class="modal" role="dialog" aria-modal="true">
         <div class="modal-title">${title}</div>
         <div class="modal-body">${bodyHtml}</div>
         <div class="modal-actions">
           <button class="ghost modal-cancel">${cancelText}</button>
           <button class="${danger ? "danger" : ""} modal-ok">${okText}</button>
         </div>
       </div>`;
    document.body.appendChild(back);
    const done = (val) => { window.removeEventListener("keydown", onKey); back.remove(); resolve(val); };
    const onKey = (e) => { if (e.key === "Escape") done(false); if (e.key === "Enter") done(true); };
    back.querySelector(".modal-ok").addEventListener("click", () => done(true));
    back.querySelector(".modal-cancel").addEventListener("click", () => done(false));
    back.addEventListener("mousedown", (e) => { if (e.target === back) done(false); });
    window.addEventListener("keydown", onKey);
    requestAnimationFrame(() => back.classList.add("show"));
    back.querySelector(".modal-ok").focus();
  });
}

// A confirm dialog that also collects a 4-digit PIN. Resolves the entered PIN string
// on confirm, or null on cancel/backdrop/Esc. When `warnHtml` is set (实盘 source), an
// extra caveat line is shown inside the dialog. The PIN is validated server-side; this
// only gathers it. Enter submits only once 4 digits are entered.
function pinDialog({ title = "请确认", bodyHtml = "", warnHtml = "", okText = "确定", danger = false } = {}) {
  return new Promise((resolve) => {
    const back = document.createElement("div");
    back.className = "modal-backdrop";
    back.innerHTML =
      `<div class="modal" role="dialog" aria-modal="true">
         <div class="modal-title">${title}</div>
         <div class="modal-body">${bodyHtml}
           ${warnHtml ? `<div class="modal-warn">${warnHtml}</div>` : ""}
           <label class="pin-label">请输入 4 位 PIN 码确认
             <input class="pin-input" type="password" inputmode="numeric" autocomplete="off"
                    maxlength="4" pattern="[0-9]*" />
           </label>
         </div>
         <div class="modal-actions">
           <button class="ghost modal-cancel">取消</button>
           <button class="${danger ? "danger" : ""} modal-ok" disabled>${okText}</button>
         </div>
       </div>`;
    document.body.appendChild(back);
    const input = back.querySelector(".pin-input");
    const okBtn = back.querySelector(".modal-ok");
    const done = (val) => { window.removeEventListener("keydown", onKey); back.remove(); resolve(val); };
    const submit = () => { if (input.value.length === 4) done(input.value); };
    const onKey = (e) => {
      if (e.key === "Escape") done(null);
      if (e.key === "Enter") submit();
    };
    input.addEventListener("input", () => {
      input.value = input.value.replace(/\D/g, "").slice(0, 4);
      okBtn.disabled = input.value.length !== 4;
    });
    okBtn.addEventListener("click", submit);
    back.querySelector(".modal-cancel").addEventListener("click", () => done(null));
    back.addEventListener("mousedown", (e) => { if (e.target === back) done(null); });
    window.addEventListener("keydown", onKey);
    requestAnimationFrame(() => back.classList.add("show"));
    input.focus();
  });
}

async function api(path, params, opts = {}) {
  const url = new URL(path, window.location.origin);
  Object.entries(params || {}).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== "") url.searchParams.set(k, v);
  });
  const resp = await fetch(url, opts);
  if (!resp.ok) {
    let detail = resp.statusText;
    try { detail = (await resp.json()).detail || detail; } catch (e) {}
    throw new Error(`${resp.status}: ${detail}`);
  }
  return resp.json();
}

function fmt(v) {
  if (v === null || v === undefined || v === "") return "";
  if (typeof v === "number") {
    if (Number.isInteger(v)) return v.toLocaleString();
    return v.toLocaleString(undefined, { maximumFractionDigits: 4 });
  }
  return String(v);
}
function pct(v) {
  if (v === null || v === undefined || v === "") return "";
  if (typeof v !== "number") return String(v);  // sentinel like "-"
  return (v * 100).toFixed(2) + "%";
}
function todayISO() { return new Date().toISOString().slice(0, 10); }
function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>'"]/g, (char) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", "'": "&#39;", '"': "&quot;",
  }[char]));
}

const NUMERIC_RE = /_rate|_bps|price|value|asset|cash|pnl|amount|qty|volume|weight|score|return|equity|commission|balance|sharpe|volatil/;
function isNumericCol(col) { return NUMERIC_RE.test(col); }

const RATE_COLS = new Set([
  "strat_daily_rate", "csi2000_daily_rate", "excess_daily_rate",
  "week_cum_strat_rate", "week_cum_csi2000_rate", "week_cum_excess_rate", "target_weight",
  "daily_volatility", "annual_volatility",
  // Signal-quality label returns / excess / decile spread are all rates (right % axis).
  "ls10", "top20_label_return", "top50_label_return",
  "top20_label_excess", "top50_label_excess", "benchmark_label_return",
]);

// A-share color convention: red = positive, green = negative, neutral = zero.
function signClass(v) {
  if (typeof v !== "number") return "";
  if (v > 0) return " pos";
  if (v < 0) return " neg";
  return " zero";
}

// DQC status/severity color classes. INTENTIONALLY the OPPOSITE of the A-share
// signClass above: for data quality, FAIL is bad (red) and PASS is good (green).
// Do NOT route DQC status through signClass — it would paint FAIL green.
function dqcStatusClass(s) {
  s = String(s || "").toUpperCase();
  if (s === "PASS") return "dqc-pass";
  if (s === "FAIL") return "dqc-fail";
  if (s === "MONITOR") return "dqc-monitor";
  if (s === "SKIPPED") return "dqc-skip";
  return "";
}
function dqcSeverityClass(s) {
  s = String(s || "").toUpperCase();
  if (s === "BLOCKER") return "sev-blocker";
  if (s === "WARN") return "sev-warn";
  if (s === "MONITOR") return "sev-monitor";
  return "";
}

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------
const state = { source: null, accounts: [], account: null, sellEnabled: false, pinRequired: false, includeAuctionSlippage: true };
const SIGNAL_RELATION_LABELS = {
  explicit: "订单记录",
  target: "目标组合",
  inferred: "历史推断",
  unlinked: "未关联",
};
// Sell gating is a backend decision (web/config.yaml: sell_enabled). It starts off so
// the UI never offers a sell action before /api/config has answered.
const SELL_OFF_HINT = "卖出功能未启用（web/config.yaml: sell_enabled）";
function setSellAllEnabled(on, hint = SELL_OFF_HINT) {
  const btn = $("#ctrl-sell-all");
  btn.disabled = !on;
  btn.title = on ? "" : hint;
}
function accountLabel(a) { return `${a.account_id} / ${a.trader_id}`; }
function accountKey(a) { return `${a.account_id}|${a.trader_id}`; }
function accountParams() {
  return { source: state.source, account: state.account.account_id, trader: state.account.trader_id };
}

// ---------------------------------------------------------------------------
// Bootstrapping
// ---------------------------------------------------------------------------
const SELECTION_STORE_KEY = "dashboard.selection";
let accountsRequest = 0;

function savedSelection() {
  try {
    return JSON.parse(sessionStorage.getItem(SELECTION_STORE_KEY) || "null");
  } catch (e) { return null; }
}

function saveSelection() {
  try {
    sessionStorage.setItem(SELECTION_STORE_KEY, JSON.stringify({
      source: state.source,
      account: state.account ? accountKey(state.account) : null,
    }));
  } catch (e) { /* storage may be unavailable */ }
}

async function initSources() {
  const [{ sources }, cfg] = await Promise.all([api("/api/sources"), api("/api/config")]);
  state.sellEnabled = !!cfg.sell_enabled;
  state.pinRequired = !!cfg.pin_required;
  setSellAllEnabled(state.sellEnabled);
  const sel = $("#sel-source");
  sel.replaceChildren(...sources.map((source) => new Option(source, source)));
  const saved = savedSelection();
  state.source = sources.includes(saved?.source) ? saved.source : sources[0];
  if (!state.source) return;
  sel.value = state.source;
  sel.addEventListener("change", () => {
    state.source = sel.value;
    state.account = null;
    state.accounts = [];
    $("#sel-account").replaceChildren();
    if ($("#tab-auction-trade-loss.active")) loadAuctionTradeLoss();
    saveSelection();
    loadAccounts().catch((e) => toast(e.message));
  });
  await loadAccounts(saved?.source === state.source ? saved.account : null);
}

async function loadAccounts(preferredAccount = null) {
  const request = ++accountsRequest;
  let accounts;
  try {
    ({ accounts } = await api("/api/accounts", { source: state.source }));
  } catch (e) {
    if (request === accountsRequest) throw e;
    return;
  }
  if (request !== accountsRequest) return;
  state.accounts = accounts;
  const sel = $("#sel-account");
  sel.replaceChildren(...accounts.map((a) => new Option(accountLabel(a), accountKey(a))));
  state.account = accounts.find((a) => accountKey(a) === preferredAccount) || accounts[0] || null;
  if (state.account) sel.value = accountKey(state.account);
  sel.onchange = () => {
    state.account = state.accounts.find((a) => accountKey(a) === sel.value);
    onAccountChanged();
  };
  onAccountChanged();
}

function onAccountChanged() {
  saveSelection();
  invalidateSchedulerAccount();
  if (orderExecutionFocus && (!state.account || orderExecutionFocus.scope !== JSON.stringify(accountParams()))) {
    orderExecutionDraw += 1;
    setOrderExecutionFocus(null);
    clearOrderExecutionResults();
  }
  if ($("#tab-snapshot.active #snap-trade-loss.active")) loadSnapshotLossDates();
  if (!state.account) {
    loadControl();
    if ($("#tab-auction-trade-loss.active")) loadAuctionTradeLoss();
    openingAuctionPending?.controller.abort();
    openingAuctionPending = null;
    openingAuctionShown = null;
    openingAuctionSelected = null;
    $("#auction-table").replaceChildren();
    setOpeningAuctionRows([]);
    if ($("#tab-stock.active")) loadStockCharts();
    return;
  }
  loadSnapshotDates();
  // Apply the account's configured report window as defaults.
  $("#report-start").value = state.account.report_start || "";
  $("#report-end").value = state.account.report_end || todayISO();
  populateCompareSelectors();
  refreshActiveTab();
}

// Re-render whatever tab is currently open so switching account/source updates
// the visible page immediately instead of leaving stale content.
function refreshActiveTab() {
  const active = document.querySelector(".tab-panel.active");
  if (!active) return;
  const tab = active.id.replace(/^tab-/, "");
  if (tab === "snapshot") return; // loadSnapshotDates() already reloads it
  if (tab === "report") loadReport();
  else if (tab === "sigqual") loadSignalQuality();
  else if (tab === "opening-auction") loadOpeningAuction();
  else if (tab === "auction-trade-loss") loadAuctionTradeLoss();
  else if (tab === "series") { if ($("#series-start").value && $("#series-end").value) $("#series-plot").click(); }
  else if (tab === "compare") { if (cmpSeries.length) plotCompare(); }
  else if (tab === "orderexec") { if ($("#oe-code").value.trim()) plotOrderExecution(); }
  else if (tab === "kline") { if ($("#kline-code").value.trim()) plotKline(); }
  else if (tab === "minute") plotRealtimeMinute(true);
  else if (tab === "rline") { if ($("#rline-code").value.trim()) plotRline(); }
  else if (tab === "stock") loadStockCharts();
  else if (tab === "realtime") loadRealtime();
  else if (tab === "stratinfo") loadStratInfo();
  else if (tab === "control") loadControlPage();
  else if (tab === "dqc") loadDqc();
  else if (tab === "changes") loadChangeRecords();
}

// ---------------------------------------------------------------------------
// Sidebar nav + snapshot sub-tabs
// ---------------------------------------------------------------------------
const NAV_STORE_KEY = "dashboard.activeNav";

function saveActiveNav(nav, rememberDefault = false) {
  const value = JSON.stringify(nav);
  try {
    sessionStorage.setItem(NAV_STORE_KEY, value);
  } catch (e) { /* storage may be unavailable */ }
  if (rememberDefault) {
    try {
      localStorage.setItem(NAV_STORE_KEY, value);
    } catch (e) { /* storage may be unavailable */ }
  }
}

function saveSidebarPage(btn, rememberDefault) {
  const { tab, sub } = btn.dataset;
  const snapshotSub = tab === "snapshot" ? $("#tab-snapshot .subtab.active").dataset.sub : null;
  saveActiveNav({ tab, sub: sub || null, snapshotSub }, rememberDefault);
}

// Restore the visual state before the account-change flow loads page data.
function activateNavItem(btn, { load = true, preserveJump = false } = {}) {
  // A sidebar click ends any jump: drop the remembered origin so the chart
  // tabs' 返回 button doesn't point somewhere stale. (goBackFromChart clears it
  // before replaying the origin click, so this is a no-op in that path.)
  if (!preserveJump) jumpOrigin = null;
  updateBackButtons();
  // Fold every group, then open only the one this item belongs to (if any).
  const group = btn.closest(".nav-group");
  $$(".nav-group").forEach((g) => g.classList.toggle("open", g === group));
  $$(".nav-item").forEach((b) => b.classList.remove("active"));
  $$(".tab-panel").forEach((p) => p.classList.remove("active"));
  btn.classList.add("active");
  // 离线报表 is a parent-only group with no panel of its own — clicking it defaults
  // to its first report (收益报表). Every other tab has a matching #tab-<id> panel.
  let tab = btn.dataset.tab;
  if (tab === "offline") tab = "report";
  const panel = $(`#tab-${tab}`);
  if (panel) panel.classList.add("active");
  // 实时信息 has 持仓 / 资产 / 交易 / 交易估算 sub-panels; a nav-sub click selects it.
  // A click on the parent (no data-sub) defaults to 持仓.
  if (tab === "realtime") showRealtimeSub(btn.dataset.sub || "positions");
  if (tab === "stratinfo") showStratInfoSub(btn.dataset.sub || "signals");
  if (tab === "control") showControlSub(btn.dataset.sub || "control");
  if (tab === "dqc") showDqcSub(btn.dataset.sub || "systematic", load);
  saveSidebarPage(btn, load);
  if (load) {
    if (tab === "snapshot" && $("#snap-trade-loss.active")) loadSnapshotLossDates();
    else if (tab === "report") loadReport();
    else if (tab === "sigqual") loadSignalQuality();
    else if (tab === "opening-auction") loadOpeningAuction();
    else if (tab === "auction-trade-loss") loadAuctionTradeLoss();
    else if (tab === "realtime") loadRealtime();
    else if (tab === "stratinfo") loadStratInfo();
    else if (tab === "control") loadControlPage();
    else if (tab === "dqc") loadDqc();
    else if (tab === "changes") loadChangeRecords();
    else if (tab === "minute") plotRealtimeMinute(true);
  }
  setTimeout(resizeCharts, 0);
  scheduleSchedulerRefresh();
}

$$(".nav-item").forEach((btn) => {
  btn.addEventListener("click", () => activateNavItem(btn));
});

function restoreActiveNav() {
  let saved = null;
  try {
    saved = JSON.parse(sessionStorage.getItem(NAV_STORE_KEY) || "null");
  } catch (e) { /* storage may be unavailable */ }
  if (!saved) {
    try {
      saved = JSON.parse(localStorage.getItem(NAV_STORE_KEY) || "null");
    } catch (e) { /* storage may be unavailable */ }
  }
  if (saved?.tab === "stock" && saved.code && /^\d{4}-\d{2}-\d{2}$/.test(saved.day)) {
    showStockDetail(saved.code, saved.day, saved.name);
    return;
  }
  const btn = $$(".nav-item").find(
    (b) => b.dataset.tab === saved?.tab && (b.dataset.sub || null) === (saved.sub || null),
  ) || $(".nav-item.active");
  if (btn.dataset.tab === "snapshot") {
    const snapshotBtn = $$("#tab-snapshot .subtab").find((b) => b.dataset.sub === saved?.snapshotSub);
    if (snapshotBtn) showSnapshotSub(snapshotBtn);
  }
  activateNavItem(btn, { load: false });
}

// Toggle between the 实时信息 sub-panels.
function showRealtimeSub(sub) {
  $$(".rt-sub-panel").forEach((p) => p.classList.remove("active"));
  const target = $(`#rt-${sub}`);
  if (target) target.classList.add("active");
}

// Select a trading-management sub-page; inactive scheduler pages do not poll.
function showControlSub(sub) {
  $$(".ctrl-sub-panel").forEach((p) => p.classList.remove("active"));
  const target = $(`#ctrl-${sub}`);
  if (target) target.classList.add("active");
}

// Toggle between 系统 DQC (#dqc-systematic) and 发布校验 (#dqc-validation).
function showDqcSub(sub, load) {
  $$(".dqc-sub-panel").forEach((p) => p.classList.remove("active"));
  const target = $(`#dqc-${sub}`);
  if (target) target.classList.add("active");
  // The validation sub-panel loads lazily on first show; loadDqc drives the rest.
  if (load && sub === "validation") loadValidation();
  setTimeout(resizeCharts, 0);
}

function showSnapshotSub(btn) {
  $$(".subtab").forEach((b) => b.classList.remove("active"));
  $$(".sub-panel").forEach((p) => p.classList.remove("active"));
  btn.classList.add("active");
  $(`#snap-${btn.dataset.sub}`).classList.add("active");
  const showLoss = btn.dataset.sub === "trade-loss";
  $("#snap-controls").hidden = showLoss;
  $("#snap-loss-date-controls").hidden = !showLoss;
}

$$(".subtab").forEach((btn) => {
  btn.addEventListener("click", () => {
    showSnapshotSub(btn);
    saveSidebarPage($('.nav-item[data-tab="snapshot"]'), true);
    if (btn.dataset.sub === "trade-loss") loadSnapshotLossDates();
    setTimeout(resizeCharts, 0);
  });
});

// --- Back navigation for stock charts and order execution -------------------
// A name/code link jump switches tabs by toggling .active classes, losing the
// origin. Before jumping we snapshot the active nav-item (and, if it's the
// snapshot tab, its active sub-tab) so 返回 can re-open exactly where we came
// from by replaying the original clicks. Cleared once consumed.
let jumpOrigin = null;
function captureJumpOrigin(trigger = null) {
  const nav = document.querySelector(".nav-item.active");
  if (!nav) { jumpOrigin = null; return; }
  const activeSub = document.querySelector(".subtab.active");
  jumpOrigin = { nav, sub: activeSub ? activeSub.dataset.sub : null, trigger, scrollY: window.scrollY };
}
function updateBackButtons() {
  $("#stock-back").hidden = !jumpOrigin;
  $("#kline-back").hidden = !jumpOrigin;
  $("#rline-back").hidden = !jumpOrigin;
  $("#minute-back").hidden = !jumpOrigin;
  $("#oe-back").hidden = !jumpOrigin;
}
function goBackFromChart() {
  const origin = jumpOrigin;
  jumpOrigin = null;
  updateBackButtons();
  if (!origin) return;
  origin.nav.click();               // restores group/panel/loader for the origin tab
  if (origin.sub) {                 // snapshot sub-tab (持仓/信号/…) isn't a nav-item
    const sub = document.querySelector(`.subtab[data-sub="${origin.sub}"]`);
    if (sub) sub.click();
  }
  if (origin.trigger) {
    (origin.trigger.isConnected ? origin.trigger : origin.nav).focus({ preventScroll: true });
    window.scrollTo(0, origin.scrollY);
  }
}
$("#stock-back").addEventListener("click", goBackFromChart);
$("#kline-back").addEventListener("click", goBackFromChart);
$("#rline-back").addEventListener("click", goBackFromChart);
$("#minute-back").addEventListener("click", goBackFromChart);
$("#oe-back").addEventListener("click", goBackFromChart);

// Sidebar collapse / expand.
$("#sidebar-toggle").addEventListener("click", () => {
  const collapsed = document.body.classList.toggle("sidebar-collapsed");
  $("#sidebar-toggle").textContent = collapsed ? "»" : "«";
  setTimeout(resizeCharts, 0);
});

// ---------------------------------------------------------------------------
// Table renderer — with a leading 序号 column, per-column click-to-sort + a
// per-column filter row.
// ---------------------------------------------------------------------------
// The 序号 column is positional, not data: it numbers the *visible* rows, so it
// renumbers after every sort/filter and carries no value into the footer row.
const IDX_HEAD = '<th class="idx-col">序号</th>';
const IDX_FOOT = '<td class="idx-col"></td>';

const CSV_TABLE_NAMES = {
  "snap-asset": "资产快照", "snap-position-table": "持仓快照", "snap-target": "目标快照",
  "snap-orders": "委托快照", "snap-trades": "成交快照", "snap-signals": "信号快照",
  "report-table": "收益报表", "auction-table": "集合竞价委托", "sq-table": "信号质量",
  "orderexec-diagnostics": "委托诊断", "orderexec-events": "委托事件",
  "orderexec-broker": "券商委托成交", "orderexec-local": "本地委托成交",
  "rt-position-table": "实时持仓", "rt-asset": "实时资产", "rt-slippage-table": "实时滑点",
  "rt-order-table": "实时委托", "rt-pending-projection": "待交易买卖汇总", "rt-pending-table": "待交易股票",
  "si-signals": "策略信号", "si-strategy": "策略信息", "ctrl-log": "交易控制操作",
  "tgt-table": "策略目标", "sched-tasks": "调度任务", "sched-history": "调度执行历史",
  "sched-actions": "调度动作", "dqc-checks-table": "数据质量检查",
  "dqc-samples-table": "数据质量问题明细", "dqc-val-runs-table": "校验运行",
  "dqc-val-results-table": "校验结果",
};
const CSV_COMMON_HEADERS = {
  trade_date: "交易日", snapshot_type: "快照阶段", signal_date: "信号日期", stock_code: "证券代码",
  stock_name: "证券名称", total_asset: "总资产", market_value: "持仓市值", cash: "资金余额",
  available_cash: "可用资金", frozen_cash: "冻结资金", client_order_id: "本地委托编号",
  venue_order_id: "券商委托编号", trade_id: "成交编号", side: "方向", source: "来源",
  order_type: "委托类型", price: "价格", limit_price: "限价", open_price: "开盘价",
  close_price: "收盘价", avg_price: "平均成本", avg_fill_price: "成交均价",
  volume: "持仓数量", can_use_volume: "可用数量", quantity: "数量", filled_qty: "已成交数量",
  amount: "成交金额", commission: "手续费", status: "状态", reason: "原因",
  target_qty: "目标数量", target_weight: "目标权重", current_qty: "当前数量",
  order_time: "委托时间", trade_time: "成交时间", write_time: "写入时间",
};

function csvField(value) {
  let field = value == null ? "" : typeof value === "object" ? JSON.stringify(value) : String(value);
  if (typeof value === "string" && /^[\s\uFEFF]*[=+\-@＝＋－＠]|^[\t\r\n]/u.test(field)
      && !/^-\d+(?:\.\d+)?(?:e[+-]?\d+)?$/i.test(field)) {
    field = "'" + field;
  }
  return /[",\r\n]/.test(field) ? '"' + field.replace(/"/g, '""') + '"' : field;
}

function addCsvButton(container, { id = container.id, date, limit } = {}) {
  const name = CSV_TABLE_NAMES[id] || id;
  const toolbar = document.createElement("div");
  toolbar.className = "table-export";
  if (limit) {
    const scope = document.createElement("span");
    scope.textContent = `本次查询最多 ${limit} 条`;
    toolbar.append(scope);
  }
  const button = document.createElement("button");
  button.type = "button";
  button.className = "ghost";
  button.textContent = "导出 CSV";
  button.setAttribute("aria-label", `导出 ${name} CSV`);
  button.title = "导出当前筛选和排序后的明细";
  button.disabled = true;
  toolbar.append(button);
  container.prepend(toolbar);
  let getData;
  button.addEventListener("click", () => {
    const { headers, rows } = getData();
    const lines = [headers, ...rows].map((row) => row.map(csvField).join(","));
    const url = URL.createObjectURL(new Blob(["\uFEFF", lines.join("\r\n"), "\r\n"], {
      type: "text/csv;charset=utf-8",
    }));
    const link = document.createElement("a");
    link.href = url;
    link.download = `${name}_${date || shanghaiTodayISO()}.csv`;
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  });
  return (csvData) => {
    button.disabled = !csvData;
    getData = csvData;
  };
}

function csvDateRange(start, end) {
  return start === end ? start : `${start}_至_${end}`;
}

// opts: { columns, linkStock, signCols, headers, intCols, rateCols, weekBandCol,
//         footerRow, footerFn, footerRowClass, cellFn, noSort, noFilter, onRender,
//         rowKey, onView, csvDate, csvLimit, csvExclude, emptyText }
//   footerFn(visibleRows) -> rowObject|null   dynamic footer recomputed per view
//   cellFn(col, value, row) -> tdHtml|undefined   per-cell override (undefined = default)
//   rateCols: Set of columns formatted as percentages
//   noSort / noFilter: Sets of columns excluded from sort / filter
//   onRender(el): called after every (re)draw so callers can (re)bind handlers
function isNumericColFor(c, opts) {
  return isNumericCol(c)
    || opts.numericCols?.has(c)
    || (opts.intCols && opts.intCols.has(c))
    || (opts.rateCols && opts.rateCols.has(c))
    || RATE_COLS.has(c);
}

// The string a cell displays — shared by the cell renderer and the filter so
// what you type against matches what you see.
function cellDisplay(c, v, opts) {
  if (opts.displayValue) return opts.displayValue(c, v);
  if (RATE_COLS.has(c) || (opts.rateCols && opts.rateCols.has(c))) return pct(v);
  if (opts.intCols && opts.intCols.has(c) && typeof v === "number") return Math.round(v).toLocaleString();
  return fmt(v);
}

// A column's filter is an object { text, values }:
//   text   — substring / numeric-comparator query ("" = no text filter)
//   values — Set of chosen displayed-string keys, or null for "all values"
// A column is "active" when it has text or a value-set.
function filterActive(f) {
  return !!f && ((f.text && f.text.trim()) || f.values !== null && f.values !== undefined);
}

// Match the free-text part. Numeric columns honor >,>=,<,<=,= prefixes;
// everything else is a case-insensitive substring on the displayed string.
function passesText(c, v, text, opts) {
  const q = (text || "").trim();
  if (!q) return true;
  if (isNumericColFor(c, opts)) {
    const rate = opts.rangeFilters && opts.rateCols?.has(c);
    const numeric = q.replace(/,/g, "");
    const expression = rate ? numeric.replace(/%/g, "") : numeric;
    const value = rate ? v * 100 : v;
    const range = opts.rangeFilters && expression.match(/^(-?\d+(?:\.\d+)?)\s*\.\.\s*(-?\d+(?:\.\d+)?)$/);
    if (range) return typeof v === "number" && value >= Number(range[1]) && value <= Number(range[2]);
    const comparison = expression.match(/^(>=|<=|>|<|=)\s*(-?\d+\.?\d*)$/);
    if (comparison && typeof v === "number") {
      const n = Number(comparison[2]);
      switch (comparison[1]) {
        case ">": return value > n;
        case ">=": return value >= n;
        case "<": return value < n;
        case "<=": return value <= n;
        case "=": return value === n;
      }
    }
  }
  return cellDisplay(c, v, opts).toLowerCase().includes(q.toLowerCase());
}

// Row passes a column filter iff it's within the chosen value-set (or all) AND
// matches the free-text query.
function passesFilter(c, v, f, opts) {
  if (!filterActive(f)) return true;
  if (f.values !== null && f.values !== undefined && !f.values.has(cellDisplay(c, v, opts))) return false;
  return passesText(c, v, f.text, opts);
}

function renderTable(container, rows, opts = {}) {
  const el = $(container);
  const rowDate = rows?.[0]?.trade_date || rows?.[0]?.signal_date;
  const csvOptions = { date: opts.csvDate || opts.stockInfoDate || rowDate, limit: opts.csvLimit };
  if (!rows?.length) {
    el.innerHTML = `<div class="empty">${escapeHtml(opts.emptyText || "无数据")}</div>`;
    addCsvButton(el, csvOptions);
    opts.onView?.([]);
    return;
  }
  const cols = opts.columns || Object.keys(rows[0]);
  const linkStock = opts.linkStock;
  const signCols = opts.signCols;
  const headers = opts.headers || {};
  const weekBandCol = opts.weekBandCol;
  const noSort = opts.noSort || new Set();
  const noFilter = opts.noFilter || new Set();

  // Persist sort/filter state across redraws so re-sorting keeps prior filters
  // and vice-versa. Re-render (new data) resets neither col choice nor filters.
  const prev = el._tableState || {};
  // Default sort applies only on first render (no prior user choice persisted).
  const ds = opts.defaultSort || {};
  const state = {
    rows, opts, cols,
    sortCol: prev.sortCol || ds.col || null,
    sortDir: prev.sortDir || ds.dir || null,
    filters: prev.filters || {},
  };
  el._tableState = state;

  // Build one <td> for column `c`. `allowLink` gates the K-line link (footer
  // cells never link). `cellFn` may fully override a cell (e.g. action button).
  function cellHtml(c, v, row, allowLink) {
    if (opts.cellFn) {
      const custom = opts.cellFn(c, v, row);
      if (custom !== undefined) return custom;
    }
    let cls = isNumericColFor(c, opts) ? "" : "text";
    let disp = cellDisplay(c, v, opts);
    const wantSign = signCols ? signCols.has(c)
      : (c.includes("pnl") || c.includes("rate") || c.includes("excess"));
    if (wantSign) cls += signClass(v);
    if (c === "side" && typeof v === "string") cls += v.toLowerCase() === "buy" ? " pos" : " neg";
    // Codes open the chart menu. Names open the stock page and retain the quote tooltip.
    if (allowLink && linkStock && row && row.stock_code) {
      const code = escapeHtml(row.stock_code);
      const stockDate = escapeHtml(String(opts.stockInfoDate || row.trade_date || "").slice(0, 10));
      if (c === "stock_code") {
        disp = `<a class="klink" role="button" tabindex="0" aria-haspopup="menu" aria-expanded="false" data-code="${code}" data-stock-date="${stockDate}">${disp || code}</a>`;
      } else if (c === "stock_name" || c === "name") {
        disp = `<a href="#tab-stock" class="stock-name-link stock-hover-trigger" data-code="${code}" data-stock-date="${stockDate}">${disp || code}</a>`;
      }
    }
    return `<td class="${cls}">${disp}</td>`;
  }

  // ---- header row: label + sort caret + a hover/active filter funnel icon ----
  const FUNNEL = '<svg viewBox="0 0 16 16" width="11" height="11" aria-hidden="true"><path fill="currentColor" d="M1.5 2h13l-5 6v5l-3 1.5V8z"/></svg>';
  const headCells = cols.map((c) => {
    const numeric = isNumericColFor(c, opts);
    const sortable = !noSort.has(c);
    const label = headers[c] || c;
    const caret = sortable ? '<span class="sort-caret"></span>' : "";
    const funnel = !noFilter.has(c)
      ? `<button class="filter-btn" data-filter-col="${c}" title="筛选">${FUNNEL}</button>` : "";
    const dataCol = sortable ? ` data-col="${c}"` : "";
    const role = sortable ? ' role="button"' : "";
    return `<th class="${numeric ? "" : "text"}"${dataCol}${role}><span class="th-label">${label}${caret}</span>${funnel}</th>`;
  }).join("");
  el.innerHTML =
    `<table><thead><tr class="head-row">${IDX_HEAD}${headCells}</tr></thead>` +
    `<tbody></tbody><tfoot></tfoot></table>`;
  const table = el.querySelector("table");
  const updateCsvButton = addCsvButton(el, csvOptions);
  const csvCols = cols.filter((c) => !opts.csvExclude?.includes(c));

  function draw() {
    // 1. filter
    let view = state.rows.filter((row) =>
      cols.every((c) => (state.filters[c] ? passesFilter(c, row[c], state.filters[c], opts) : true)));
    // 2. sort (nulls/blanks always to the bottom)
    if (state.sortCol) {
      const c = state.sortCol, dir = state.sortDir === "desc" ? -1 : 1;
      const numeric = isNumericColFor(c, opts);
      const isEmpty = (x) => x === null || x === undefined || x === "" || (numeric && x === "-");
      view = view.slice().sort((ra, rb) => {
        const a = ra[c], b = rb[c];
        if (isEmpty(a) && isEmpty(b)) return 0;
        if (isEmpty(a)) return 1;
        if (isEmpty(b)) return -1;
        if (numeric) return (Number(a) - Number(b)) * dir;
        return String(a).localeCompare(String(b)) * dir;
      });
    }
    updateCsvButton(view.length && csvCols.length ? () => ({
      headers: csvCols.map((c) => headers[c] || CSV_COMMON_HEADERS[c] || c),
      rows: view.map((row) => csvCols.map((c) => row[c])),
    }) : null);
    // 3. body (+ week bands over the visible rows)
    let band = 0, prevWeek = null;
    table.querySelector("tbody").innerHTML = view.map((row, i) => {
      let rowCls = "";
      if (weekBandCol) {
        const w = row[weekBandCol];
        if (prevWeek !== null && w !== prevWeek) band ^= 1;
        prevWeek = w;
        rowCls = band ? " wk-band" : "";
      }
      if (opts.rowClass) {
        const extra = opts.rowClass(row);
        if (extra) rowCls += " " + extra;
      }
      if (el._highlightCodes && el._highlightCodes.has(String(row.stock_code || ""))) {
        rowCls += " classification-match";
      }
      const rowKey = opts.rowKey ? ` data-row-key="${escapeHtml(opts.rowKey(row))}"` : "";
      return `<tr class="${rowCls}"${rowKey}><td class="idx-col">${i + 1}</td>` +
        `${cols.map((c) => cellHtml(c, row[c], row, true)).join("")}</tr>`;
    }).join("");
    // 4. footer (recomputed from the visible rows when a footerFn is given)
    const footerRow = opts.footerFn ? opts.footerFn(view) : opts.footerRow;
    const fcls = opts.footerRowClass || "sum-row";
    table.querySelector("tfoot").innerHTML = footerRow
      ? `<tr class="${fcls}">${IDX_FOOT}${cols.map((c) => cellHtml(c, footerRow[c], footerRow, false)).join("")}</tr>`
      : "";
    // 5. sort carets
    table.querySelectorAll("th[data-col]").forEach((th) => {
      const caret = th.querySelector(".sort-caret");
      if (!caret) return;
      const active = th.dataset.col === state.sortCol;
      th.classList.toggle("sorted", active);
      caret.textContent = active ? (state.sortDir === "desc" ? " ▼" : " ▲") : "";
    });
    // 5b. keep the funnel lit on columns that have an active filter
    table.querySelectorAll("th .filter-btn").forEach((btn) => {
      btn.parentElement.classList.toggle("has-filter", filterActive(state.filters[btn.dataset.filterCol]));
    });
    if (opts.onRender) opts.onRender(el);
    opts.onView?.(view);
  }

  // Header click → asc → desc → clear. Clicks on the funnel are excluded so
  // opening the filter dialog never re-sorts the column.
  table.querySelectorAll("th[data-col]").forEach((th) => {
    th.addEventListener("click", (e) => {
      if (e.target.closest(".filter-btn")) return;
      const c = th.dataset.col;
      if (state.sortCol !== c) { state.sortCol = c; state.sortDir = "asc"; }
      else if (state.sortDir === "asc") state.sortDir = "desc";
      else { state.sortCol = null; state.sortDir = null; }
      draw();
    });
  });
  // Funnel icon → filter dialog for that column.
  table.querySelectorAll(".filter-btn").forEach((btn) => {
    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      openFilterPopup(btn.closest("th"), btn.dataset.filterCol, state, opts, draw);
    });
  });

  state.redraw = draw;
  draw();
}

// ---------------------------------------------------------------------------
// Column filter dialog — a single reusable floating popup (Excel-style):
// a distinct-value checklist plus a free-text / comparator box.
// ---------------------------------------------------------------------------
let _fpEl = null;      // the shared popup element
let _fpClose = null;   // active close handler (outside-click / esc / scroll)

function closeFilterPopup() {
  if (_fpEl) _fpEl.style.display = "none";
  if (_fpClose) {
    document.removeEventListener("mousedown", _fpClose, true);
    document.removeEventListener("keydown", _fpClose, true);
    window.removeEventListener("scroll", _fpClose, true);
    window.removeEventListener("resize", _fpClose, true);
    _fpClose = null;
  }
}

function openFilterPopup(th, col, state, opts, draw) {
  closeFilterPopup();
  if (!_fpEl) {
    _fpEl = document.createElement("div");
    _fpEl.className = "filter-popup";
    document.body.appendChild(_fpEl);
  }
  const cur = state.filters[col] || { text: "", values: null };

  // Distinct displayed values from the full (unfiltered) row set.
  const seen = new Set();
  const distinct = [];
  for (const r of state.rows) {
    const disp = cellDisplay(col, r[col], opts);
    if (disp === "" || seen.has(disp)) continue;
    seen.add(disp);
    distinct.push({ key: disp, raw: r[col] });
  }
  const numeric = isNumericColFor(col, opts);
  distinct.sort((a, b) =>
    numeric && typeof a.raw === "number" && typeof b.raw === "number"
      ? a.raw - b.raw : a.key.localeCompare(b.key));

  const checked = cur.values; // Set or null(=all)
  _fpEl.innerHTML =
    `<input class="fp-text" placeholder="${opts.rangeFilters && numeric ? "如 ≥ 用 >=，区间用 1..10" : "如 >1000 或 文字"}" value="${escapeHtml(cur.text || "")}">` +
    `<input class="fp-search" placeholder="搜索选项">` +
    `<label class="fp-all"><input type="checkbox" class="fp-all-cb"> (全选)</label>` +
    `<div class="fp-list">` +
    distinct.map((d, i) =>
      `<label data-key="${encodeURIComponent(d.key)}"><input type="checkbox" class="fp-cb" data-i="${i}"` +
      `${checked === null || checked.has(d.key) ? " checked" : ""}> ${escapeHtml(d.key)}</label>`).join("") +
    `</div>` +
    `<div class="fp-actions">` +
    `<button class="fp-clear">清除</button>` +
    `<button class="fp-cancel">取消</button>` +
    `<button class="fp-ok">确定</button>` +
    `</div>`;

  // Position under the header, clamped to the viewport.
  _fpEl.style.display = "block";
  const r = th.getBoundingClientRect();
  const w = _fpEl.offsetWidth, h = _fpEl.offsetHeight;
  let left = Math.min(r.left, window.innerWidth - w - 8);
  let top = r.bottom + 2;
  if (top + h > window.innerHeight - 8) top = Math.max(8, r.top - h - 2);
  _fpEl.style.left = Math.max(8, left) + "px";
  _fpEl.style.top = top + "px";

  const boxes = () => Array.from(_fpEl.querySelectorAll(".fp-cb"));
  const allCb = _fpEl.querySelector(".fp-all-cb");
  const syncAll = () => {
    const vis = boxes().filter((b) => b.closest("label").style.display !== "none");
    const on = vis.filter((b) => b.checked).length;
    allCb.checked = on === vis.length && vis.length > 0;
    allCb.indeterminate = on > 0 && on < vis.length;
  };
  syncAll();

  allCb.addEventListener("change", () => {
    boxes().forEach((b) => { if (b.closest("label").style.display !== "none") b.checked = allCb.checked; });
  });
  boxes().forEach((b) => b.addEventListener("change", syncAll));

  // In-popup search narrows the checklist (not the table).
  _fpEl.querySelector(".fp-search").addEventListener("input", (e) => {
    const q = e.target.value.trim().toLowerCase();
    _fpEl.querySelectorAll(".fp-list label").forEach((lab) => {
      const key = decodeURIComponent(lab.dataset.key).toLowerCase();
      lab.style.display = key.includes(q) ? "" : "none";
    });
    syncAll();
  });

  const apply = () => {
    const text = _fpEl.querySelector(".fp-text").value;
    const on = boxes().filter((b) => b.checked).map((b) => distinct[Number(b.dataset.i)].key);
    // All checked → "all" (null) so we don't carry a redundant full set.
    const values = on.length === distinct.length ? null : new Set(on);
    state.filters[col] = { text, values };
    closeFilterPopup();
    draw();
  };
  _fpEl.querySelector(".fp-ok").addEventListener("click", apply);
  _fpEl.querySelector(".fp-text").addEventListener("keydown", (e) => { if (e.key === "Enter") apply(); });
  _fpEl.querySelector(".fp-clear").addEventListener("click", () => {
    state.filters[col] = { text: "", values: null };
    closeFilterPopup();
    draw();
  });
  _fpEl.querySelector(".fp-cancel").addEventListener("click", closeFilterPopup);

  _fpEl.querySelector(".fp-text").focus();

  // Dismiss on outside-click, Esc, or scroll/resize (position would drift).
  _fpClose = (e) => {
    if (e.type === "keydown" && e.key !== "Escape") return;
    if (e.type === "mousedown" && _fpEl.contains(e.target)) return;
    closeFilterPopup();
  };
  setTimeout(() => {
    document.addEventListener("mousedown", _fpClose, true);
    document.addEventListener("keydown", _fpClose, true);
    window.addEventListener("scroll", _fpClose, true);
    window.addEventListener("resize", _fpClose, true);
  }, 0);
}

// ---------------------------------------------------------------------------
// Snapshot tab
// ---------------------------------------------------------------------------
async function loadSnapshotDates() {
  const { source, account } = state;
  try {
    const { dates } = await api("/api/dates", { ...accountParams(), table: "live_asset_snapshot" });
    if (source !== state.source || account !== state.account) return;
    const sel = $("#snap-date");
    sel.innerHTML = dates.map((d) => `<option>${d}</option>`).join("");
    if (dates.length) loadSnapshot(); else renderEmptySnapshot();
  } catch (e) { toast(e.message); }
}
function renderEmptySnapshot() {
  ["#snap-asset", "#snap-position-table", "#snap-target", "#snap-orders", "#snap-trades", "#snap-signals"]
    .forEach((c) => renderTable(c, []));
  renderHoldingClassificationCharts("snap", [], {}, "#snap-position-table");
}
async function loadSnapshot() {
  const date = $("#snap-date").value;
  const phase = $("#snap-phase").value;
  if (!date || !state.account) return;
  const base = accountParams();
  try {
    const [asset, pos, tgt, orders, trades] = await Promise.all([
      api("/api/asset", { ...base, start: date, end: date, snapshot_type: phase }),
      api("/api/positions", { ...base, date, snapshot_type: phase }),
      api("/api/target", { ...base, date, snapshot_type: phase }),
      api("/api/orders", { ...base, date }),
      api("/api/trades", { ...base, date }),
    ]);
    renderTable("#snap-asset", asset.rows, { csvDate: date });
    const snapTable = $("#snap-position-table");
    snapTable._highlightCodes = null;
    renderTable("#snap-position-table", pos.rows, { linkStock: true, stockInfoDate: date });
    renderHoldingClassificationCharts("snap", pos.rows, pos.classifications || {}, "#snap-position-table");
    renderTable("#snap-target", tgt.rows, { linkStock: true, stockInfoDate: date });
    renderTable("#snap-orders", orders.rows, { linkStock: true, stockInfoDate: date });
    renderTable("#snap-trades", trades.rows, { linkStock: true, stockInfoDate: date });
  } catch (e) { toast(e.message); }
  // 信号: the historical ranked signal cross-section for the selected date, read from the
  // ClickHouse warehouse (needs a live node only to resolve the table name). Loaded
  // separately so a missing node or fetch error never blocks the other snapshot panels.
  if (!hasNodeApi()) { nodeApiHint("#snap-signals"); return; }
  try {
    const sig = await api("/api/snapshot_signals",
      { account: state.account.account_id, trader: state.account.trader_id, date });
    renderTable("#snap-signals", sig.signals || [], {
      columns: SNAP_SIGNAL_COLS, headers: SNAP_SIGNAL_HEADERS,
      intCols: new Set(["rank"]),
      linkStock: true, stockInfoDate: date,
    });
  } catch (e) { $("#snap-signals").innerHTML = '<div class="empty">获取失败</div>'; }
}
$("#snap-refresh").addEventListener("click", loadSnapshot);
$("#snap-date").addEventListener("change", loadSnapshot);
$("#snap-phase").addEventListener("change", loadSnapshot);
let autoTimer = null;
$("#snap-auto").addEventListener("change", (e) => {
  clearInterval(autoTimer);
  if (e.target.checked) autoTimer = setInterval(loadSnapshot, 15000);
});

// ---------------------------------------------------------------------------
// Return report tab
// ---------------------------------------------------------------------------
// Concise Chinese headers for the return report.
const REPORT_HEADERS = {
  trade_date: "日期",
  after_total_asset: "盘后总资产",
  before_market_value: "盘前市值",
  after_market_value: "盘后市值",
  return_amount: "当日盈亏",
  strat_daily_rate: "策略日收益",
  csi2000_daily_rate: "中证2000日收益",
  excess_daily_rate: "日超额",
  daily_volatility: "日波动率",
  annual_volatility: "年化波动率",
  daily_sharpe: "日夏普",
  annual_sharpe: "年化夏普",
  week_label: "周",
  week_cum_return_amount: "本周累计盈亏",
  week_cum_strat_rate: "本周策略累计",
  week_cum_csi2000_rate: "本周中证2000累计",
  week_cum_excess_rate: "本周累计超额",
  buy_slippage_bps: "买入滑点(bp)",
  sell_slippage_bps: "卖出滑点(bp)",
  total_slippage_bps: "总滑点(bp)",
};
// Columns to sign-color (rates, excess, pnl-like amounts, slippage).
const REPORT_SIGN_COLS = new Set([
  "return_amount", "strat_daily_rate", "csi2000_daily_rate", "excess_daily_rate",
  "daily_sharpe", "annual_sharpe",
  "week_cum_return_amount", "week_cum_strat_rate", "week_cum_csi2000_rate",
  "week_cum_excess_rate", "buy_slippage_bps", "sell_slippage_bps", "total_slippage_bps",
]);
// Footer amount columns formatted with exactly two decimal places.
const REPORT_MONEY_COLS = new Set(["return_amount", "week_cum_return_amount"]);
async function loadReport() {
  if (!state.account) return;
  const start = $("#report-start").value;
  const end = $("#report-end").value || todayISO();
  if (!start) { toast("请设置起始日期"); return; }
  try {
    const { columns, rows, summary } = await api("/api/returns", { ...accountParams(), start, end });
    // Row filtering (drop dates lacking both 盘前/盘后 market values) is done in
    // SQL so the weekly cumulative columns stay consistent with the visible rows.
    // Temporarily hide the volatility/sharpe columns (日波动率/年化波动率/日夏普/年化夏普).
    const HIDDEN_REPORT_COLS = new Set([
      "daily_volatility", "annual_volatility", "daily_sharpe", "annual_sharpe",
    ]);
    const reportSummary = summary;
    renderTable("#report-table", rows, {
      columns: columns.filter((c) => !HIDDEN_REPORT_COLS.has(c)),
      headers: REPORT_HEADERS,
      csvDate: csvDateRange(start, end),
      signCols: REPORT_SIGN_COLS,
      weekBandCol: "week_label",
      footerRow: summary,
      cellFn: (col, value, row) => {
        if (row !== reportSummary || typeof value !== "number") return undefined;
        if (RATE_COLS.has(col)) {
          return `<td class="${signClass(value)}">${(value * 100).toFixed(2)}%</td>`;
        }
        if (REPORT_MONEY_COLS.has(col)) {
          return `<td class="${signClass(value)}">${value.toLocaleString(
            undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 },
          )}</td>`;
        }
        return undefined;
      },
    });
  } catch (e) { toast(e.message); }
}
$("#report-refresh").addEventListener("click", loadReport);

// ---------------------------------------------------------------------------
// Signal-quality report tab (信号质量)
// ---------------------------------------------------------------------------
const SQ_RANK_COUNTS = {
  top50_followup_rank: "top50_followup_rank_count",
  top50_return_rank: "top50_return_rank_count",
};
const SQ_RANK_COLS = Object.keys(SQ_RANK_COUNTS);
// Per-day metric columns (must match SIGNAL_QUALITY_COLUMNS in the backend).
const SIGQUAL_METRICS = [
  "rankic", "ic", "ls10",
  "top20_label_return", "top50_label_return",
  ...SQ_RANK_COLS,
  "top20_label_excess", "top50_label_excess",
  "benchmark_label_return", "sample_count",
];
const SQ_HEADERS = {
  trade_date: "日期",
  rankic: "RankIC",
  ic: "IC",
  ls10: "LS10",
  top20_label_return: "Top20收益",
  top50_label_return: "Top50收益",
  top50_followup_rank: "Top50模型平均排名",
  top50_return_rank: "Top50实际收益平均排名",
  top20_label_excess: "Top20超额",
  top50_label_excess: "Top50超额",
  benchmark_label_return: "基准收益",
  sample_count: "样本数",
  label_source: "标签来源",
};
// Trailing-edge fallback flag -> Chinese. normal = exact open-to-open forward
// return; t1_intraday = 复权 T+1 open -> 现价 (buy at T+1 open, hold to now);
// realtime_intraday = live (现价/开).
const SQ_LABEL_SOURCE = {
  normal: "正常",
  t1_intraday: "T+1持有至今",
  realtime_intraday: "实时日内",
};
// ls10 / label returns / excess are on the % axis (RATE_COLS). rankic/ic are plain
// signed 4-decimal numerics; sample_count is an int.
const SQ_SIGN_COLS = new Set([
  "rankic", "ic", "ls10",
  "top20_label_return", "top50_label_return",
  "top20_label_excess", "top50_label_excess", "benchmark_label_return",
]);
const SQ_INT_COLS = new Set(["sample_count", ...SQ_RANK_COLS]);

// Small stats helpers matching the reference aggregation (pandas mean / sample std
// ddof=1 / share > 0). NaN-safe: they operate on the finite numbers only.
function _finite(arr) { return arr.filter((x) => typeof x === "number" && isFinite(x)); }
function _mean(arr) { const a = _finite(arr); return a.length ? a.reduce((s, x) => s + x, 0) / a.length : NaN; }
function _stdSample(arr) {
  const a = _finite(arr);
  if (a.length < 2) return NaN;
  const m = a.reduce((s, x) => s + x, 0) / a.length;
  const v = a.reduce((s, x) => s + (x - m) * (x - m), 0) / (a.length - 1);
  return Math.sqrt(v);
}
function _positiveRatio(arr) { const a = _finite(arr); return a.length ? a.filter((x) => x > 0).length / a.length : NaN; }
function _fmtNum(v, d = 4) { return (typeof v === "number" && isFinite(v)) ? v.toFixed(d) : "—"; }
function _fmtPct(v) { return (typeof v === "number" && isFinite(v)) ? (v * 100).toFixed(2) + "%" : "—"; }

// Footer for 信号质量: period-level scalars computed over the visible per-day rows,
// matching the reference's sub.ic.mean()/sub.ic.std() aggregation. RankICIR/ICIR go
// under their base column; positive ratios under the topN columns; TopN means are the
// straight column means (rate-formatted by the table).
function buildSignalQualitySummary(rows) {
  if (!rows || rows.length === 0) return null;
  const col = (c) => rows.map((r) => r[c]);
  const rankicMean = _mean(col("rankic")), rankicStd = _stdSample(col("rankic"));
  const icMean = _mean(col("ic")), icStd = _stdSample(col("ic"));
  const rankicIR = (isFinite(rankicStd) && rankicStd !== 0) ? rankicMean / rankicStd : NaN;
  const icIR = (isFinite(icStd) && icStd !== 0) ? icMean / icStd : NaN;
  const out = { trade_date: "合计/IR" };
  // RankIC column: mean + RankICIR + positive ratio.
  out.rankic = `均值 ${_fmtNum(rankicMean)}｜IR ${_fmtNum(rankicIR, 3)}｜胜率 ${_fmtPct(_positiveRatio(col("rankic")))}`;
  out.ic = `均值 ${_fmtNum(icMean)}｜IR ${_fmtNum(icIR, 3)}｜胜率 ${_fmtPct(_positiveRatio(col("ic")))}`;
  out.ls10 = `均值 ${_fmtPct(_mean(col("ls10")))}`;
  // TopN columns: mean return + positive ratio (share of days with return > 0).
  out.top20_label_return = `均值 ${_fmtPct(_mean(col("top20_label_return")))}｜胜率 ${_fmtPct(_positiveRatio(col("top20_label_return")))}`;
  out.top50_label_return = `均值 ${_fmtPct(_mean(col("top50_label_return")))}｜胜率 ${_fmtPct(_positiveRatio(col("top50_label_return")))}`;
  for (const field of SQ_RANK_COLS) out[field] = _mean(col(field));
  out.top20_label_excess = `均值 ${_fmtPct(_mean(col("top20_label_excess")))}`;
  out.top50_label_excess = `均值 ${_fmtPct(_mean(col("top50_label_excess")))}`;
  out.benchmark_label_return = `均值 ${_fmtPct(_mean(col("benchmark_label_return")))}`;
  out.sample_count = "";
  out.label_source = "";
  return out;
}

const AUCTION_HEADERS = {
  trade_date: "日期", decision_time: "决策时刻", stock: "股票", side: "方向", status: "竞价状态",
  virtual_price: "虚拟价", open_price: "开盘价", limit_price: "限价",
  open_virtual_bps: "开盘/虚拟 BP", limit_virtual_bps: "限价/虚拟 BP", limit_open_bps: "限价/开盘 BP",
  virtual_qty: "虚拟量", open_qty: "开盘量", order_qty: "委托量", auction_fill_qty: "竞价成交量",
  order_virtual_rate: "委托/虚拟 %", fill_open_rate: "成交/开盘 %", auction_fill_rate: "竞价成交率 %",
  transfer_ms: "传输 ms", to_decision_ms: "至决策 ms",
  rq_time: "米筐时刻", rq_price: "米筐虚拟价", rq_qty: "米筐虚拟量",
  rq_unmatched_qty: "米筐未匹配量", rq_unmatched_side: "米筐未匹配方向",
};
const AUCTION_RATE_COLS = new Set(["order_virtual_rate", "fill_open_rate", "auction_fill_rate"]);
const AUCTION_IDENTITY = { decision: "竞价决策", initialized: "委托初始化", broker_time: "券商委托时间" };
const AUCTION_SCATTER_AXES = { open_qty: "开盘成交量", virtual_qty: "虚拟成交量" };
const AUCTION_SCATTER_MARKS = {
  "全成": { symbol: "circle", size: 9 },
  "部成": { symbol: "emptyDiamond", size: 12 },
  "未成": { symbol: "path://M0,1.5 L1.5,0 L5,3.5 L8.5,0 L10,1.5 L6.5,5 L10,8.5 L8.5,10 L5,6.5 L1.5,10 L0,8.5 L3.5,5 Z", size: 16 },
};
let openingAuctionPending = null;
let openingAuctionShown = null;
let openingAuctionVisibleRows = [];
let openingAuctionSelected = null;
let openingAuctionClickTimer = null;

function auctionOrderKey(row) {
  return JSON.stringify([row.trade_date, row.client_order_id]);
}

function auctionScatterPoint(row, denominator) {
  const { side, limit_price: limit, open_price: open, order_qty: quantity } = row;
  const volume = row[denominator];
  if (!["买", "卖"].includes(side) || !Object.hasOwn(AUCTION_SCATTER_MARKS, row.status)
      || ![limit, open, quantity, volume].every((n) => Number.isFinite(n) && n > 0)) return null;
  const bps = (side === "买" ? limit - open : open - limit) / open * 10000;
  return {
    key: auctionOrderKey(row), row,
    value: [quantity / volume * 100, Math.abs(bps) < 1e-8 ? 0 : bps],
  };
}

function auctionMarketCap(value) {
  return Number.isFinite(value) ? `${(value / 1e8).toFixed(2)} 亿元` : "—";
}

function auctionScatterYAxis(points) {
  const maxAbs = points.reduce((max, point) => Math.max(max, Math.abs(point.value[1])), 0);
  const paddedMax = (maxAbs || 1) * 1.04;
  const targetStep = paddedMax / 6;
  const magnitude = 10 ** Math.floor(Math.log10(targetStep));
  const interval = [1, 2, 2.5, 5, 10].map((factor) => factor * magnitude)
    .find((step) => step >= targetStep);
  const max = Math.ceil(paddedMax / interval) * interval;
  return { min: -max, max, interval };
}

function selectAuctionOrder(key, scroll = false) {
  const table = $("#auction-table");
  const target = Array.from(table.querySelectorAll("tbody tr[data-row-key]"))
    .find((row) => row.dataset.rowKey === key);
  if (!target) return;
  table.querySelector("tbody tr.auction-selected")?.classList.remove("auction-selected");
  openingAuctionSelected = key;
  target.classList.add("auction-selected");
  if (scroll) {
    target.tabIndex = -1;
    target.focus({ preventScroll: true });
    target.scrollIntoView({ block: "center", inline: "nearest", behavior: "smooth" });
  }
}

function focusAuctionOrder({ data }) {
  if (!data?.key) return;
  // Keep the scatter point under the pointer until a possible double-click.
  clearTimeout(openingAuctionClickTimer);
  openingAuctionClickTimer = setTimeout(() => {
    if ($("#tab-opening-auction").classList.contains("active")) selectAuctionOrder(data.key, true);
  }, 500);
}

function openAuctionOrderExecution(row) {
  if (!row?.stock_code || !row.client_order_id || !state.account
      || openingAuctionShown?.scope !== JSON.stringify(accountParams())) return;
  clearTimeout(openingAuctionClickTimer);
  selectAuctionOrder(auctionOrderKey(row));
  captureJumpOrigin();
  activateNavItem($('.nav-item[data-tab="orderexec"]'), { load: false, preserveJump: true });
  $("#oe-code").value = row.stock_code;
  $("#oe-date").value = row.trade_date;
  $("#oe-start").value = "09:24:20";
  $("#oe-end").value = "09:25:05";
  setOrderExecutionFocus(row);
  clearOrderExecutionResults();
  plotOrderExecution();
}

function openAuctionScatterOrder({ data }) {
  openAuctionOrderExecution(data?.row);
}

function renderOpeningAuctionScatter() {
  const denominator = $("#auction-x-axis").value;
  const denominatorName = AUCTION_SCATTER_AXES[denominator];
  const bySide = { "买": [], "卖": [] };
  let minX = Infinity, maxX = 0;
  for (const row of openingAuctionVisibleRows) {
    const point = auctionScatterPoint(row, denominator);
    if (!point) continue;
    bySide[row.side].push(point);
    minX = Math.min(minX, point.value[0]);
    maxX = Math.max(maxX, point.value[0]);
  }
  for (const [side, selector] of [["买", "#auction-buy-count"], ["卖", "#auction-sell-count"]]) {
    const points = bySide[side];
    const counts = { "全成": 0, "未成": 0, "部成": 0 };
    for (const { row } of points) counts[row.status] += 1;
    const breakdown = Object.entries(counts).map(([status, count]) => `${status} ${count}`).join(" · ");
    $(selector).textContent = `${points.length} 笔 · ${breakdown}`;
  }
  const omitted = openingAuctionVisibleRows.length - bySide["买"].length - bySide["卖"].length;
  $("#auction-chart-missing").textContent = omitted ? `${omitted} 笔价量不全，保留在表中` : "";
  if (typeof echarts === "undefined") {
    $("#auction-chart-missing").textContent = "图表组件加载失败";
    return;
  }
  for (const [side, id, color] of [
    ["买", "auction-buy-chart", "#ef5350"], ["卖", "auction-sell-chart", "#26a69a"],
  ]) {
    const points = bySide[side];
    const chart = getChart(id);
    chart.setOption({
      animation: false,
      grid: { left: 62, right: 16, top: 14, bottom: 52 },
      tooltip: {
        trigger: "item", confine: true,
        formatter: ({ data }) => {
          if (!data?.row) return "";
          const { row, value: [ratio, bps] } = data;
          return [
            `${escapeHtml(row.stock || row.stock_code)} · ${escapeHtml(row.status)}`,
            `${escapeHtml(row.trade_date)} ${escapeHtml(auctionCellDisplay("decision_time", row.decision_time))}`,
            `委托 ${fmt(row.order_qty)} 股 · ${denominatorName} ${fmt(row[denominator])} 股`,
            `委托占比 ${ratio.toFixed(2)}% · 我方竞价成交 ${fmt(row.auction_fill_qty)} 股`,
            `限价 ${fmt(row.limit_price)} · 开盘价 ${fmt(row.open_price)}`,
            `有向价差 ${bps > 0 ? "+" : ""}${bps.toFixed(2)} BP`,
            `流通市值 / 总市值 ${auctionMarketCap(row.circulating_market_cap)} / ${auctionMarketCap(row.total_market_cap)}`,
            `前 5 个交易日平均换手率 ${pct(row.average_turnover_rate_5d) || "—"}`,
          ].join("<br>");
        },
      },
      xAxis: {
        type: "log", min: maxX ? minX / 1.25 : 0.1, max: maxX ? maxX * 1.25 : 100,
        name: `委托量 ÷ ${denominatorName}（对数）`, nameLocation: "middle", nameGap: 32,
        axisLine: { onZero: false }, axisLabel: { formatter: "{value}%" },
      },
      yAxis: {
        type: "value", ...auctionScatterYAxis(points),
        name: "限价距开盘（BP）", nameLocation: "middle", nameGap: 43,
      },
      graphic: points.length ? [] : [{
        type: "text", left: "center", top: "middle", silent: true,
        style: { text: "无可绘制的委托", fill: "#8a94a8" },
      }],
      series: Object.entries(AUCTION_SCATTER_MARKS).map(([status, mark], index) => ({
        name: status, type: "scatter", symbol: mark.symbol, symbolSize: mark.size,
        data: points.filter((point) => point.row.status === status),
        itemStyle: { color, opacity: 0.9 }, emphasis: { scale: 1.35 },
        markLine: index === 0 ? {
          silent: true, symbol: "none", label: { show: false },
          lineStyle: { color: "#8a94a8", type: "solid" }, data: [{ yAxis: 0 }],
        } : undefined,
      })),
    }, { notMerge: true });
    chart.off("click", focusAuctionOrder);
    chart.on("click", focusAuctionOrder);
    chart.off("dblclick", openAuctionScatterOrder);
    chart.on("dblclick", openAuctionScatterOrder);
  }
}

function setOpeningAuctionRows(rows) {
  openingAuctionVisibleRows = rows;
  renderOpeningAuctionScatter();
}

function auctionCellDisplay(column, value) {
  if (value === null || value === undefined) return "—";
  if (AUCTION_RATE_COLS.has(column)) return pct(value);
  if (column === "decision_time" || column === "rq_time") return value.slice(0, 12);
  if (column.endsWith("_bps")) return value.toFixed(2);
  if (column.endsWith("_ms")) return value.toFixed(3);
  return fmt(value);
}

async function loadOpeningAuction({ background = false } = {}) {
  if (!state.account) return;
  const account = accountParams();
  const endInput = $("#auction-end");
  const startInput = $("#auction-start");
  const todayShanghai = shanghaiTodayISO();
  if (!endInput.value) endInput.value = todayShanghai;
  if (!startInput.value) {
    const start = new Date(`${endInput.value}T00:00:00Z`);
    start.setUTCDate(start.getUTCDate() - 29);
    startInput.value = start.toISOString().slice(0, 10);
  }
  const params = { ...account, start: startInput.value, end: endInput.value };
  const key = JSON.stringify(params);
  if (openingAuctionPending?.key === key) return;
  openingAuctionPending?.controller.abort();
  const controller = new AbortController();
  openingAuctionPending = { key, controller };
  const currentRequest = () => openingAuctionPending?.controller === controller && state.account
    && account.source === state.source && account.account === state.account.account_id
    && account.trader === state.account.trader_id;
  const table = $("#auction-table");
  if (openingAuctionShown?.key !== key) {
    table.innerHTML = '<div class="empty">加载中…</div>';
    openingAuctionShown = null;
    openingAuctionSelected = null;
    if (openingAuctionVisibleRows.length) setOpeningAuctionRows([]);
  }
  try {
    const result = await api("/api/opening-auction-orders", params, { signal: controller.signal });
    if (!currentRequest()) return;
    const fingerprint = JSON.stringify(result.rows);
    if (openingAuctionShown?.key === key && openingAuctionShown.fingerprint === fingerprint) return;
    const rows = result.rows.map((row) => ({
      ...row, stock: [row.stock_code, row.stock_name].filter(Boolean).join(" "),
    }));
    renderTable("#auction-table", rows, {
      columns: Object.keys(AUCTION_HEADERS), headers: AUCTION_HEADERS,
      csvDate: csvDateRange(params.start, params.end),
      rateCols: AUCTION_RATE_COLS, numericCols: new Set(["transfer_ms", "to_decision_ms"]),
      rangeFilters: true, displayValue: auctionCellDisplay,
      rowKey: auctionOrderKey,
      rowClass: (row) => auctionOrderKey(row) === openingAuctionSelected ? "auction-selected" : "",
      onView: setOpeningAuctionRows,
      cellFn: (column, value, row) => {
        const display = escapeHtml(auctionCellDisplay(column, value));
        if (column === "side") {
          const color = value === "买" ? "pos" : value === "卖" ? "neg" : "";
          return `<td class="text ${color}">${display}</td>`;
        }
        if (column === "status") {
          const source = AUCTION_IDENTITY[row.identity_source];
          const title = [row.client_order_id, source && `识别来源：${source}`].filter(Boolean).join(" · ");
          return `<td class="text" title="${escapeHtml(title)}">${display}</td>`;
        }
        if (column.endsWith("_time")) {
          return `<td class="text" title="${escapeHtml(value)}">${display}</td>`;
        }
        if ((column === "open_price" || column === "open_qty") && row.open_source) {
          const source = row.open_source === "ods"
            ? `ODS 写入 ${row.open_capture_time}` : "米筐竞价 tick";
          return `<td title="${escapeHtml(source)}">${display}</td>`;
        }
        const textColumn = ["trade_date", "stock", "rq_unmatched_side"].includes(column);
        return `<td class="${textColumn ? "text" : ""}">${display}</td>`;
      },
    });
    openingAuctionShown = { key, fingerprint, scope: JSON.stringify(account) };
  } catch (error) {
    if (!currentRequest() || error.name === "AbortError") return;
    if (openingAuctionShown?.key === key) {
      if (!background) toast(error.message);
    }
    else table.innerHTML = `<div class="empty">${escapeHtml(error.message)}</div>`;
  } finally {
    if (openingAuctionPending?.controller === controller) openingAuctionPending = null;
  }
}

$("#auction-refresh").addEventListener("click", loadOpeningAuction);
$("#auction-start").addEventListener("change", loadOpeningAuction);
$("#auction-end").addEventListener("change", loadOpeningAuction);
$("#auction-x-axis").addEventListener("change", renderOpeningAuctionScatter);
$("#auction-table").addEventListener("dblclick", (event) => {
  const target = event.target.closest("tbody tr[data-row-key]");
  if (!target) return;
  openAuctionOrderExecution(openingAuctionVisibleRows.find((row) => auctionOrderKey(row) === target.dataset.rowKey));
});
setInterval(() => {
  if (document.hidden || !$("#tab-opening-auction").classList.contains("active")
      || !$("#auction-auto-refresh").checked) return;
  const today = shanghaiTodayISO();
  if ($("#auction-start").value <= today && today <= $("#auction-end").value) {
    loadOpeningAuction({ background: true });
  }
}, 30000);

const AUCTION_LOSS_STATUSES = {
  ok: "有有效分钟",
  missing_auction_plan: "缺少竞价规划",
  missing_preopen_positions: "缺少盘前持仓快照",
  no_trades: "无计划交易",
  missing_minutes: "缺少历史分钟行情",
  missing_open_prices: "缺少开盘价",
  missing_complete_minutes: "无完整分钟行情",
};
let auctionLossRequest;

async function loadAuctionTradeLoss() {
  auctionLossRequest?.abort();
  auctionLossRequest = null;
  const meta = $("#auction-loss-summary");
  const chartElement = $("#auction-loss-chart");
  const coverage = $("#auction-loss-coverage");
  chartElement.hidden = true;
  coverage.hidden = true;
  if (!state.account) {
    meta.textContent = "请选择账户";
    return;
  }

  const startInput = $("#auction-loss-start");
  const endInput = $("#auction-loss-end");
  if (!startInput.value && !endInput.value) {
    endInput.value = shanghaiTodayISO();
    const start = new Date(`${endInput.value}T00:00:00Z`);
    start.setUTCDate(start.getUTCDate() - 29);
    startInput.value = start.toISOString().slice(0, 10);
  }
  if (!startInput.value || !endInput.value || startInput.value > endInput.value) {
    meta.textContent = "请选择有效的起止日期";
    return;
  }

  const params = { ...accountParams(), start: startInput.value, end: endInput.value };
  const controller = new AbortController();
  auctionLossRequest = controller;
  const isCurrent = () => auctionLossRequest === controller && state.account
    && state.source === params.source && state.account.account_id === params.account
    && state.account.trader_id === params.trader;
  meta.textContent = "加载中…";
  try {
    const result = await api("/api/offline/auction-trade-loss", params, { signal: controller.signal });
    if (!isCurrent()) return;
    renderAuctionTradeLoss(result);
  } catch (error) {
    if (!isCurrent()) return;
    chartElement.hidden = true;
    coverage.hidden = true;
    meta.textContent = `加载失败：${error.message}`;
  } finally {
    if (auctionLossRequest === controller) auctionLossRequest = null;
  }
}

const TRADE_LOSS_EXECUTION_LINES = [
  { label: "已成交延后损失", group: "execution", field: "delayed_loss", color: "#4c8dff", lineType: "dashed" },
  { label: "待交易损失", group: "execution", field: "pending_loss", color: "#26a69a", lineType: "dotted" },
  { label: "集合竞价已提交", group: "auction", field: "submitted", color: "#c084fc", lineType: "dashed" },
  { label: "集合竞价未提交", group: "auction", field: "not_submitted", color: "#f472b6", lineType: "dotted" },
  { label: "集合竞价已成交", group: "auction", field: "filled", color: "#67e8f9", lineType: "solid" },
  { label: "集合竞价后剩余", group: "auction", field: "remaining", color: "#a3e635", lineType: "dashed" },
];

function renderAuctionTradeLoss({ start, end, days, points }) {
  const counts = new Map();
  for (const day of days) counts.set(day.status, (counts.get(day.status) || 0) + 1);
  const excluded = Object.entries(AUCTION_LOSS_STATUSES)
    .filter(([status]) => status !== "ok" && counts.has(status))
    .map(([status, label]) => `${label} ${counts.get(status)} 日`);
  $("#auction-loss-summary").textContent = days.length
    ? [`区间共 ${days.length} 个交易日`, `计划曲线至少一个有效分钟 ${counts.get("ok") || 0} 日`, ...excluded].join(" · ")
    : "所选区间无交易日";
  if (!days.length) return;

  renderTable("#auction-loss-days", days.map((day) => ({
    ...day, status: AUCTION_LOSS_STATUSES[day.status],
  })), {
    headers: { trade_date: "交易日", status: "样本状态", planning_time: "规划归档时间",
      target_version: "目标版本", open_amount: "开盘计划交易总额（元）", valid_minutes: "有效分钟数" },
    columns: ["trade_date", "status", "planning_time", "target_version", "open_amount", "valid_minutes"],
    numericCols: new Set(["valid_minutes"]),
    csvDate: csvDateRange(start, end),
  });
  $("#auction-loss-coverage").hidden = false;
  if (!points.length) return;

  const chartElement = $("#auction-loss-chart");
  chartElement.hidden = false;
  const lines = [
    { label: "计划交易损失", field: "plan", color: "#f5a524", lineType: "solid" },
    ...TRADE_LOSS_EXECUTION_LINES,
  ];
  const labels = points.map((point) => point.minute === "next_open" ? "次日开盘" : point.minute);
  const chart = getChart(chartElement.id);
  chart.setOption({
    animation: false,
    legend: { type: "scroll", top: 8 },
    grid: { left: 85, right: 40, top: 62, bottom: 54 },
    tooltip: {
      trigger: "axis",
      formatter: (items) => {
        if (!items.length) return "";
        const index = items[0].dataIndex;
        return [labels[index], ...items.map((item) => {
          const { loss_bps, valid_days, loss_bps_denominator } = points[index].series[item.seriesId];
          const loss = loss_bps === null ? "—" : `${fmt(loss_bps)} bp`;
          return `${item.marker}${item.seriesName} ${loss} · 有效日 ${valid_days}/${days.length}` +
            ` · 分母 ${fmt(loss_bps_denominator)} 元`;
        })].join("<br>");
      },
    },
    xAxis: { type: "category", name: "上海时间", nameLocation: "middle", nameGap: 28,
      data: labels, boundaryGap: false, axisLabel: { showMaxLabel: true } },
    yAxis: { type: "value", name: "交易损失（bp）" },
    series: lines.map(({ label, field, color, lineType }) => {
      const data = points.map((point) => point.series[field].loss_bps);
      return {
        id: field, name: label, type: "line", showAllSymbol: true, connectNulls: false, data,
        symbol: "circle",
        symbolSize: (_, { dataIndex }) => data[dataIndex] != null && (points[dataIndex].minute === "next_open" ||
          data[dataIndex - 1] == null && data[dataIndex + 1] == null) ? 6 : 0,
        lineStyle: { width: field === "plan" ? 3 : 2, type: lineType, color },
        itemStyle: { color },
        markLine: field === "plan"
          ? { silent: true, symbol: "none", label: { show: false }, data: [{ yAxis: 0 }] } : undefined,
      };
    }),
  }, true);
}

$("#auction-loss-refresh").addEventListener("click", loadAuctionTradeLoss);
$("#auction-loss-start").addEventListener("change", loadAuctionTradeLoss);
$("#auction-loss-end").addEventListener("change", loadAuctionTradeLoss);

let signalQualityRequestId = 0;
async function loadSignalQuality() {
  const requestId = ++signalQualityRequestId;
  if (!state.account) return;
  if (!hasNodeApi()) { nodeApiHint("#sq-table"); return; }
  const start = $("#sq-start").value || monthsBefore(null, 1);
  const end = $("#sq-end").value || todayISO();
  const holding = parseInt($("#sq-holding").value, 10) || 3;
  if (!$("#sq-start").value) $("#sq-start").value = start;
  if (!$("#sq-end").value) $("#sq-end").value = end;
  try {
    const res = await api("/api/signal_quality", { ...accountParams(), start, end, holding_days: holding });
    if (requestId !== signalQualityRequestId) return;
    const { columns, rows } = res;
    const hint = $("#sq-hint");
    if (hint) {
      hint.textContent = `预测库 ${res.predictions_database || "?"}.${res.predictions_table || "?"}｜窗口 ${res.holding_days} 日｜`
        + "标签=复权开盘价 t+1→t+(N+1)，基准=中证全指；"
        + "模型排名取 T+N 日。实际收益排名按该窗口的复权收益排序，未到期或退出开盘价缺失时用现价估算。";
    }
    renderTable("#sq-table", rows, {
      columns: columns.filter((field) => !Object.values(SQ_RANK_COUNTS).includes(field)),
      headers: SQ_HEADERS,
      csvDate: csvDateRange(start, end),
      signCols: SQ_SIGN_COLS,
      intCols: SQ_INT_COLS,
      footerFn: buildSignalQualitySummary,
      cellFn: (c, v) => {
        if (Object.hasOwn(SQ_RANK_COUNTS, c)) return `<td>${_fmtNum(v, 0)}</td>`;
        if (c === "label_source") return `<td class="text">${SQ_LABEL_SOURCE[v] || v || ""}</td>`;
      },
      // Amber-tint any approximate (non-normal) row so it's never mistaken for exact.
      rowClass: (row) => (row.label_source && row.label_source !== "normal" ? "approx-row" : ""),
    });
  } catch (e) {
    if (requestId !== signalQualityRequestId) return;
    toast(e.message);
    $("#sq-table").innerHTML = '<div class="empty">无数据</div>';
  }
}
$("#sq-refresh").addEventListener("click", loadSignalQuality);
$("#sq-holding").addEventListener("change", loadSignalQuality);

// ---------------------------------------------------------------------------
// Charts registry
// ---------------------------------------------------------------------------
const charts = {};
const CHART_WHEEL_ZOOM = !navigator.platform.startsWith("Mac");
function preserveChartPageScroll(event) {
  if (event.deltaY !== 0 && Math.abs(event.deltaY) >= Math.abs(event.deltaX)) {
    event.stopPropagation();
  }
}
function getChart(id) {
  if (!charts[id]) {
    const dom = document.getElementById(id);
    if (!CHART_WHEEL_ZOOM) {
      dom.addEventListener("wheel", preserveChartPageScroll, { capture: true, passive: true });
    }
    charts[id] = echarts.init(dom, "dark");
  }
  // A chart first init'd while its tab was hidden gets a 0x0 canvas; resize on
  // every access so a now-visible container is measured correctly before draw.
  charts[id].resize();
  return charts[id];
}
function resizeCharts() { Object.values(charts).forEach((c) => c.resize()); }
// A container that is rebuilt from innerHTML detaches its chart canvas; dispose the
// cached instance first so ECharts never keeps a dead DOM node.
function disposeChart(id) {
  if (charts[id]) {
    charts[id].dispose();
    delete charts[id];
  }
}
window.addEventListener("resize", resizeCharts);

// ---------------------------------------------------------------------------
// Holdings classification charts (snapshot + realtime)
// ---------------------------------------------------------------------------
const HOLDING_CHARTS = [
  { suffix: "sw-l1", title: "申万一级行业", field: "sw_industry_l1", type: "pie", minPercentage: 0.03 },
  { suffix: "sw-l2", title: "申万二级行业", field: "sw_industry_l2", type: "pie", minPercentage: 0.03 },
  { suffix: "sw-l3", title: "申万三级行业", field: "sw_industry_l3", type: "pie", minPercentage: 0.03 },
  { suffix: "rq-l1", title: "米筐一级分类（非申万）", field: "rq_industry_l1", type: "pie", minPercentage: 0.03 },
  { suffix: "rq-l2", title: "米筐二级分类（非申万）", field: "rq_industry_l2", type: "pie", minPercentage: 0.03 },
  { suffix: "rq-l3", title: "米筐三级分类（非申万）", field: "rq_industry_l3", type: "pie", minPercentage: 0.03 },
  { suffix: "rq-concept", title: "米筐概念", field: "rq_concepts", type: "bar", minPercentage: 0.05, wide: true },
  { suffix: "rq-sector", title: "米筐板块", field: "rq_sectors", type: "pie", minPercentage: 0.03, wide: true },
  { suffix: "dc-concept", title: "东财概念", field: "dc_concepts", type: "bar", minPercentage: 0.05, wide: true },
  { suffix: "dc-member-concept", title: "东财概念板块", field: "dc_member_concepts", type: "bar", minPercentage: 0.05, wide: true },
  { suffix: "dc-member-industry", title: "东财行业板块", field: "dc_member_industries", type: "bar", minPercentage: 0.05, wide: true },
  { suffix: "dc-member-region", title: "东财地域板块", field: "dc_member_regions", type: "bar", minPercentage: 0.05, wide: true },
];

function holdingChartValue(row) {
  const candidates = [row.market_value, row.nt_market_value];
  for (const candidate of candidates) {
    const value = Number(candidate);
    if (Number.isFinite(value) && value > 0) return value;
  }
  const volume = Number(row.volume ?? row.nt_net_qty);
  for (const price of [row.last_price, row.nt_last_price, row.close_price, row.avg_price]) {
    const value = volume * Number(price);
    if (Number.isFinite(value) && value > 0) return value;
  }
  return 0;
}

// When "(全部)" snapshot phases are selected, one stock can occur more than once.
// Chart the most recently written row so its position value is not double-counted.
function latestHoldingRows(rows) {
  const byCode = new Map();
  for (const row of rows || []) {
    const code = String(row.stock_code || "");
    if (!code) continue;
    const previous = byCode.get(code);
    if (!previous || String(row.write_time || "") > String(previous.write_time || "")) byCode.set(code, row);
  }
  return Array.from(byCode.values());
}

function holdingParts(rows, classifications, field, minPercentage, histogram, totalMarketValue) {
  const aggregated = new Map();
  for (const row of latestHoldingRows(rows)) {
    const code = String(row.stock_code || "");
    const value = holdingChartValue(row);
    if (!code || value <= 0) continue;
    const classification = classifications[code] || {};
    const raw = classification[field];
    const values = Array.isArray(raw) ? raw : (raw ? [raw] : ["未分类"]);
    for (const name of new Set(values.filter(Boolean).map(String))) {
      const part = aggregated.get(name) || { name, value: 0, codes: new Set() };
      part.value += value;
      part.codes.add(code);
      aggregated.set(name, part);
    }
  }
  let parts = Array.from(aggregated.values()).sort((a, b) => b.value - a.value || a.name.localeCompare(b.name));
  const aboveThreshold = (part) => totalMarketValue > 0 && part.value / totalMarketValue > minPercentage;
  if (histogram) {
    // Overlapping concept/index memberships make a rolled-up "其他" bar
    // misleadingly large. Show every exposure above the threshold and omit the rest.
    parts = parts.filter(aboveThreshold);
  } else {
    const kept = parts.filter(aboveThreshold);
    const minor = parts.filter((part) => !aboveThreshold(part));
    if (minor.length) {
      const other = { name: "其他", value: 0, codes: new Set() };
      for (const part of minor) {
        other.value += part.value;
        part.codes.forEach((code) => other.codes.add(code));
      }
      parts = kept.concat(other);
    } else {
      parts = kept;
    }
  }
  parts = parts.map((part) => ({ ...part, codes: Array.from(part.codes) }));
  // Histograms are explicitly ordered by exposure from high (left) to low (right).
  if (histogram) parts.sort((a, b) => b.value - a.value || a.name.localeCompare(b.name));
  return parts;
}

function holdingValueLabel(value) {
  const n = Number(value) || 0;
  if (Math.abs(n) >= 1e8) return `${(n / 1e8).toFixed(2)}亿`;
  if (Math.abs(n) >= 1e4) return `${(n / 1e4).toFixed(1)}万`;
  return n.toLocaleString("zh-CN", { maximumFractionDigits: 0 });
}

function focusHoldingRows(tableSelector, codes) {
  const table = $(tableSelector);
  if (!table) return;
  table._highlightCodes = new Set((codes || []).map(String));
  if (table._tableState && table._tableState.redraw) table._tableState.redraw();
  table.tabIndex = -1;
  table.focus({ preventScroll: true });
  const first = table.querySelector("tbody tr.classification-match");
  (first || table).scrollIntoView({ behavior: "smooth", block: "center" });
  if (!first) toast("匹配持仓当前被表格筛选条件隐藏");
}

function clearHoldingRowHighlight(tableSelector) {
  const table = $(tableSelector);
  if (!table) return;
  table._highlightCodes = null;
  if (table._tableState && table._tableState.redraw) table._tableState.redraw();
}

let activeHoldingSelection = null;
let syncingHoldingSelection = false;

function bindHoldingChartClick(chart, tableSelector, prefix) {
  chart.off("selectchanged");
  chart.on("selectchanged", (event) => {
    if (syncingHoldingSelection) return;
    const selected = (event.selected || []).find((item) => item.seriesIndex === 0);
    const selectedIndexes = selected
      ? (Array.isArray(selected.dataIndex) ? selected.dataIndex : [selected.dataIndex])
      : [];
    const dataIndex = selectedIndexes.length ? selectedIndexes[selectedIndexes.length - 1] : null;
    syncingHoldingSelection = true;
    try {
      if (dataIndex === null || dataIndex === undefined) {
        if (activeHoldingSelection && activeHoldingSelection.chart === chart) {
          clearHoldingRowHighlight(activeHoldingSelection.tableSelector);
          activeHoldingSelection = null;
        }
        return;
      }
      if (activeHoldingSelection) {
        const previous = activeHoldingSelection;
        if (previous.chart !== chart && !previous.chart.isDisposed()) {
          previous.chart.dispatchAction({
            type: "unselect", seriesIndex: 0, dataIndex: previous.dataIndex,
          });
        }
        clearHoldingRowHighlight(previous.tableSelector);
      }
      activeHoldingSelection = { chart, dataIndex, tableSelector, prefix };
      const datum = (((chart.getOption().series || [])[0] || {}).data || [])[dataIndex];
      focusHoldingRows(tableSelector, datum && datum.codes);
    } finally {
      syncingHoldingSelection = false;
    }
  });
  chart.on("mouseover", () => chart.getZr().setCursorStyle("pointer"));
  chart.on("mouseout", () => chart.getZr().setCursorStyle("default"));
}

function bindHoldingChartTrackpad(chart, totalBars, visibleBars) {
  if (totalBars <= visibleBars) return;
  const dom = chart.getDom();
  let pendingPixels = 0;
  let animationFrame = null;
  dom.addEventListener("wheel", (event) => {
    // Preserve ordinary page scrolling; only a predominantly horizontal
    // two-finger gesture pans the category window.
    if (Math.abs(event.deltaX) < 1 || Math.abs(event.deltaX) <= Math.abs(event.deltaY)) return;
    event.preventDefault();
    event.stopPropagation();
    const scale = event.deltaMode === WheelEvent.DOM_DELTA_LINE ? 16
      : event.deltaMode === WheelEvent.DOM_DELTA_PAGE ? dom.clientWidth : 1;
    pendingPixels += event.deltaX * scale;
    if (animationFrame !== null) return;
    animationFrame = requestAnimationFrame(() => {
      animationFrame = null;
      if (chart.isDisposed()) return;
      const zoom = (chart.getOption().dataZoom || [])[0] || {};
      const denominator = Math.max(1, totalBars - 1);
      const currentStart = Number.isFinite(Number(zoom.start))
        ? Number(zoom.start)
        : Number(zoom.startValue || 0) / denominator * 100;
      const currentEnd = Number.isFinite(Number(zoom.end))
        ? Number(zoom.end)
        : Number(zoom.endValue ?? visibleBars - 1) / denominator * 100;
      const windowPercent = currentEnd - currentStart;
      const deltaPercent = pendingPixels / Math.max(1, dom.clientWidth) * 100;
      pendingPixels = 0;
      const nextStart = Math.max(0, Math.min(100 - windowPercent, currentStart + deltaPercent));
      if (Math.abs(nextStart - currentStart) < 0.001) return;
      const range = { start: nextStart, end: nextStart + windowPercent };
      chart.dispatchAction({
        type: "dataZoom",
        batch: [
          { dataZoomIndex: 0, ...range },
          { dataZoomIndex: 1, ...range },
        ],
      });
    });
  }, { passive: false, capture: true });
}

function bindHoldingChartEntryFlash(chart, totalBars, visibleBars) {
  if (totalBars <= visibleBars) return;
  let previousFirst = 0;
  let previousLast = visibleBars - 1;
  let scheduled = false;
  let clearTimer = null;
  chart.off("datazoom");
  chart.on("datazoom", () => {
    if (scheduled) return;
    scheduled = true;
    requestAnimationFrame(() => {
      scheduled = false;
      if (chart.isDisposed()) return;
      const zoom = (chart.getOption().dataZoom || [])[0] || {};
      const denominator = Math.max(1, totalBars - 1);
      const startPercent = Number.isFinite(Number(zoom.start))
        ? Number(zoom.start)
        : Number(zoom.startValue || 0) / denominator * 100;
      const endPercent = Number.isFinite(Number(zoom.end))
        ? Number(zoom.end)
        : Number(zoom.endValue ?? visibleBars - 1) / denominator * 100;
      const first = Math.max(0, Math.floor(startPercent / 100 * denominator));
      const last = Math.min(totalBars - 1, Math.ceil(endPercent / 100 * denominator));
      const entered = [];
      for (let index = first; index <= last; index += 1) {
        if (index < previousFirst || index > previousLast) entered.push(index);
      }
      previousFirst = first;
      previousLast = last;
      if (!entered.length) return;
      chart.dispatchAction({ type: "downplay", seriesIndex: 0 });
      chart.dispatchAction({ type: "highlight", seriesIndex: 0, dataIndex: entered });
      clearTimeout(clearTimer);
      clearTimer = setTimeout(() => {
        if (!chart.isDisposed()) chart.dispatchAction({ type: "downplay", seriesIndex: 0 });
      }, 450);
    });
  });
}

function renderHoldingClassificationCharts(prefix, rows, classifications, tableSelector) {
  const container = $(`#${prefix}-position-charts`);
  if (!container) return;
  const ids = HOLDING_CHARTS.map((config) => `${prefix}-holding-${config.suffix}`);
  if (activeHoldingSelection && activeHoldingSelection.prefix === prefix) {
    activeHoldingSelection = null;
  }
  ids.forEach(disposeChart);
  if (!rows || rows.length === 0 || !classifications || Object.keys(classifications).length === 0) {
    container.innerHTML = '<div class="empty">暂无持仓分类数据</div>';
    return;
  }
  container.innerHTML = ids.map((id, index) => {
    const wide = HOLDING_CHARTS[index].wide ? " holding-classification-chart-wide" : "";
    return `<div id="${id}" class="holding-classification-chart${wide}"></div>`;
  }).join("");
  const totalMarketValue = latestHoldingRows(rows)
    .reduce((total, row) => total + holdingChartValue(row), 0);
  HOLDING_CHARTS.forEach((config, index) => {
    const chart = getChart(ids[index]);
    const parts = holdingParts(
      rows,
      classifications,
      config.field,
      config.minPercentage,
      config.type === "bar",
      totalMarketValue,
    );
    if (!parts.length) {
      chart.setOption({
        backgroundColor: "transparent",
        title: { text: config.title, left: "center", textStyle: { color: "#d7dce6", fontSize: 14 } },
        graphic: { type: "text", left: "center", top: "middle", style: { text: "暂无数据", fill: "#8a94a8" } },
      }, true);
      return;
    }
    if (config.type === "pie") {
      chart.setOption({
        backgroundColor: "transparent",
        title: { text: config.title, left: "center", textStyle: { color: "#d7dce6", fontSize: 14 } },
        tooltip: {
          trigger: "item",
          formatter: (p) => `${p.name}<br>市值 ${holdingValueLabel(p.value)}（${p.percent}%）<br>${p.data.codes.length} 只持仓`,
        },
        legend: { type: "scroll", bottom: 0, textStyle: { color: "#8a94a8" } },
        series: [{
          type: "pie", radius: ["35%", "61%"], center: ["50%", "48%"],
          selectedMode: "single", selectedOffset: 9,
          label: { color: "#d7dce6", formatter: "{b}\n{d}%" },
          labelLine: { length: 8, length2: 7 },
          itemStyle: { borderColor: "#171d2b", borderWidth: 2 },
          select: {
            itemStyle: { borderColor: "#ff9800", borderWidth: 4, shadowBlur: 16, shadowColor: "rgba(255, 152, 0, .65)" },
          },
          data: parts,
        }],
      }, true);
    } else {
      const barData = parts.map((part) => ({
        name: part.name,
        value: part.value,
        percentage: totalMarketValue > 0 ? part.value / totalMarketValue : 0,
        codes: part.codes,
      }));
      // Keep one fixed scale for the complete series. Otherwise ECharts rescales
      // the y-axis to each dataZoom window and bars appear to change height while
      // the user pans horizontally.
      const fixedYAxisMax = Math.max(...barData.map((item) => item.value)) * 1.15;
      const visibleBarCount = 30;
      const dataZoom = parts.length > visibleBarCount ? [
        {
          type: "inside", xAxisIndex: 0, startValue: 0, endValue: visibleBarCount - 1,
          zoomLock: true, zoomOnMouseWheel: false, moveOnMouseWheel: false, moveOnMouseMove: true,
        },
        {
          type: "slider", xAxisIndex: 0, startValue: 0, endValue: visibleBarCount - 1,
          zoomLock: true, height: 18, bottom: 8,
          borderColor: "#2a3346", fillerColor: "rgba(76, 141, 255, .22)",
          handleStyle: { color: "#4c8dff", borderColor: "#77a8ff" },
          textStyle: { color: "#8a94a8" },
        },
      ] : [];
      chart.setOption({
        backgroundColor: "transparent",
        title: { text: config.title, left: "center", textStyle: { color: "#d7dce6", fontSize: 14 } },
        tooltip: {
          trigger: "item",
          formatter: (p) => `${p.name}<br>市值 ${holdingValueLabel(p.value)}`
            + `<br>持仓市值占比 ${(p.data.percentage * 100).toFixed(1)}%`
            + `<br>${p.data.codes.length} 只持仓`,
        },
        grid: { left: 58, right: 18, top: 62, bottom: dataZoom.length ? 105 : 78 },
        dataZoom,
        xAxis: {
          type: "category", data: parts.map((part) => part.name),
          axisLabel: {
            color: "#8a94a8", interval: 0, rotate: 32,
            formatter: (value) => value.length > 8 ? `${value.slice(0, 8)}…` : value,
          },
        },
        yAxis: {
          type: "value", min: 0, max: fixedYAxisMax,
          axisLabel: { color: "#8a94a8", formatter: holdingValueLabel },
          splitLine: { lineStyle: { color: "#2a3346" } },
        },
        series: [{
          type: "bar", barMaxWidth: 34, selectedMode: "single",
          itemStyle: { color: "#4c8dff", borderRadius: [3, 3, 0, 0] },
          emphasis: {
            itemStyle: { color: "#f5c451", shadowBlur: 12, shadowColor: "rgba(245, 196, 81, .55)" },
          },
          select: {
            itemStyle: { color: "#ff9800", shadowBlur: 16, shadowColor: "rgba(255, 152, 0, .65)" },
          },
          label: {
            show: true, position: "top", color: "#d7dce6", fontSize: 11,
            formatter: (p) => `${(p.data.percentage * 100).toFixed(1)}%`,
          },
          data: barData,
        }],
      }, true);
      if (dataZoom.length) {
        bindHoldingChartEntryFlash(chart, parts.length, visibleBarCount);
        bindHoldingChartTrackpad(chart, parts.length, visibleBarCount);
      }
    }
    bindHoldingChartClick(chart, tableSelector, prefix);
  });
}

function baseLineOption(title) {
  return {
    backgroundColor: "transparent",
    title: { text: title, textStyle: { color: "#d7dce6", fontSize: 14 } },
    tooltip: { trigger: "axis" },
    legend: { textStyle: { color: "#8a94a8" }, top: 26 },
    grid: { left: 66, right: 30, top: 70, bottom: 60 },
    xAxis: { type: "category", axisLabel: { color: "#8a94a8" } },
    yAxis: { type: "value", axisLabel: { color: "#8a94a8" }, splitLine: { lineStyle: { color: "#2a3346" } } },
    dataZoom: [{ type: "inside", zoomOnMouseWheel: CHART_WHEEL_ZOOM }, { type: "slider", height: 18, bottom: 12 }],
    series: [],
  };
}

// ---------------------------------------------------------------------------
// Time-series tab
// ---------------------------------------------------------------------------
const ASSET_METRICS = [
  "total_asset", "market_value", "cash", "available_cash", "frozen_cash",
  "nt_equity", "nt_unrealized_pnl", "nt_realized_pnl",
];
const RETURN_METRICS = [
  "strat_daily_rate", "csi2000_daily_rate", "excess_daily_rate",
  "week_cum_strat_rate", "week_cum_csi2000_rate", "week_cum_excess_rate",
  "daily_volatility", "annual_volatility", "daily_sharpe", "annual_sharpe",
  "return_amount", "week_cum_return_amount", "before_market_value", "after_market_value",
  "buy_slippage_bps", "sell_slippage_bps", "total_slippage_bps",
];
const metricList = (dataset) =>
  dataset === "returns" ? RETURN_METRICS
  : dataset === "sigqual" ? SIGQUAL_METRICS
  : ASSET_METRICS;
// Single-select picker, used by the 对比 series builder.
function fillMetricSelect(sel, dataset) {
  sel.innerHTML = metricList(dataset).map((m) => `<option>${m}</option>`).join("");
}

// ---- 指标 multi-select (checkbox dropdown) ----
// Several metrics on one chart is the normal case here (strategy vs benchmark vs
// excess rate, or equity against its pnl components), so the 随时间 picker is a
// checkbox panel rather than a single <select>.
function renderMetricPanel(metrics) {
  $("#series-metric-panel").innerHTML =
    `<div class="ms-list">${metrics.map((m) =>
      `<label class="ms-opt"><input type="checkbox" value="${m}" /><span>${m}</span></label>`).join("")}</div>
     <div class="ms-actions">
       <button type="button" data-act="all">全选</button>
       <button type="button" data-act="none">清空</button>
     </div>`;
}
function selectedMetrics() {
  return $$("#series-metric-panel input:checked").map((i) => i.value);
}
function updateMetricLabel() {
  const sel = selectedMetrics();
  $("#series-metric-toggle").textContent =
    sel.length === 0 ? "选择指标" : sel.length === 1 ? sel[0] : `${sel.length} 个指标`;
}
function setAllMetrics(checked) {
  $$("#series-metric-panel input").forEach((i) => { i.checked = checked; });
  updateMetricLabel();
}
// Each dataset has its own column set, so switching resets the list + selection.
function resetMetricSelection(metrics) {
  renderMetricPanel(metrics);
  const first = $("#series-metric-panel input");
  if (first) first.checked = true;
  updateMetricLabel();
}
// Selecting/deselecting an indicator (or switching 数据类型, which resets the list)
// redraws right away — 绘制 stays only as an explicit re-fetch.
$("#series-dataset").addEventListener("change", (e) => {
  resetMetricSelection(metricList(e.target.value));
  plotSeries(true);
});
$("#series-metric-toggle").addEventListener("click", (e) => {
  e.stopPropagation();
  $("#series-metric-ms").classList.toggle("open");
});
$("#series-metric-panel").addEventListener("click", (e) => {
  const act = e.target.dataset.act;
  if (act) { e.preventDefault(); setAllMetrics(act === "all"); plotSeries(true); }
});
$("#series-metric-panel").addEventListener("change", (e) => {
  updateMetricLabel();
  if (e.target.type === "checkbox") plotSeries(true);
});
document.addEventListener("click", (e) => {
  const owner = e.target.closest && e.target.closest("#series-metric-ms");
  if (!owner) $("#series-metric-ms").classList.remove("open");
});

// Rate columns (~0.0x) and magnitude columns (~1e6) cannot share one linear axis
// without one of them going flat, so when both kinds are selected the rates move
// to a right-hand % axis. Returns metric -> yAxisIndex.
function applyMetricAxes(opt, metrics) {
  const pctFmt = (v) => (v * 100).toFixed(1) + "%";
  const hasRate = metrics.some((m) => RATE_COLS.has(m));
  const hasMag = metrics.some((m) => !RATE_COLS.has(m));
  if (!hasRate || !hasMag) {
    if (hasRate) opt.yAxis.axisLabel.formatter = pctFmt;
    return () => 0;
  }
  opt.grid.right = 78;  // room for the right-hand axis labels
  opt.yAxis = [
    { type: "value", axisLabel: { color: "#8a94a8" }, splitLine: { lineStyle: { color: "#2a3346" } } },
    { type: "value", position: "right", axisLabel: { color: "#8a94a8", formatter: pctFmt }, splitLine: { show: false } },
  ];
  return (m) => (RATE_COLS.has(m) ? 1 : 0);
}
const tipNum = (v) => (v === null || v === undefined ? "-"
  : Number(v).toLocaleString(undefined, { maximumFractionDigits: 4 }));
const tipPct = (v) => (v === null || v === undefined ? "-" : (v * 100).toFixed(4) + "%");

async function fetchSeriesData(dataset, base, start, end) {
  if (dataset === "returns") return (await api("/api/returns", { ...base, start, end })).rows;
  // Signal quality: chart uses the default 3-day forward window (the report tab lets
  // you switch it). Rows are keyed on trade_date, same as the other datasets.
  if (dataset === "sigqual") return (await api("/api/signal_quality", { ...base, start, end, holding_days: 3 })).rows;
  return (await api("/api/asset", { ...base, start, end, snapshot_type: "after_trading" })).rows;
}

// Default window: end = today, start = one month ago (only when blank).
function defaultSeriesRange() {
  if (!$("#series-end").value) $("#series-end").value = todayISO();
  if (!$("#series-start").value) $("#series-start").value = monthsBefore(null, 1);
}

// auto=true is the change-driven path: a half-filled form is skipped quietly
// instead of toasting on every pick. Draw requests are sequenced because several
// can be in flight once a control redraws on change — only the newest may paint.
let seriesDraw = 0;
async function plotSeries(auto = false) {
  const draw = ++seriesDraw;
  const dataset = $("#series-dataset").value;
  const metrics = selectedMetrics();
  const start = $("#series-start").value, end = $("#series-end").value;
  if (!start || !end) { if (!auto) toast("请选择起止日期"); return; }
  if (!metrics.length) { if (!auto) toast("请至少选择一个指标"); return; }
  try {
    const rows = await fetchSeriesData(dataset, accountParams(), start, end);
    if (draw !== seriesDraw) return;
    const opt = baseLineOption(`${accountLabel(state.account)} · ${metrics.join(" / ")}`);
    opt.xAxis.data = rows.map((r) => r.trade_date);
    const axisFor = applyMetricAxes(opt, metrics);
    if (metrics.length > 1) {
      // Scrollable single-row legend keeps the header from crowding the plot.
      opt.legend = { type: "scroll", top: 28, left: 10, right: 10, textStyle: { color: "#8a94a8" } };
    }
    opt.series = metrics.map((m) => ({
      name: m, type: "line", showSymbol: false, connectNulls: true,
      yAxisIndex: axisFor(m),
      tooltip: { valueFormatter: RATE_COLS.has(m) ? tipPct : tipNum },
      data: rows.map((r) => r[m]),
    }));
    getChart("series-chart").setOption(opt, true);
  } catch (e) { if (draw === seriesDraw) toast(e.message); }
}
$("#series-plot").addEventListener("click", () => plotSeries());
["#series-start", "#series-end"].forEach((sel) => {
  $(sel).addEventListener("change", () => plotSeries(true));
});

// ---------------------------------------------------------------------------
// Comparison tab
// ---------------------------------------------------------------------------
let cmpSeries = []; // [{source, account_id, trader_id, dataset, metric, label}]
let activePreset = null; // name of the currently-selected saved comparison

function populateCompareSelectors() {
  const srcSel = $(".cmp-source");
  srcSel.innerHTML = $("#sel-source").innerHTML;
  refreshCompareAccounts();
  srcSel.onchange = refreshCompareAccounts;
  $(".cmp-dataset").onchange = () => fillMetricSelect($(".cmp-metric"), $(".cmp-dataset").value);
  fillMetricSelect($(".cmp-metric"), $(".cmp-dataset").value);
  // Default window: end = today, start = one month ago (only when blank).
  if (!$("#cmp-end").value) $("#cmp-end").value = iso(new Date());
  if (!$("#cmp-start").value) $("#cmp-start").value = monthsBefore(null, 1);
  loadSavedPresets();
}
// Changing either date re-draws immediately if there are series to plot.
["#cmp-start", "#cmp-end"].forEach((sel) => {
  $(sel).addEventListener("change", () => { if (cmpSeries.length) plotCompare(); });
});
async function refreshCompareAccounts() {
  const src = $(".cmp-source").value;
  try {
    const { accounts } = await api("/api/accounts", { source: src });
    $(".cmp-account").innerHTML = accounts
      .map((a) => `<option value="${a.account_id}|${a.trader_id}">${a.account_id} / ${a.trader_id}</option>`).join("");
  } catch (e) { toast(e.message); }
}
$(".cmp-add").addEventListener("click", () => {
  const source = $(".cmp-source").value;
  const [account_id, trader_id] = $(".cmp-account").value.split("|");
  const dataset = $(".cmp-dataset").value;
  const metric = $(".cmp-metric").value;
  cmpSeries.push({ source, account_id, trader_id, dataset, metric,
    label: `${source}·${account_id}/${trader_id}·${metric}` });
  activePreset = null; // manual edit deselects any saved comparison
  highlightSavedPreset();
  renderCmpList();
});
function renderCmpList() {
  $("#cmp-list").innerHTML = cmpSeries
    .map((s, i) => `<li><span>${s.label}</span><button data-i="${i}">✕</button></li>`).join("");
  $("#cmp-list").querySelectorAll("button").forEach((b) => {
    b.onclick = () => {
      cmpSeries.splice(Number(b.dataset.i), 1);
      activePreset = null; highlightSavedPreset();
      renderCmpList();
    };
  });
}
async function plotCompare() {
  const start = $("#cmp-start").value, end = $("#cmp-end").value;
  if (!start || !end) { toast("请选择起止日期"); return; }
  if (cmpSeries.length === 0) { toast("请先添加序列"); return; }
  try {
    const results = await Promise.all(cmpSeries.map((s) =>
      fetchSeriesData(s.dataset, { source: s.source, account: s.account_id, trader: s.trader_id }, start, end)
        .then((rows) => ({ s, rows }))));
    const dateSet = new Set();
    results.forEach(({ rows }) => rows.forEach((r) => dateSet.add(r.trade_date)));
    const dates = Array.from(dateSet).sort();
    const anyRate = cmpSeries.some((s) => RATE_COLS.has(s.metric));
    const opt = baseLineOption("对比");
    opt.xAxis.data = dates;
    if (anyRate) opt.yAxis.axisLabel.formatter = (v) => (v * 100).toFixed(1) + "%";
    // Wrapping, scrollable legend so long series names never overlap.
    opt.legend = {
      type: "scroll", top: 30, left: 10, right: 10,
      textStyle: { color: "#8a94a8" },
    };
    // Give the legend room to spill onto multiple rows before the plot starts.
    const legendRows = Math.min(4, Math.ceil(cmpSeries.length / 2));
    opt.grid.top = 40 + legendRows * 20;
    // Tooltip values keep 4 decimals (rates shown as %).
    opt.tooltip.valueFormatter = (v) => {
      if (v === null || v === undefined) return "-";
      return anyRate ? (v * 100).toFixed(4) + "%" : Number(v).toFixed(4);
    };
    opt.series = results.map(({ s, rows }) => {
      const map = new Map(rows.map((r) => [r.trade_date, r[s.metric]]));
      return { name: s.label, type: "line", showSymbol: false, connectNulls: true,
        data: dates.map((d) => (map.has(d) ? map.get(d) : null)) };
    });
    getChart("cmp-chart").setOption(opt, true);
  } catch (e) { toast(e.message); }
}
$("#cmp-plot").addEventListener("click", plotCompare);

// ---- saved presets (server-persisted) ----
$("#cmp-save").addEventListener("click", async () => {
  const name = $("#cmp-name").value.trim();
  if (!name) { toast("请输入对比名称"); return; }
  if (cmpSeries.length === 0) { toast("当前没有序列"); return; }
  try {
    await api("/api/compare_presets", {}, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name, series: cmpSeries }),
    });
    activePreset = name; // the just-saved comparison is now the active one
    $("#cmp-name").value = "";
    toast("已保存");
    loadSavedPresets();
  } catch (e) { toast(e.message); }
});
function highlightSavedPreset() {
  $("#cmp-saved").querySelectorAll("li[data-name]").forEach((li) => {
    const name = decodeURIComponent(li.dataset.name);
    li.classList.toggle("active", name === activePreset);
  });
}
async function loadSavedPresets() {
  try {
    const { presets } = await api("/api/compare_presets");
    $("#cmp-saved").innerHTML = presets.length
      ? presets.map((p) => `<li data-name="${encodeURIComponent(p.name)}"><span class="name">${p.name}</span><button class="del">✕</button></li>`).join("")
      : '<li class="empty">暂无</li>';
    $("#cmp-saved").querySelectorAll("li[data-name]").forEach((li) => {
      const name = decodeURIComponent(li.dataset.name);
      const preset = presets.find((p) => p.name === name);
      li.querySelector(".name").onclick = () => {
        cmpSeries = preset.series.slice();
        activePreset = name; highlightSavedPreset();
        renderCmpList(); plotCompare();
      };
      li.querySelector(".del").onclick = async (ev) => {
        ev.stopPropagation();
        try {
          await api("/api/compare_presets", { name }, { method: "DELETE" });
          if (activePreset === name) activePreset = null;
          loadSavedPresets();
        } catch (e) { toast(e.message); }
      };
    });
    highlightSavedPreset();
  } catch (e) { toast(e.message); }
}

// ---------------------------------------------------------------------------
// Order execution inspector
// ---------------------------------------------------------------------------
const OE_LAYERS = [
  ["minute", "分钟K线", true],
  ["tick", "Tick 最新价", true],
  ["bbo", "最优买卖价", true],
  ["depth", "五档盘口", false],
  ["broker_orders", "券商委托", true],
  ["broker_trades", "券商成交", true],
  ["local_orders", "本地委托状态", false],
  ["local_trades", "本地成交", false],
  ["local_events", "本地生命周期事件", true],
];
let orderExecutionData = null;
let orderExecutionDraw = 0;
let orderExecutionFocus = null;
let removeOrderExecutionCursor = null;
const OE_AXIS_CLOCK = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai", hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit",
});
const OE_TICK_SERIES = "Tick 最新价";
const OE_PRICE_SERIES = [
  { name: OE_TICK_SERIES, key: "price", layer: "tick", color: "#f6c85f", radius: 4 },
  { name: "卖一", key: "ask", layer: "bbo", color: "#ff8a80", radius: 8 },
  { name: "买一", key: "bid", layer: "bbo", color: "#69f0ae", radius: 6 },
];
const OE_MIN_TIME_INTERVAL = 3000;
const OE_TICK_SYMBOL_WINDOW = 60_000;
const OE_ASSESSMENT = {
  rejected_before_execution: "执行前拒绝，不是价格原因",
  partially_or_fully_filled: "已有部分或全部成交",
  incomplete_tick_coverage: "Tick 范围不完整，不能下结论",
  price_never_marketable: "有效期内价格从未可成交",
  marketable_without_fill_review_queue_or_latency: "曾可成交但未成交，检查排队/延迟",
};

function renderOrderExecutionLayerPanel() {
  $("#oe-layer-panel").innerHTML =
    `<div class="ms-list">${OE_LAYERS.map(([id, label, checked]) =>
      `<label class="ms-opt"><input type="checkbox" value="${id}" ${checked ? "checked" : ""}/><span>${label}</span></label>`
    ).join("")}</div>
     <div class="ms-actions">
       <button type="button" data-act="all">全选</button>
       <button type="button" data-act="none">清空</button>
     </div>`;
  updateOrderExecutionLayerLabel();
}
function selectedOrderExecutionLayers() {
  return new Set($$("#oe-layer-panel input:checked").map((input) => input.value));
}
function updateOrderExecutionLayerLabel() {
  const count = selectedOrderExecutionLayers().size;
  $("#oe-layer-toggle").textContent = count ? `${count} 个图层` : "选择图层";
}
function oeTime(value) {
  if (!value) return null;
  let text = String(value).trim().replace(" ", "T");
  text = text.replace(/(\.\d{3})\d+/, "$1");
  if (!/(Z|[+-]\d{2}:?\d{2})$/.test(text)) text += "+08:00";
  const millis = Date.parse(text);
  return Number.isFinite(millis) ? millis : null;
}
function validPrice(value) {
  const price = Number(value);
  return Number.isFinite(price) && price > 0 ? price : null;
}
function relativePriceChange(price, previous) {
  return price !== null && previous != null ? (price - previous) / previous : null;
}
function minuteCloseChanges(bars) {
  const minutes = bars.map((bar) => ({ ts: bar.ts, time: oeTime(bar.ts), close: validPrice(bar.close) }));
  const closes = new Map(minutes.map(({ time, close }) => [time, close]));
  return new Map(minutes.map(({ ts, time, close }) => {
    const change = time === null ? null
      : relativePriceChange(close, closes.get(time - 60_000));
    return [ts, change];
  }));
}
function minuteCandleColor(change) {
  return change > 0 ? "#ef5350" : change < 0 ? "#26a69a" : "#8a94a8";
}
function minuteCloseChangeTooltip(change) {
  const label = "较前一分钟涨跌幅";
  if (change == null) return `${label} —`;
  const cls = change > 0 ? "pos" : change < 0 ? "neg" : "";
  return `${label} <span class="${cls}">${change > 0 ? "+" : ""}${pct(change)}</span>`;
}
function orderExecutionTickPrices(ticks) {
  let previous = null;
  return ticks.flatMap((row) => {
    const time = oeTime(row.ts);
    if (time === null) return [];
    const price = validPrice(row.last);
    const ask = validPrice(row.a1);
    const bid = validPrice(row.b1);
    const tick = {
      time, timestamp: row.ts, price, ask, bid,
      gap: previous ? (time - previous.time) / 1000 : null,
      changes: {
        price: relativePriceChange(price, previous?.price),
        ask: relativePriceChange(ask, previous?.ask),
        bid: relativePriceChange(bid, previous?.bid),
      },
    };
    previous = tick;
    return [tick];
  });
}
function orderExecutionTickIndex(ticks, time) {
  let left = 0, right = ticks.length;
  while (left < right) {
    const mid = Math.floor((left + right) / 2);
    if (ticks[mid].time <= time) left = mid + 1;
    else right = mid;
  }
  return left;
}
function nearestOrderExecutionTick(ticks, time, start, end) {
  const next = orderExecutionTickIndex(ticks, time);
  const before = ticks[next - 1], after = ticks[next];
  const visibleBefore = before && before.time >= start ? before : null;
  const visibleAfter = after && after.time <= end ? after : null;
  if (!visibleBefore || !visibleAfter) return visibleBefore || visibleAfter;
  return time - visibleBefore.time <= visibleAfter.time - time ? visibleBefore : visibleAfter;
}
function bindOrderExecutionCursor(chart, ticks, layout, priceSeries, showTickSymbols) {
  const zr = chart.getZr();
  const cursor = new echarts.graphic.Group({ silent: true, ignore: true });
  const line = new echarts.graphic.Line({ z: 100, style: { stroke: "#a0aec4", lineDash: [4, 3] } });
  cursor.add(line);
  const markers = priceSeries.map(({ name, key, color, radius, layer }) => {
    const shape = new echarts.graphic.Circle({
      z: 101, shape: { r: radius },
      style: layer === "tick" ? { fill: color, stroke: "#131924" } : { fill: "none", stroke: color, lineWidth: 1.5 },
    });
    cursor.add(shape);
    return { name, key, shape };
  });
  const detail = new echarts.graphic.Text({
    z: 102,
    style: {
      fill: "#e3e9f4", backgroundColor: "#202b40", borderRadius: 4,
      padding: [6, 9], font: "12px sans-serif", lineHeight: 18,
    },
  });
  cursor.add(detail);
  zr.add(cursor);

  let selected = {};
  const hide = () => cursor.hide();
  function updateZoom() {
    hide();
    if (!priceSeries.length) return;
    const left = chart.convertFromPixel({ xAxisIndex: 0 }, layout.left);
    const right = chart.convertFromPixel({ xAxisIndex: 0 }, chart.getWidth() - layout.right);
    const show = right - left <= OE_TICK_SYMBOL_WINDOW;
    if (show === showTickSymbols) return;
    showTickSymbols = show;
    chart.setOption({ series: priceSeries.map(({ key }) => ({ id: key, showSymbol: show })) });
  }
  function updateTickVisibility(event) {
    selected = event.selected;
    hide();
  }
  function move(event) {
    const { offsetX: x, offsetY: y } = event;
    const { left, right, top, lowerBottom } = layout;
    const plotRight = chart.getWidth() - right;
    const plotBottom = chart.getHeight() * (1 - lowerBottom / 100);
    if (!(x >= left && x <= plotRight && y >= top && y <= plotBottom)) {
      hide();
      return;
    }
    const timeAt = (pixel) => chart.convertFromPixel({ xAxisIndex: 0 }, pixel);
    const visible = markers.filter(({ name }) => selected[name] !== false);
    const tick = visible.length && nearestOrderExecutionTick(ticks, timeAt(x), timeAt(left), timeAt(plotRight));
    const lineX = tick ? chart.convertToPixel({ xAxisIndex: 0 }, tick.time) : x;
    line.setShape({ x1: lineX, y1: top, x2: lineX, y2: plotBottom });
    for (const { name, key, shape } of markers) {
      if (tick && selected[name] !== false && tick[key] !== null) {
        shape.setShape({ cx: lineX, cy: chart.convertToPixel({ yAxisIndex: 0 }, tick[key]) });
        shape.show();
      } else {
        shape.hide();
      }
    }
    if (tick) {
      const rows = visible.map(({ name, key }) => {
        const change = tick.changes[key];
        const comparison = change === null ? "—" : `${change > 0 ? "+" : ""}${pct(change)}`;
        return `${name}  ${fmt(tick[key]) || "—"}  ·  ${comparison}`;
      });
      const gap = tick.gap === null ? "—" : `${fmt(tick.gap)} 秒`;
      detail.setStyle({ text: [tick.timestamp, `距前一 Tick  ${gap}`, "价格 / 较前一 Tick", ...rows].join("\n") });
      detail.attr({
        x: Math.max(left, Math.min(lineX + 10, plotRight - detail.getBoundingRect().width)),
        y: top + 8,
      });
      detail.show();
    } else {
      detail.hide();
    }
    cursor.show();
  }

  zr.on("mousemove", move);
  zr.on("globalout", hide);
  chart.on("datazoom", updateZoom);
  chart.on("legendselectchanged", updateTickVisibility);
  return () => {
    zr.off("mousemove", move);
    zr.off("globalout", hide);
    chart.off("datazoom", updateZoom);
    chart.off("legendselectchanged", updateTickVisibility);
    zr.remove(cursor);
  };
}
function oeOrderStart(row, local) {
  const fields = local
    ? ["submitted_at", "order_time", "initialized_at", "accepted_at", "write_time"]
    : ["order_time", "write_time"];
  for (const field of fields) {
    const time = oeTime(row[field]);
    if (time !== null) {
      const label = {
        initialized_at: "本地初始化时间", accepted_at: "接受时间", write_time: "记录时间",
      }[field] || "委托时间";
      return { time, timestamp: row[field], label };
    }
  }
  return null;
}
function oeOrderEnd(row, fallback) {
  for (const field of ["rejected_at", "canceled_at", "expired_at", "filled_at", "denied_at"]) {
    const value = oeTime(row[field]);
    if (value !== null) return value;
  }
  return fallback;
}
function oeStatusColor(status) {
  const value = String(status || "").toLowerCase();
  if (value === "filled") return "#26a69a";
  if (value === "partially_filled") return "#f6c85f";
  if (["rejected", "denied", "expired"].includes(value)) return "#ef5350";
  if (value === "canceled") return "#8a94a8";
  return "#8c9eff";
}
function minuteCandleSeries(rows) {
  const candles = rows.filter((row) =>
    oeTime(row.ts) !== null && [row.open, row.close, row.low, row.high].every((value) => Number.isFinite(Number(value))));
  const changes = minuteCloseChanges(rows);
  return {
    name: "分钟K线", type: "custom", silent: false,
    data: candles.map((row) => [oeTime(row.ts), row.open, row.close, row.low, row.high]),
    renderItem(params, api) {
      const timestamp = api.value(0);
      const open = Number(api.value(1)), close = Number(api.value(2));
      const low = Number(api.value(3)), high = Number(api.value(4));
      const x = api.coord([timestamp, open])[0];
      const openY = api.coord([timestamp, open])[1];
      const closeY = api.coord([timestamp, close])[1];
      const lowY = api.coord([timestamp, low])[1];
      const highY = api.coord([timestamp, high])[1];
      const width = Math.max(2, Math.min(9, Math.abs(api.size([60000, 0])[0]) * 0.65));
      const color = minuteCandleColor(changes.get(candles[params.dataIndex].ts));
      return {
        type: "group", children: [
          { type: "line", shape: { x1: x, y1: highY, x2: x, y2: lowY }, style: { stroke: color, lineWidth: 1 } },
          { type: "rect", shape: {
              x: x - width / 2, y: Math.min(openY, closeY), width,
              height: Math.max(1, Math.abs(closeY - openY)),
            }, style: { fill: color, stroke: color } },
        ],
      };
    },
    tooltip: { formatter: ({ dataIndex }) => {
      const bar = candles[dataIndex];
      return `<b>分钟K线</b> · ${escapeHtml(bar.ts)}` +
        `<br>开 ${fmt(bar.open)} · 高 ${fmt(bar.high)} · 低 ${fmt(bar.low)} · 收 ${fmt(bar.close)}` +
        `<br>${minuteCloseChangeTooltip(changes.get(bar.ts))}`;
    } },
  };
}
function orderExecutionQuoteTooltip(ticks, time) {
  const tick = ticks[orderExecutionTickIndex(ticks, time) - 1];
  if (!tick) return "此前无行情 Tick";
  return `行情 ${escapeHtml(tick.timestamp)}<br>买一 ${fmt(tick.bid) || "—"} · 卖一 ${fmt(tick.ask) || "—"} · 最新价 ${fmt(tick.price) || "—"}`;
}
function oeSideLabel(side) {
  return { buy: "买入", sell: "卖出" }[String(side).toLowerCase()] || "—";
}
function orderLineSeries(row, source, rangeEnd, ticks) {
  const local = source === "local";
  const start = oeOrderStart(row, local);
  const price = validPrice(row.limit_price);
  if (!start || price === null) return null;
  const end = Math.max(start.time, local ? oeOrderEnd(row, rangeEnd) : rangeEnd);
  const sourceLabel = local ? "本地" : "券商";
  const color = local ? "#b8a7ff" : "#6fb5ff";
  const label = `${sourceLabel}委托 ${row.client_order_id}`;
  return {
    name: label, type: "custom", clip: true, z: 4,
    itemStyle: { color },
    encode: { x: [0, 1], y: 2 },
    data: [[start.time, end, price]],
    renderItem({ coordSys }, api) {
      const [startX, y] = api.coord([api.value(0), api.value(2)]);
      const [endX] = api.coord([api.value(1), api.value(2)]);
      const right = coordSys.x + coordSys.width;
      if (startX > right || endX < coordSys.x) return;
      const children = [{
        type: "line", shape: { x1: Math.max(startX, coordSys.x), y1: y, x2: Math.min(endX, right), y2: y },
        style: { stroke: color, lineWidth: 2, lineDash: local ? [5, 3] : null },
      }];
      if (startX >= coordSys.x && startX <= right) {
        children.push({
          type: "rect", shape: { x: startX - 4, y: y - 4, width: 8, height: 8 },
          style: { fill: local ? "#131924" : color, stroke: color, lineWidth: 1 },
        });
      }
      return { type: "group", children };
    },
    emphasis: { focus: "series" },
    tooltip: { formatter: () => [
      `<b>${escapeHtml(label)}</b>`,
      `${start.label} ${escapeHtml(start.timestamp)}`,
      `${oeSideLabel(row.side)} ${fmt(row.quantity)} 股 · 委托价 ${fmt(price)}`,
      orderExecutionQuoteTooltip(ticks, start.time),
    ].join("<br>") },
  };
}
function tradeSeries(rows, source, ticks) {
  const broker = source === "broker";
  const label = broker ? "券商成交" : "本地成交";
  const fills = new Map();
  for (const row of rows) {
    const time = oeTime(row.trade_time || row.write_time);
    const price = validPrice(row.price);
    if (time === null || price === null) continue;
    const key = `${time}/${price}`;
    if (!fills.has(key)) fills.set(key, { value: [time, price], trades: [] });
    fills.get(key).trades.push(row);
  }
  return {
    name: label, type: "scatter", z: 5, symbol: "diamond", symbolSize: broker ? 13 : 10,
    data: Array.from(fills.values(), ({ value, trades }) => {
      const sides = new Set(trades.map((row) => oeSideLabel(row.side)));
      const color = sides.size === 1 && sides.has("买入") ? "#ef5350"
        : sides.size === 1 && sides.has("卖出") ? "#26a69a" : "#b8a7ff";
      return {
        value, trades,
        itemStyle: { color: broker ? color : "transparent", borderColor: broker ? "#fff" : color, borderWidth: 1.5 },
        label: trades.length > 1 ? { show: true, position: "top", formatter: String(trades.length) } : undefined,
      };
    }),
    tooltip: { formatter: ({ data: { value: [time, price], trades } }) => [
      `<b>${label}</b> · 成交价 ${fmt(price)}`,
      ...trades.map((row) => [
        `${row.trade_time ? "成交时间" : "记录时间"} ${escapeHtml(row.trade_time || row.write_time)}`,
        `${oeSideLabel(row.side)} ${fmt(row.quantity)} 股`,
        row.trade_id && `成交 ${escapeHtml(row.trade_id)}`,
        row.client_order_id && `订单 ${escapeHtml(row.client_order_id)}`,
      ].filter(Boolean).join(" · ")),
      orderExecutionQuoteTooltip(ticks, time),
    ].join("<br>") },
  };
}
function renderOrderExecution(payload) {
  const layers = selectedOrderExecutionLayers();
  const minutes = payload.market.minutes || [], ticks = payload.market.ticks || [];
  const decisions = payload.local.decisions || [];
  const decisionLane = (row) => row.client_order_id || row.trigger_client_order_id ||
    `未生成订单 · ${row.instrument_id || row.stock_code || "策略决策"}`;
  const rangeStart = oeTime(payload.range.start);
  const rangeEnd = oeTime(payload.range.end);
  const clientIds = Array.from(new Set([
    ...payload.broker.orders.map((row) => row.client_order_id),
    ...payload.local.orders.map((row) => row.client_order_id),
    ...payload.local.events.map((row) => row.client_order_id),
    ...decisions.map(decisionLane),
  ])).filter(Boolean);
  const series = [];
  if (layers.has("minute")) series.push(minuteCandleSeries(minutes));
  const tickPrices = orderExecutionTickPrices(ticks);
  const priceSeries = OE_PRICE_SERIES.filter(({ layer }) => layers.has(layer));
  const showTickSymbols = rangeEnd - rangeStart <= OE_TICK_SYMBOL_WINDOW;
  for (const { name, key, color, layer } of priceSeries) {
    series.push({
      id: key, name, type: "line", showSymbol: showTickSymbols, symbol: "circle", symbolSize: 4,
      data: tickPrices.map((tick) => [tick.time, tick[key]]),
      itemStyle: { color },
      lineStyle: { color, width: 1, opacity: layer === "tick" ? 1 : 0.75 },
    });
  }
  if (layers.has("depth")) {
    for (let level = 2; level <= 5; level += 1) {
      series.push({ name: `卖${level}`, type: "line", showSymbol: false, sampling: "lttb",
        data: ticks.map((row) => [oeTime(row.ts), row[`a${level}`]]),
        lineStyle: { color: "#ff8a80", width: 1, opacity: 0.25 } });
      series.push({ name: `买${level}`, type: "line", showSymbol: false, sampling: "lttb",
        data: ticks.map((row) => [oeTime(row.ts), row[`b${level}`]]),
        lineStyle: { color: "#69f0ae", width: 1, opacity: 0.25 } });
    }
  }
  if (layers.has("broker_orders")) {
    payload.broker.orders.forEach((row) => { const item = orderLineSeries(row, "broker", rangeEnd, tickPrices); if (item) series.push(item); });
  }
  if (layers.has("local_orders")) {
    payload.local.orders.forEach((row) => { const item = orderLineSeries(row, "local", rangeEnd, tickPrices); if (item) series.push(item); });
  }
  if (layers.has("broker_trades")) series.push(tradeSeries(payload.broker.trades, "broker", tickPrices));
  if (layers.has("local_trades")) series.push(tradeSeries(payload.local.trades, "local", tickPrices));
  if (layers.has("local_events")) {
    series.push({
      name: "本地生命周期事件", type: "scatter", xAxisIndex: 1, yAxisIndex: 1,
      symbolSize: 10,
      data: payload.local.events.map((row) => ({
        value: [oeTime(row.local_received_time || row.local_event_time), row.client_order_id],
        meta: row,
        itemStyle: { color: oeStatusColor(row.status) },
      })).filter((item) => item.value[0] !== null),
      tooltip: { formatter: (p) => {
        const row = p.data.meta;
        return `<b>${escapeHtml(row.event_type)}</b><br>${escapeHtml(row.client_order_id)} · ${escapeHtml(row.status)}<br>` +
          `券商时间 ${escapeHtml(row.broker_event_time || "-")} (${escapeHtml(row.broker_time_kind)})<br>` +
          `本地事件 ${escapeHtml(row.local_event_time || "-")}<br>本地接收 ${escapeHtml(row.local_received_time || "-")}`;
      } },
    });
    series.push({
      name: "策略决策", type: "scatter", xAxisIndex: 1, yAxisIndex: 1,
      symbol: "diamond", symbolSize: 11,
      data: decisions.map((row) => ({
        value: [oeTime(row.decision_time), decisionLane(row)],
        meta: row,
        itemStyle: { color: row.decision_status === "failed" ? "#ef5350" : "#f6c85f" },
      })).filter((item) => item.value[0] !== null),
      tooltip: { formatter: (p) => {
        const row = p.data.meta;
        return `<b>${escapeHtml(row.decision_type)}</b><br>` +
          `${escapeHtml(row.client_order_id || "未生成订单")} · ${escapeHtml(row.decision_status)}<br>` +
          `原因 ${escapeHtml(row.reason_code)}<br>` +
          `触发订单 ${escapeHtml(row.trigger_client_order_id || "-")}<br>` +
          `链 ${escapeHtml(row.order_chain_id || "-")}`;
      } },
    });
  }
  const title = `${payload.stock_code}${payload.stock_name ? " " + payload.stock_name : ""} · ${payload.trade_date}`;
  const layout = { left: 180, right: 30, top: 78, lowerBottom: 11 };
  const timeAxis = {
    // A value axis over epoch millis lets ECharts honor the exact 3-second minimum.
    type: "value", min: rangeStart, max: rangeEnd, minInterval: OE_MIN_TIME_INTERVAL, splitNumber: 12,
    axisLabel: { color: "#8a94a8", hideOverlap: true, formatter: (value) => OE_AXIS_CLOCK.format(value) },
    splitLine: { show: false },
  };
  const zoom = {
    xAxisIndex: [0, 1], filterMode: "weakFilter",
    minValueSpan: Math.min(OE_MIN_TIME_INTERVAL, rangeEnd - rangeStart),
  };
  const option = {
    animation: false,
    backgroundColor: "transparent",
    title: { text: title, left: 10, textStyle: { color: "#d7dce6", fontSize: 14 } },
    tooltip: { trigger: "item", confine: true },
    legend: { type: "scroll", top: 28, left: 10, right: 10, textStyle: { color: "#8a94a8" } },
    grid: [
      { left: layout.left, right: layout.right, top: layout.top, height: "58%" },
      { left: layout.left, right: layout.right, top: "75%", bottom: `${layout.lowerBottom}%` },
    ],
    xAxis: [{ ...timeAxis }, { ...timeAxis, gridIndex: 1 }],
    yAxis: [
      { type: "value", scale: true, axisLabel: { color: "#8a94a8" }, splitLine: { lineStyle: { color: "#2a3346" } } },
      { type: "category", gridIndex: 1, data: clientIds, axisLabel: { color: "#8a94a8", width: 150, overflow: "truncate" } },
    ],
    dataZoom: [
      { ...zoom, type: "inside", zoomOnMouseWheel: CHART_WHEEL_ZOOM },
      { ...zoom, type: "slider", height: 18, bottom: 8, labelFormatter: (value) => OE_AXIS_CLOCK.format(value) },
    ],
    series,
  };
  const chart = getChart("orderexec-chart");
  removeOrderExecutionCursor?.();
  chart.setOption(option, true);
  removeOrderExecutionCursor = bindOrderExecutionCursor(chart, tickPrices, layout, priceSeries, showTickSymbols);

  const coverage = payload.coverage;
  $("#orderexec-coverage").textContent = coverage.ticks_truncated
    ? `Tick 数据已达到 ${coverage.tick_limit.toLocaleString()} 条上限；诊断不完整，请缩短时间范围。`
    : `米筐原始 Tick ${coverage.returned_ticks.toLocaleString()} 条 · 悬停查看相邻 Tick 的实际间隔`;
  const diagnostics = payload.diagnostics.map((row) => ({
    ...row,
    assessment: OE_ASSESSMENT[row.assessment] || row.assessment,
    discrepancies: (row.discrepancies || []).join(", "),
  }));
  const tableOptions = { defaultSort: {}, csvDate: payload.trade_date };
  renderTable("#orderexec-diagnostics", diagnostics, tableOptions);
  renderTable("#orderexec-events", [
    ...decisions.map((row) => ({ record_type: "decision", ...row })),
    ...payload.local.events.map((row) => ({ record_type: "lifecycle_event", ...row })),
  ], tableOptions);
  renderTable("#orderexec-broker", [
    ...payload.broker.orders.map((row) => ({ record_type: "order", ...row })),
    ...payload.broker.trades.map((row) => ({ record_type: "trade", ...row })),
  ], tableOptions);
  renderTable("#orderexec-local", [
    ...payload.local.orders.map((row) => ({ record_type: "order", ...row })),
    ...payload.local.trades.map((row) => ({ record_type: "trade", ...row })),
  ], tableOptions);
}

function setOrderExecutionFocus(row) {
  orderExecutionFocus = row ? { row, scope: JSON.stringify(accountParams()) } : null;
  $("#oe-focus").hidden = !row;
  if (!row) {
    $("#oe-focus-label").textContent = "";
    return;
  }
  const time = row.decision_time ? `决策 ${row.decision_time}`
    : row.initialized_at ? `本地初始化 ${row.initialized_at.slice(11)}`
      : row.order_time ? `券商委托 ${row.order_time.slice(11)}` : "";
  $("#oe-focus-label").textContent = [
    `订单 ${row.client_order_id}`, row.venue_order_id && `券商订单 ${row.venue_order_id}`, time,
  ].filter(Boolean).join(" · ");
}

function clearOrderExecutionResults() {
  orderExecutionData = null;
  removeOrderExecutionCursor?.();
  removeOrderExecutionCursor = null;
  charts["orderexec-chart"]?.clear();
  for (const id of ["coverage", "diagnostics", "events", "broker", "local"]) {
    $(`#orderexec-${id}`).replaceChildren();
  }
}

async function plotOrderExecution() {
  const draw = ++orderExecutionDraw;
  if (!state.account) return;
  const account = accountParams();
  const scope = JSON.stringify(account);
  const stockCode = $("#oe-code").value.trim().toUpperCase();
  const tradeDate = $("#oe-date").value;
  const focused = orderExecutionFocus?.row;
  if (focused && (orderExecutionFocus.scope !== scope
      || focused.stock_code !== stockCode || focused.trade_date !== tradeDate)) {
    setOrderExecutionFocus(null);
    clearOrderExecutionResults();
  }
  if (!stockCode || !tradeDate) { toast("请填写股票代码和交易日"); return; }
  const startTime = $("#oe-start").value;
  const endTime = $("#oe-end").value;
  try {
    const payload = await api("/api/order-execution", {
      ...account, stock_code: stockCode, trade_date: tradeDate,
      client_order_id: orderExecutionFocus?.row.client_order_id,
      venue_order_id: orderExecutionFocus?.row.venue_order_id,
      start: startTime ? `${tradeDate}T${startTime}+08:00` : undefined,
      end: endTime ? `${tradeDate}T${endTime}+08:00` : undefined,
    });
    if (draw !== orderExecutionDraw || !state.account || scope !== JSON.stringify(accountParams())) return;
    orderExecutionData = payload;
    renderOrderExecution(payload);
  } catch (e) { if (draw === orderExecutionDraw) toast(e.message); }
}
renderOrderExecutionLayerPanel();
$("#oe-date").value = todayISO();
$("#oe-layer-toggle").addEventListener("click", (event) => {
  event.stopPropagation(); $("#oe-layer-ms").classList.toggle("open");
});
$("#oe-layer-panel").addEventListener("click", (event) => {
  const act = event.target.dataset.act;
  if (!act) return;
  event.preventDefault();
  $$("#oe-layer-panel input").forEach((input) => { input.checked = act === "all"; });
  updateOrderExecutionLayerLabel();
  if (orderExecutionData) renderOrderExecution(orderExecutionData);
});
$("#oe-layer-panel").addEventListener("change", () => {
  updateOrderExecutionLayerLabel();
  if (orderExecutionData) renderOrderExecution(orderExecutionData);
});
document.addEventListener("click", (event) => {
  const owner = event.target.closest && event.target.closest("#oe-layer-ms");
  if (!owner) $("#oe-layer-ms").classList.remove("open");
});
$("#oe-plot").addEventListener("click", plotOrderExecution);
$("#oe-clear-focus").addEventListener("click", () => {
  setOrderExecutionFocus(null);
  clearOrderExecutionResults();
  plotOrderExecution();
});

// ---------------------------------------------------------------------------
// Stock detail and shared chart loading
// ---------------------------------------------------------------------------
const stockDetailTab = $("#tab-stock");
const stockChartDraws = new Map();

function stockChartCode(view) {
  return view.startsWith("stock-") ? stockDetailTab.dataset.code : $(`#${view}-code`).value.trim();
}

function isStockChartVisible(view) {
  return $(`#${view}-chart`).closest(".tab-panel").classList.contains("active");
}

function beginStockChartDraw(view, accountScoped = false) {
  const draw = Symbol();
  const { source, account } = state;
  stockChartDraws.set(view, draw);
  return () => stockChartDraws.get(view) === draw && isStockChartVisible(view) &&
    (!accountScoped || (state.source === source && state.account === account));
}

function stockDetailStartDate(day, months) {
  const date = new Date(`${day}T00:00:00Z`);
  const dayOfMonth = date.getUTCDate();
  date.setUTCDate(1);
  date.setUTCMonth(date.getUTCMonth() - months);
  const lastDay = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate();
  date.setUTCDate(Math.min(dayOfMonth, lastDay));
  return iso(date);
}

function loadStockCharts() {
  plotKline(true, "stock-kline");
  plotRealtimeMinute(true, "stock-minute");
  plotRline(true, "stock-rline");
}

function showStockDetail(code, day, name) {
  stockDetailTab.dataset.code = code;
  $("#stock-title").textContent = name && name !== code ? `${name} · ${code}` : code;
  $("#stock-kline-start").value = stockDetailStartDate(day, 6);
  $("#stock-kline-end").value = day;
  $("#stock-minute-date").value = day;
  $("#stock-rline-start").value = stockDetailStartDate(day, 1);
  $("#stock-rline-end").value = day;
  $$(".nav-group").forEach((group) => group.classList.remove("open"));
  $$(".nav-item.active, .tab-panel.active").forEach((active) => active.classList.remove("active"));
  stockDetailTab.classList.add("active");
  updateBackButtons();
  saveActiveNav({ tab: "stock", code, day, name });
}

document.addEventListener("click", (event) => {
  const link = event.target.closest?.("a.stock-name-link");
  if (!link) return;
  event.preventDefault();
  captureJumpOrigin(link);
  const { code, stockDate } = link.dataset;
  showStockDetail(code, stockDate || shanghaiTodayISO(), link.textContent.trim());
  window.scrollTo(0, 0);
  $("#stock-title").focus({ preventScroll: true });
  loadStockCharts();
});

// ---------------------------------------------------------------------------
// Daily K-line
// ---------------------------------------------------------------------------
const iso = (d) => d.toISOString().slice(0, 10);
function monthsBefore(dateStr, n) {
  const d = dateStr ? new Date(dateStr) : new Date();
  d.setMonth(d.getMonth() - n);
  return iso(d);
}
// Default k-line window: end = today, start = 6 months ago (only when blank).
function defaultKlineRange() {
  if (!$("#kline-end").value) $("#kline-end").value = iso(new Date());
  if (!$("#kline-start").value) $("#kline-start").value = monthsBefore(null, 6);
}
// Jumping from a snapshot link: anchor the window on the snapshot's date —
// end = that date, start = 6 months before it.
function openKline(stockCode, tradingDate = null) {
  captureJumpOrigin();
  $("#kline-code").value = stockCode;
  const anchor = tradingDate || $("#snap-date").value;
  if (anchor) {
    $("#kline-end").value = anchor;
    $("#kline-start").value = monthsBefore(anchor, 6);
  } else {
    defaultKlineRange();
  }
  activateNavItem($('.nav-item[data-tab="kline"]'), { load: false, preserveJump: true });
  setTimeout(plotKline, 0);
}
// Change-driven redraws follow the same rule as plotSeries: quiet on incomplete
// input, and only the newest in-flight request may paint.
async function plotKline(auto = false, view = "kline") {
  const isCurrent = beginStockChartDraw(view, true);
  const detail = view === "stock-kline";
  const chartId = `${view}-chart`;
  const code = stockChartCode(view);
  const start = $(`#${view}-start`).value, end = $(`#${view}-end`).value;
  const withMarks = $(`#${view}-marks`).checked;
  if (!code || !start || !end) {
    if (detail) emptyChart(chartId, "请选择起止日期");
    else if (!auto) toast("请填写代码与起止日期");
    return;
  }
  if (detail) emptyChart(chartId, "正在加载日 K 线…");
  try {
    let bars, trades = [], name = "";
    if (withMarks && state.account) {
      const d = await api("/api/kline_with_trades", { ...accountParams(), stock_code: code, start, end });
      bars = d.bars; trades = d.trades; name = d.stock_name;
    } else {
      const d = await api("/api/kline", { stock_code: code, start, end, source: state.source });
      bars = d.rows; name = d.stock_name;
    }
    if (!isCurrent()) return;
    if (!bars || bars.length === 0) {
      if (detail) emptyChart(chartId, "暂无该股票日 K 线");
      else toast("ClickHouse 无该股票行情");
      return;
    }

    const dates = bars.map((b) => String(b.ts).slice(0, 10));
    const candle = bars.map((b) => [b.open, b.close, b.low, b.high]);
    const volume = bars.map((b) => b.volume);

    // Day-over-day 涨跌幅 (a-share: %) from previous close.
    const priceRange = { min: Infinity, max: -Infinity };
    bars.forEach((b) => {
      if (b.low < priceRange.min) priceRange.min = b.low;
      if (b.high > priceRange.max) priceRange.max = b.high;
    });
    const pctChange = bars.map((b, i) => {
      if (i === 0) return null;
      const prev = bars[i - 1].close;
      return prev ? ((b.close - prev) / prev) * 100 : null;
    });

    // Aggregate fills per day → { date: {buy:{qty,pxQty,amt}, sell:{...}} }.
    const dayFills = {};
    trades.forEach((t) => {
      const d = String(t.trade_date).slice(0, 10);
      const px = Number(t.price) || 0, qty = Number(t.quantity) || 0;
      const amt = Number(t.amount) != null && !isNaN(Number(t.amount)) && Number(t.amount) !== 0
        ? Number(t.amount) : px * qty;
      const side = String(t.side).toLowerCase() === "buy" ? "buy" : "sell";
      const day = dayFills[d] || (dayFills[d] = {
        buy: { qty: 0, pxQty: 0, amt: 0 }, sell: { qty: 0, pxQty: 0, amt: 0 },
      });
      day[side].qty += qty; day[side].pxQty += px * qty; day[side].amt += amt;
    });

    // High-contrast markers: blue up-arrow for buy (above the high), orange
    // down-pin for sell (below the low), each with a white border + price label.
    // Anchor exactly at the high/low and push the whole symbol clear with a
    // fixed pixel offset so it never covers the candle regardless of zoom.
    const SYM = 16, GAP = 6; // symbol size + clearance, in pixels
    const markData = trades.map((t) => {
      const d = String(t.trade_date).slice(0, 10);
      const isBuy = String(t.side).toLowerCase() === "buy";
      const idx = dates.indexOf(d);
      const anchor = isBuy ? (bars[idx] ? bars[idx].high : t.price) : (bars[idx] ? bars[idx].low : t.price);
      // Negative y-offset moves up (toward the top of the chart).
      const yOffset = isBuy ? -(SYM / 2 + GAP) : (SYM / 2 + GAP);
      return {
        name: isBuy ? "买" : "卖", coord: [d, Number(anchor)],
        value: `${isBuy ? "买" : "卖"} ${fmt(t.quantity)}@${fmt(t.price)}`,
        symbol: isBuy ? "arrow" : "pin", symbolRotate: isBuy ? 0 : 180,
        symbolSize: SYM, symbolOffset: [0, yOffset],
        itemStyle: { color: isBuy ? "#4c8dff" : "#ffa726", borderColor: "#fff", borderWidth: 1 },
        label: {
          show: true, formatter: isBuy ? "买" : "卖", color: "#fff",
          fontSize: 9, position: isBuy ? "top" : "bottom",
          distance: 3, backgroundColor: "transparent",
        },
      };
    });

    const title = name ? `${code} ${name} 日K线` : `${code} 日K线`;

    const tipHtml = (ps) => {
      const p = ps[0];
      const i = p.dataIndex;
      const c = candle[i];
      const chg = pctChange[i];
      const rows = [
        `<b>${p.axisValue}</b>`,
        `开盘 ${fmt(c[0])}　收盘 ${fmt(c[1])}`,
        `最高 ${fmt(c[3])}　最低 ${fmt(c[2])}`,
      ];
      if (chg != null) {
        const cls = chg > 0 ? "pos" : chg < 0 ? "neg" : "";
        rows.push(`涨跌幅 <span class="${cls}">${chg >= 0 ? "+" : ""}${chg.toFixed(2)}%</span>`);
      }
      rows.push(`成交量 ${fmt(volume[i])}`);
      // Per-day fills for this account, visually set apart from the bar block.
      const day = dayFills[dates[i]];
      if (day) {
        const parts = [];
        if (day.buy.qty) {
          const avg = day.buy.pxQty / day.buy.qty;
          parts.push(`<span style="color:#4c8dff">买 均价 ${fmt(avg)}　量 ${fmt(day.buy.qty)}　额 ${fmt(day.buy.amt)}</span>`);
        }
        if (day.sell.qty) {
          const avg = day.sell.pxQty / day.sell.qty;
          parts.push(`<span style="color:#ffa726">卖 均价 ${fmt(avg)}　量 ${fmt(day.sell.qty)}　额 ${fmt(day.sell.amt)}</span>`);
        }
        if (parts.length) {
          rows.push('<div style="border-top:1px dashed #4c5468;margin:4px 0 2px"></div>' + parts.join("<br/>"));
        }
      }
      return rows.join("<br/>");
    };

    const opt = {
      backgroundColor: "transparent",
      title: {
        text: title, left: 10,
        textStyle: { color: "#d7dce6", fontSize: 14 },
      },
      graphic: [],
      tooltip: { trigger: "axis", axisPointer: { type: "cross" }, formatter: tipHtml, confine: true },
      legend: { data: ["K线", "成交量"], textStyle: { color: "#8a94a8" }, left: 10, top: 26 },
      axisPointer: { link: [{ xAxisIndex: "all" }] },
      grid: [{ left: 66, right: 30, top: 74, height: "56%" }, { left: 66, right: 30, top: "73%", height: "16%" }],
      xAxis: [
        { type: "category", data: dates, axisLabel: { color: "#8a94a8" }, boundaryGap: true },
        { type: "category", gridIndex: 1, data: dates, axisLabel: { show: false } },
      ],
      yAxis: [
        { scale: true, axisLabel: { color: "#8a94a8" }, splitLine: { lineStyle: { color: "#2a3346" } } },
        { scale: true, gridIndex: 1, axisLabel: { show: false }, splitLine: { show: false } },
      ],
      dataZoom: [
        { type: "inside", xAxisIndex: [0, 1], zoomOnMouseWheel: CHART_WHEEL_ZOOM && !detail },
        { type: "slider", xAxisIndex: [0, 1], height: 18, bottom: 8 },
      ],
      series: [
        {
          name: "K线", type: "candlestick", data: candle,
          itemStyle: { color: "#ef5350", color0: "#26a69a", borderColor: "#ef5350", borderColor0: "#26a69a" },
          markPoint: withMarks ? { data: markData, tooltip: { formatter: (p) => p.data.value } } : undefined,
        },
        { name: "成交量", type: "bar", xAxisIndex: 1, yAxisIndex: 1, data: volume, itemStyle: { color: "#4c8dff88" } },
      ],
    };
    getChart(chartId).setOption(opt, true);
  } catch (e) {
    if (!isCurrent()) return;
    if (detail) emptyChart(chartId, "日 K 线获取失败，请重试");
    toast(e.message);
  }
}

// ---------------------------------------------------------------------------
// Realtime minute candles and market volume
// ---------------------------------------------------------------------------
function shanghaiTodayISO() {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date());
}
function emptyChart(id, message) {
  getChart(id).setOption({ title: { text: message, left: "center", top: "center", textStyle: { fontSize: 14, color: "#9ca3af" } } }, true);
}
function openRealtimeMinute(stockCode) {
  captureJumpOrigin();
  $("#minute-code").value = stockCode;
  $("#minute-date").value = shanghaiTodayISO();
  activateNavItem($('.nav-item[data-tab="minute"]'), { load: false, preserveJump: true });
  setTimeout(plotRealtimeMinute, 0);
}
function renderRealtimeMinute(payload, view, background) {
  const chartId = `${view}-chart`;
  const bars = payload.bars || [];
  const last = bars.filter((bar) => bar.close !== null).at(-1);
  $(`#${view}-meta`).textContent = `${payload.stock_name || ""} ${payload.stock_code} · ${payload.trade_date}` +
    ` · 开盘 ${fmt(payload.open_price)}` +
    (last ? ` · ${last.ts.slice(11, 16)} 收盘 ${fmt(last.close)} · 较开盘 ${fmt(last.price_change_bps)} bp` : "");
  if (!bars.length) { emptyChart(chartId, "暂无该日实时分钟行情"); return; }
  const byTime = new Map(bars.map((bar) => [bar.ts.slice(11, 16), bar]));
  const changes = minuteCloseChanges(bars);
  const times = [];
  for (const [start, end] of [[9 * 60 + 31, 11 * 60 + 30], [13 * 60 + 1, 15 * 60]]) {
    for (let minute = start; minute <= end; minute++) {
      times.push(`${String(Math.floor(minute / 60)).padStart(2, "0")}:${String(minute % 60).padStart(2, "0")}`);
    }
  }
  if (byTime.has("09:30")) times.unshift("09:30");
  if (byTime.has("13:00")) times.splice(times.indexOf("13:01"), 0, "13:00");
  const priceSeries = {
    name: "分钟 K 线", type: "candlestick",
    data: times.map((ts) => {
      const bar = byTime.get(ts);
      const prices = bar && [bar.open, bar.close, bar.low, bar.high];
      if (!prices?.every((value) => value !== null)) return ["-", "-", "-", "-"];
      const color = minuteCandleColor(changes.get(bar.ts));
      return { value: prices, itemStyle: {
        color, color0: color, borderColor: color, borderColor0: color, borderColorDoji: color,
      } };
    }),
  };
  if (payload.open_price !== null) priceSeries.markLine = {
    silent: true, symbol: "none", data: [{ name: "开盘价", yAxis: payload.open_price }],
    label: { formatter: "开盘 {c}" }, lineStyle: { color: "#9ca3af", type: "dashed" },
  };
  const chart = getChart(chartId);
  const oldZoom = background ? chart.getOption()?.dataZoom?.[0] : null;
  const zoom = oldZoom ? { start: oldZoom.start, end: oldZoom.end } : {};
  chart.setOption({
    animation: false,
    tooltip: {
      trigger: "axis", axisPointer: { type: "cross" },
      formatter: (items) => {
        if (!items.length) return "";
        const ts = times[items[0].dataIndex], bar = byTime.get(ts);
        if (!bar) return `${ts}<br>暂无分钟行情`;
        return `${escapeHtml(payload.stock_name || payload.stock_code)} · ${payload.trade_date} ${ts}` +
          `<br>开 ${fmt(bar.open)} · 高 ${fmt(bar.high)} · 低 ${fmt(bar.low)} · 收 ${fmt(bar.close)}` +
          `<br>${minuteCloseChangeTooltip(changes.get(bar.ts))}` +
          `<br>较当日开盘 ${fmt(bar.price_change_bps)} bp` +
          `<br>成交量 ${fmt(bar.volume)} 股 · 成交额 ${fmt(bar.total_turnover)} 元`;
      },
    },
    axisPointer: { link: [{ xAxisIndex: "all" }] },
    grid: [{ left: 75, right: 65, top: 40, height: "59%" }, { left: 75, right: 65, top: "74%", height: "13%" }],
    xAxis: [
      { type: "category", data: times, boundaryGap: true, axisLabel: { show: false } },
      { type: "category", data: times, gridIndex: 1, boundaryGap: true },
    ],
    yAxis: [{ type: "value", scale: true, name: "价格（元）" }, { type: "value", gridIndex: 1, name: "成交量（股）", splitNumber: 2 }],
    dataZoom: [
      { type: "inside", xAxisIndex: [0, 1], zoomOnMouseWheel: CHART_WHEEL_ZOOM && view === "minute", ...zoom },
      { type: "slider", xAxisIndex: [0, 1], bottom: 10, ...zoom },
    ],
    series: [priceSeries, {
      name: "成交量", type: "bar", xAxisIndex: 1, yAxisIndex: 1,
      data: times.map((ts) => {
        const bar = byTime.get(ts);
        const color = minuteCandleColor(changes.get(bar?.ts));
        return { value: bar?.volume ?? null, itemStyle: { color: `${color}88` } };
      }),
    }],
  }, true);
}
const pendingMinuteDraws = new Map();
async function plotRealtimeMinute(auto = false, view = "minute", background = false) {
  if (background && pendingMinuteDraws.has(view)) return;
  const isCurrent = beginStockChartDraw(view);
  const chartId = `${view}-chart`, meta = $(`#${view}-meta`);
  const code = stockChartCode(view), day = $(`#${view}-date`).value;
  if (!code || !day) {
    meta.textContent = "";
    emptyChart(chartId, view === "minute" ? "请输入股票代码并选择日期" : "请选择日期");
    if (!auto) toast("请填写股票代码与日期");
    return;
  }
  if (!background && view === "stock-minute") {
    meta.textContent = "";
    emptyChart(chartId, "正在加载分钟 K 线…");
  }
  pendingMinuteDraws.set(view, isCurrent);
  try {
    const payload = await api("/api/realtime/minutes", { stock_code: code, trade_date: day });
    if (isCurrent()) renderRealtimeMinute(payload, view, background);
  } catch (error) {
    if (!isCurrent()) return;
    meta.textContent = "";
    emptyChart(chartId, "实时分钟行情获取失败");
    toast(error.message);
  } finally {
    if (pendingMinuteDraws.get(view) === isCurrent) pendingMinuteDraws.delete(view);
  }
}
$("#minute-date").value = shanghaiTodayISO();
$("#minute-code").addEventListener("change", () => plotRealtimeMinute(true));
for (const view of ["minute", "stock-minute"]) {
  $(`#${view}-refresh`).addEventListener("click", () => plotRealtimeMinute(false, view));
  $(`#${view}-date`).addEventListener("change", () => plotRealtimeMinute(true, view));
}
setInterval(() => {
  if (isStockChartVisible("minute") && $("#minute-auto").checked && stockChartCode("minute")) {
    plotRealtimeMinute(true, "minute", true);
  }
  if (isStockChartVisible("stock-minute") && $("#stock-minute-auto").checked &&
      $("#stock-minute-date").value === shanghaiTodayISO()) {
    plotRealtimeMinute(true, "stock-minute", true);
  }
}, 15000);

// ---------------------------------------------------------------------------
// 信号R线 tab — per-stock daily signal rank/score with buy/sell markers
// ---------------------------------------------------------------------------
// Opening the standalone view from the stock menu shows the latest month (end = today,
// start = one month ago), overriding whatever was in the inputs before.
function openRline(stockCode) {
  captureJumpOrigin();
  $("#rline-code").value = stockCode;
  $("#rline-end").value = iso(new Date());
  $("#rline-start").value = monthsBefore(null, 1);
  activateNavItem($('.nav-item[data-tab="rline"]'), { load: false, preserveJump: true });
  setTimeout(plotRline, 0);
}
async function plotRline(auto = false, view = "rline") {
  const isCurrent = beginStockChartDraw(view, true);
  const detail = view === "stock-rline";
  const chartId = `${view}-chart`;
  const code = stockChartCode(view);
  const start = $(`#${view}-start`).value, end = $(`#${view}-end`).value;
  const withMarks = $(`#${view}-marks`).checked;
  if (!code || !start || !end) {
    if (detail) emptyChart(chartId, "请选择起止日期");
    else if (!auto) toast("请填写代码与起止日期");
    return;
  }
  if (!state.account) {
    if (detail) emptyChart(chartId, "请选择账户");
    else if (!auto) toast("请选择账户");
    return;
  }
  if (detail) emptyChart(chartId, "正在加载信号 R 线…");
  try {
    const d = await api("/api/signal_series", { ...accountParams(), stock_code: code, start, end });
    if (!isCurrent()) return;
    const series = d.series || [], trades = d.trades || [], name = d.stock_name || "";
    if (series.length === 0) {
      if (detail) emptyChart(chartId, "暂无该股票信号数据");
      else toast("无该股票信号数据");
      return;
    }

    const dates = series.map((r) => String(r.date).slice(0, 10));
    const rank = series.map((r) => (r.rank == null ? null : Number(r.rank)));
    const score = series.map((r) => (r.score == null ? null : Number(r.score)));
    const rankByDate = {};
    series.forEach((r, i) => { rankByDate[dates[i]] = rank[i]; });
    const effectDateBySignal = {};
    series.forEach((r, i) => {
      const signalDate = r.signal_date ? String(r.signal_date).slice(0, 10) : null;
      if (signalDate) effectDateBySignal[signalDate] = dates[i];
    });

    // Aggregate fills by the date their driving signal takes effect. The x-axis is
    // effective time, while each tooltip/marker also carries the prediction date.
    const dayFills = {};
    trades.forEach((t) => {
      const dd = t.signal_date ? String(t.signal_date).slice(0, 10) : null;
      const effectDate = t.effect_date
        ? String(t.effect_date).slice(0, 10)
        : (dd ? effectDateBySignal[dd] : null);
      if (!effectDate) return;
      const px = Number(t.price) || 0, qty = Number(t.quantity) || 0;
      const amt = Number(t.amount) != null && !isNaN(Number(t.amount)) && Number(t.amount) !== 0
        ? Number(t.amount) : px * qty;
      const side = String(t.side).toLowerCase() === "buy" ? "buy" : "sell";
      const day = dayFills[effectDate] || (dayFills[effectDate] = {
        buy: { qty: 0, pxQty: 0, amt: 0 }, sell: { qty: 0, pxQty: 0, amt: 0 },
        actions: new Map(),
      });
      day[side].qty += qty; day[side].pxQty += px * qty; day[side].amt += amt;
      const action = {
        signal_date: dd,
        effect_date: effectDate,
        trade_date: String(t.trade_date).slice(0, 10),
        relation_status: t.relation_status,
      };
      day.actions.set(
        `${action.signal_date || "-"}|${action.trade_date}|${action.relation_status || "unlinked"}`,
        action,
      );
    });

    // Buy/sell markers anchored on the rank line (blue up-arrow / orange down-pin),
    // mirroring 个股K线. The rank axis is inverted, so "up" (toward rank 1) is a
    // positive y-offset in pixels; "down" is negative.
    const SYM = 16, GAP = 6;
    const markData = Object.entries(dayFills).flatMap(([effectDate, day]) => {
      const anchor = rankByDate[effectDate];
      if (anchor == null) return [];
      return ["buy", "sell"].map((side) => {
        const totals = day[side];
        if (!totals.qty) return null;
        const actions = [...day.actions.values()];
        const tradeDates = [...new Set(actions.map((a) => a.trade_date))];
        const signalDates = [...new Set(actions.map((a) => a.signal_date).filter(Boolean))];
        const relationNames = [
          ...new Set(actions.map((a) => String(a.relation_status || "unlinked"))),
        ];
        const isBuy = side === "buy";
        const tradeDateText = tradeDates.length === 1
          ? tradeDates[0] : `${tradeDates[0]} 等${tradeDates.length}日`;
        const signalDateText = signalDates.length === 1
          ? signalDates[0] : `${signalDates[0]} 等${signalDates.length}日`;
        const relationText = relationNames.length === 1
          ? (SIGNAL_RELATION_LABELS[relationNames[0]] || relationNames[0])
          : `多种(${relationNames.length})`;
        const yOffset = isBuy ? (SYM / 2 + GAP) : -(SYM / 2 + GAP);
        return {
          name: isBuy ? "买" : "卖", coord: [effectDate, anchor],
          value: `${isBuy ? "买" : "卖"} ${fmt(totals.qty)}@${fmt(totals.pxQty / totals.qty)} · 信号日 ${signalDateText} · 生效日 ${effectDate} · 交易日 ${tradeDateText} · 关系 ${relationText}`,
          symbol: isBuy ? "arrow" : "pin", symbolRotate: isBuy ? 0 : 180,
          symbolSize: SYM, symbolOffset: [0, yOffset],
          itemStyle: {
            color: isBuy ? "#4c8dff" : "#ffa726", borderColor: "#fff", borderWidth: 1,
            opacity: relationNames.includes("inferred") && relationNames.length === 1 ? 0.7 : 1,
          },
          label: {
            show: true, formatter: isBuy ? "买" : "卖", color: "#fff",
            fontSize: 9, position: isBuy ? "top" : "bottom",
            distance: 3, backgroundColor: "transparent",
          },
        };
      }).filter(Boolean);
    });

    const unlinkedCount = trades.filter((t) => !t.signal_date).length;
    const baseTitle = name ? `${code} ${name} 信号R线` : `${code} 信号R线`;
    const title = unlinkedCount ? `${baseTitle}（${unlinkedCount}笔成交未关联信号）` : baseTitle;
    const tipHtml = (ps) => {
      const i = ps[0].dataIndex;
      const rows = [`<b>${ps[0].axisValue}</b>`];
      if (rank[i] != null) rows.push(`排名 ${fmt(rank[i])}`);
      if (score[i] != null) rows.push(`分数 ${fmt(score[i])}`);
      const day = dayFills[dates[i]];
      if (day) {
        const parts = [];
        if (day.buy.qty) parts.push(`<span style="color:#4c8dff">买 均价 ${fmt(day.buy.pxQty / day.buy.qty)}　量 ${fmt(day.buy.qty)}　额 ${fmt(day.buy.amt)}</span>`);
        if (day.sell.qty) parts.push(`<span style="color:#ffa726">卖 均价 ${fmt(day.sell.pxQty / day.sell.qty)}　量 ${fmt(day.sell.qty)}　额 ${fmt(day.sell.amt)}</span>`);
        [...day.actions.values()].forEach((action) => {
          const relation = String(action.relation_status || "unlinked");
          const label = SIGNAL_RELATION_LABELS[relation] || relation;
          parts.push(`<span style="color:#8a94a8">信号日 ${action.signal_date || "—"} · 交易日 ${action.trade_date} · 关系 ${label}</span>`);
        });
        if (parts.length) rows.push('<div style="border-top:1px dashed #4c5468;margin:4px 0 2px"></div>' + parts.join("<br/>"));
      }
      return rows.join("<br/>");
    };

    const opt = {
      backgroundColor: "transparent",
      title: { text: title, left: 10, textStyle: { color: "#d7dce6", fontSize: 14 } },
      tooltip: { trigger: "axis", axisPointer: { type: "cross" }, formatter: tipHtml, confine: true },
      legend: { data: ["排名", "分数"], textStyle: { color: "#8a94a8" }, left: 10, top: 26 },
      grid: { left: 66, right: 66, top: 74, bottom: 60 },
      xAxis: { type: "category", name: "生效日", data: dates, axisLabel: { color: "#8a94a8" } },
      yAxis: [
        // Rank: 1 is best → put it on top (inverse), start at 1.
        { name: "排名", inverse: true, min: 1, axisLabel: { color: "#8a94a8" },
          splitLine: { lineStyle: { color: "#2a3346" } } },
        // Score: right axis, auto-scaled.
        { name: "分数", scale: true, position: "right", axisLabel: { color: "#8a94a8" },
          splitLine: { show: false } },
      ],
      dataZoom: [
        { type: "inside", xAxisIndex: 0, zoomOnMouseWheel: CHART_WHEEL_ZOOM && !detail },
        { type: "slider", xAxisIndex: 0, height: 18, bottom: 8 },
      ],
      series: [
        {
          name: "排名", type: "line", data: rank, yAxisIndex: 0, connectNulls: true,
          showSymbol: false, lineStyle: { color: "#4c8dff", width: 2 }, itemStyle: { color: "#4c8dff" },
          markPoint: withMarks ? { data: markData, tooltip: { formatter: (p) => p.data.value } } : undefined,
        },
        {
          name: "分数", type: "line", data: score, yAxisIndex: 1, connectNulls: true,
          showSymbol: false, lineStyle: { color: "#ffa726", width: 2 }, itemStyle: { color: "#ffa726" },
        },
      ],
    };
    getChart(chartId).setOption(opt, true);
  } catch (e) {
    if (!isCurrent()) return;
    if (detail) emptyChart(chartId, "信号 R 线获取失败，请重试");
    toast(e.message);
  }
}

for (const [view, plot] of [["kline", plotKline], ["stock-kline", plotKline],
  ["rline", plotRline], ["stock-rline", plotRline]]) {
  $(`#${view}-plot`).addEventListener("click", () => plot(false, view));
  for (const control of ["start", "end", "marks"]) {
    $(`#${view}-${control}`).addEventListener("change", () => plot(true, view));
  }
}

// ---------------------------------------------------------------------------
// Realtime info tab (实时信息) — live positions from the node's control API
// ---------------------------------------------------------------------------
// Column order + Chinese headers mirror the broker 持仓 screen.
const RT_COLS = [
  "stock_code", "stock_name", "signal_rank", "actual_return_rank", "volume", "can_use_volume", "frozen",
  "avg_price", "last_price", "unrealized_pnl", "pnl_ratio", "day_change",
  "day_pnl", "market_value", "position_cost", "action",
];
const RT_HEADERS = {
  stock_code: "证券代码", stock_name: "证券名称",
  signal_rank: "信号排名", actual_return_rank: "收益排名",
  volume: "当前拥股", can_use_volume: "可用数量", frozen: "冻结数量",
  avg_price: "成本价", last_price: "最新价", unrealized_pnl: "持仓盈亏",
  pnl_ratio: "盈亏比例", day_change: "当日涨幅", day_pnl: "当日盈亏",
  market_value: "市值", position_cost: "持仓成本", action: "操作",
};
const RT_SIGN_COLS = new Set(["unrealized_pnl", "pnl_ratio", "day_change", "day_pnl"]);
// Ratios rendered as percentages.
const RT_RATE_COLS = new Set(["pnl_ratio", "day_change"]);
const RT_INT_COLS = new Set(["volume", "can_use_volume", "frozen", "signal_rank", "actual_return_rank"]);

// The per-row 卖出 button cell (the only custom cell in the realtime table).
function rtActionCell(row) {
  // No sell button when there is nothing available to sell (可用数量 == 0),
  // which also covers sold-out (closed-today) rows.
  if (!row || !row.stock_code || !row.can_use_volume) return "<td></td>";
  // sell_enabled=false → grayed out, and a disabled button never fires the click.
  const gate = state.sellEnabled ? "" : `disabled title="${SELL_OFF_HINT}"`;
  return `<td class="text"><button class="rt-sell" ${gate} data-code="${row.stock_code}" data-name="${row.name || ""}" data-qty="${row.can_use_volume}">卖出</button></td>`;
}

// 合计 (total) row over the *visible* positions (blank cells count as 0). 市值
// prefers the account's broker market_value when the node reports one AND no
// filter is narrowing the view; otherwise it sums what's shown.
function buildRtFooter(rows, asset, filtered) {
  if (!rows || rows.length === 0) return null;
  const a = asset || {};
  const sumCol = (c) => rows.reduce((acc, r) => acc + (typeof r[c] === "number" ? r[c] : 0), 0);
  return {
    stock_code: "合计",
    market_value: (!filtered && typeof a.market_value === "number") ? a.market_value : sumCol("market_value"),
    position_cost: sumCol("position_cost"),
    unrealized_pnl: sumCol("unrealized_pnl"),
    day_pnl: sumCol("day_pnl"),
  };
}

function renderRealtime(positions, asset, classifications = {}) {
  const el = $("#rt-position-table");
  el._highlightCodes = null;
  if (!positions || positions.length === 0) {
    el.innerHTML = '<div class="empty">无持仓</div>';
    renderHoldingClassificationCharts("rt", [], {}, "#rt-position-table");
    return;
  }
  // The node payload uses `name` for 证券名称; the table column is `stock_name`.
  positions.forEach((p) => { if (p.stock_name === undefined) p.stock_name = p.name; });
  const total = positions.length;
  renderTable("#rt-position-table", positions, {
    columns: RT_COLS,
    headers: RT_HEADERS,
    linkStock: true,
    signCols: RT_SIGN_COLS,
    rateCols: RT_RATE_COLS,
    intCols: RT_INT_COLS,
    noSort: new Set(["action"]),
    noFilter: new Set(["action"]),
    csvExclude: ["action"],
    cellFn: (c, v, row) => (c === "action" ? rtActionCell(row) : undefined),
    rowClass: (row) => (row.closed_today ? "closed-today" : ""),
    defaultSort: { col: "volume", dir: "desc" },
    footerFn: (view) => buildRtFooter(view, asset, view.length !== total),
    onRender: (root) => root.querySelectorAll("button.rt-sell")
      .forEach((b) => b.addEventListener("click", () => sellStock(b.dataset.code, b.dataset.name, b.dataset.qty))),
  });
  renderHoldingClassificationCharts("rt", positions, classifications, "#rt-position-table");
}

// 资产 sub-panel — account-level assets from the same /realtime/positions payload
// (the node's control server returns `asset` alongside `positions`). Rendered as a
// labeled key/value card mirroring the broker 资金 screen, plus a 资产构成 pie of
// 持仓市值 / 可用资金 / 冻结资金 — the three parts that make up 总资产.
const RT_ASSET_ROWS = [
  ["total_asset", "总资产"],
  ["market_value", "持仓市值"],
  ["cash", "资金余额"],
  ["available_cash", "可用资金"],
  ["frozen_cash", "冻结资金"],
];
const RT_ASSET_PIE_ID = "rt-asset-pie";
// The pie's three slices, by asset key — labels come from RT_ASSET_ROWS so the two
// views of the same numbers can't drift apart.
const RT_ASSET_PIE_KEYS = ["market_value", "available_cash", "frozen_cash"];

function renderRealtimeAssetPie(asset) {
  const labels = new Map(RT_ASSET_ROWS);
  const el = $("#" + RT_ASSET_PIE_ID);
  const data = RT_ASSET_PIE_KEYS
    .map((k) => ({ name: labels.get(k), value: Number(asset[k]) || 0 }))
    .filter((d) => d.value > 0);
  if (!data.length) { el.innerHTML = '<div class="empty">无资产构成</div>'; return; }
  getChart(RT_ASSET_PIE_ID).setOption({
    backgroundColor: "transparent",
    title: { text: "资产构成", left: "center", textStyle: { color: "#d7dce6", fontSize: 14 } },
    tooltip: { trigger: "item", formatter: (p) => `${p.name}&nbsp;&nbsp;${fmt(p.value)}（${p.percent}%）` },
    legend: { bottom: 0, textStyle: { color: "#8a94a8" } },
    series: [{
      type: "pie",
      radius: ["40%", "64%"],
      center: ["50%", "52%"],
      label: { color: "#d7dce6", formatter: "{b}\n{d}%" },
      labelLine: { length: 8, length2: 10 },
      itemStyle: { borderColor: "#171d2b", borderWidth: 2 },
      data,
    }],
  }, true);
}

function renderRealtimeAsset(asset, emptyText = "无资产数据") {
  const el = $("#rt-asset");
  disposeChart(RT_ASSET_PIE_ID);
  const values = asset ? RT_ASSET_ROWS
      .filter(([k]) => asset[k] !== null && asset[k] !== undefined)
      .map(([k, label]) => [label, asset[k]]) : [];
  if (!values.length) {
    el.innerHTML = `<div class="empty">${emptyText}</div>`;
    addCsvButton(el);
    return;
  }
  const rows = values.map(([label, value]) =>
    `<tr><th class="text">${label}</th><td>${fmt(value)}</td></tr>`).join("");
  const acct = asset.account ? `<caption class="text">资金账号 ${asset.account}</caption>` : "";
  el.innerHTML =
    `<div class="asset-split"><table class="kv-asset">${acct}<tbody>${rows}</tbody></table>` +
    `<div id="${RT_ASSET_PIE_ID}" class="asset-pie"></div></div>`;
  addCsvButton(el)(() => ({
    headers: ["指标", "金额", "资金账号"],
    rows: values.map(([label, value]) => [label, value, asset.account]),
  }));
  renderRealtimeAssetPie(asset);
}

// 交易 sub-panel — today's local fill turnover from MySQL. Rates use the same
// account's before_trading total_asset as their denominator.
function realtimeOrderStatusLabel(order) {
  if (order.status === "canceled") {
    return order.filled_qty > 0 ? "部撤" : "已撤";
  }
  const labels = {
    initialized: "待提交", submitted: "已报", accepted: "已报",
    partially_filled: "部成", filled: "已成", rejected: "废单",
    denied: "拒单", expired: "已过期", pending_cancel: "待撤",
    pending_update: "待改", canceled: "已撤",
  };
  return labels[order.status] || order.status;
}

function renderRealtimeTradeSummary(summary) {
  const el = $("#rt-trades");
  if (!summary) { el.innerHTML = '<div class="empty">无交易数据</div>'; return; }
  const groups = [
    ["buy", "买入", summary.buy_amount, summary.buy_rate],
    ["sell", "卖出", summary.sell_amount, summary.sell_rate],
    ["total", "合计", summary.total_amount, summary.total_rate],
  ];
  const cards = groups.map(([kind, label, amount, rate]) =>
    `<div class="trade-summary-card ${kind}">
       <div class="trade-summary-title">${label}</div>
       <div class="trade-summary-metrics">
         <div><span>金额</span><b>${fmt(amount)}</b></div>
         <div><span>占总资产</span><b>${pct(rate)}</b></div>
       </div>
     </div>`
  ).join("");
  const assetText = summary.total_asset === null || summary.total_asset === undefined
    ? "未找到当日 before_trading 总资产，比例暂不可用"
    : `盘前总资产 ${fmt(summary.total_asset)}`;
  const slippage = summary.slippage || {};
  const slippageGroups = [
    ["buy", "总买入滑点", slippage.buy],
    ["sell", "总卖出滑点", slippage.sell],
    ["total", "总滑点", slippage.total],
  ];
  const slippageCards = slippageGroups.map(([kind, label, item]) =>
    `<div class="trade-summary-card ${kind}">
       <div class="trade-summary-title">${label}</div>
       <div class="trade-summary-metrics">
         <div><span>滑点金额</span><b>${item && item.amount !== null ? fmt(item.amount) : "暂不可用"}</b></div>
         <div><span>滑点</span><b>${item && item.bps !== null && item.bps !== undefined ? fmt(item.bps) + " bp" : "—"}</b></div>
       </div>
     </div>`
  ).join("");
  const unpricedCount = slippage.total.unpriced_stock_count;
  const pricingNote = unpricedCount
    ? `<div class="trade-summary-meta">${unpricedCount} 只股票缺少有效开盘价或集合竞价成交价冲突，成交数量和金额已计入；相关滑点暂不可用。</div>`
    : "";
  el.innerHTML =
    `<div class="trade-summary-meta">${escapeHtml(summary.trade_date)} · ${assetText}</div>` +
    `<div class="trade-summary-grid">${cards}</div>` +
    `<div class="trade-slippage-title">成交汇总与滑点（正值表示成交价相对开盘价更差）</div>` +
    `<label class="inline"><input type="checkbox" id="rt-include-auction" ${slippage.include_auction ? "checked" : ""} /> 包含集合竞价成交</label>` +
    `<div class="trade-summary-meta">集合竞价成交价作为开盘价，滑点为 0；总滑点按纳入的成交金额加权。</div>` +
    pricingNote +
    `<div class="trade-summary-grid">${slippageCards}</div>` +
    `<div id="rt-slippage-table" class="table-wrap trade-slippage-table"></div>` +
    `<div class="trade-slippage-title">当日委托</div>` +
    `<div id="rt-order-table" class="table-wrap trade-slippage-table"></div>`;
  renderTable("#rt-slippage-table", slippage.stocks || [], {
    columns: [
      "stock_code", "stock_name", "side", "signal_rank", "order_count", "trade_count", "traded_qty",
      "traded_amount", "avg_open_price", "avg_trade_price",
      "slippage_amount", "slippage_bps", "pricing_error",
    ],
    headers: {
      stock_code: "证券代码", stock_name: "证券名称", side: "方向", signal_rank: "信号排名", order_count: "委托数",
      trade_count: "成交笔数", traded_qty: "成交数量", traded_amount: "成交金额",
      avg_open_price: "加权开盘价", avg_trade_price: "加权成交价",
      slippage_amount: "滑点金额", slippage_bps: "滑点(bp)", pricing_error: "开盘价异常",
    },
    intCols: new Set(["signal_rank", "order_count", "trade_count", "traded_qty"]),
    defaultSort: { col: "side", dir: "asc" },
    linkStock: true,
    stockInfoDate: summary.trade_date,
    cellFn: (col, value) => {
      if (col === "side") {
        return `<td class="text ${String(value).toLowerCase() === "buy" ? "pos" : "neg"}">${String(value).toUpperCase() === "BUY" ? "买入" : "卖出"}</td>`;
      }
      if (value === null || col === "signal_rank" && value === undefined) return '<td>—</td>';
      return undefined;
    },
  });
  const orders = summary.orders.map((order) => ({
    ...order,
    status_text: realtimeOrderStatusLabel(order),
    unfilled_qty: order.quantity - order.filled_qty,
  }));
  renderTable("#rt-order-table", orders, {
    columns: [
      "stock_code", "stock_name", "side", "signal_rank", "status_text", "quantity", "filled_qty", "unfilled_qty",
      "limit_price", "avg_fill_price", "venue_order_id",
    ],
    headers: {
      stock_code: "证券代码", stock_name: "证券名称", side: "方向", signal_rank: "信号排名", status_text: "状态",
      quantity: "委托数量", filled_qty: "成交数量", unfilled_qty: "未成交数量",
      limit_price: "委托价", avg_fill_price: "成交均价", venue_order_id: "委托编号",
    },
    intCols: new Set(["signal_rank", "quantity", "filled_qty", "unfilled_qty"]),
    defaultSort: { col: "side", dir: "asc" },
    linkStock: true,
    stockInfoDate: summary.trade_date,
    cellFn: (col, value) => col === "side"
      ? `<td class="text ${value === "BUY" ? "pos" : "neg"}">${value === "BUY" ? "买入" : "卖出"}</td>`
      : col === "signal_rank" && value == null ? '<td>—</td>' : undefined,
  });
  $("#rt-include-auction").addEventListener("change", (event) => {
    state.includeAuctionSlippage = event.target.checked;
    loadRealtimeTradeSummary();
  });
}

const signalRankCache = new Map();
async function loadCurrentSignalRanks(params) {
  const key = `${params.account}/${params.trader}`;
  const signals = await api("/api/strategy/signals", { account: params.account, trader: params.trader });
  const version = JSON.stringify([signals.predictions_database, signals.predictions_table, signals.signal_date, signals.signal_loaded_at]);
  const cached = signalRankCache.get(key);
  if (cached && cached.version === version && Date.now() - cached.loadedAt < 60000) return cached.ranks;
  const ranks = new Map();
  if (signals.signal_date) {
    const complete = await api("/api/snapshot_signals", {
      account: params.account, trader: params.trader, date: signals.signal_date,
      predictions_table: signals.predictions_table, predictions_database: signals.predictions_database,
    });
    (complete.signals || []).forEach((row) => ranks.set(row.stock_code, row.rank));
  }
  signalRankCache.set(key, { version, loadedAt: Date.now(), ranks });
  return ranks;
}
function attachSignalRanks(rows, ranks) {
  (rows || []).forEach((row) => { row.signal_rank = ranks.get(row.stock_code) ?? null; });
}

async function loadRealtimeTradeSummary() {
  const params = accountParams();
  try {
    const includeAuction = state.includeAuctionSlippage;
    const summary = await api("/api/realtime/trade-summary", {
      ...params, include_auction: includeAuction,
    });
    try {
      const ranks = await loadCurrentSignalRanks(params);
      attachSignalRanks(summary.slippage.stocks, ranks);
      attachSignalRanks(summary.orders, ranks);
    } catch (e) { toast(`信号排名获取失败：${e.message}`); }
    if (includeAuction !== state.includeAuctionSlippage || !pendingAccountMatches(params)) return;
    renderRealtimeTradeSummary(summary);
  } catch (e) {
    $("#rt-trades").innerHTML = '<div class="empty">获取失败</div>';
    toast(e.message);
  }
}

const pendingIntegerFormat = new Intl.NumberFormat(undefined, { maximumFractionDigits: 0, signDisplay: "negative" });
const pendingAmountColumns = new Set(["open_amount", "current_amount", "loss_amount"]);

function formatPendingInteger(value) {
  return typeof value === "number" ? pendingIntegerFormat.format(value) : fmt(value);
}

// The live summary uses only unfinished target quantities. The backend joins the live
// target book with the node's whole-market tick snapshot and applies the side-aware
// loss convention: BUY=(current-open)*qty, SELL=(open-current)*qty.
function renderPendingTradeProjection(payload) {
  const el = $("#rt-pending-projection");
  if (!payload || !payload.trades || payload.trades.length === 0) {
    el.innerHTML = '<div class="empty">当前目标已全部达成，无待交易股票</div>';
    addCsvButton(el);
    return;
  }
  const buy = payload.buy || {};
  const sell = payload.sell || {};
  const total = payload.total || {};
  const lossClass = (value) => value > 0 ? "pos" : value < 0 ? "neg" : "";
  const comparisonHeaders = ["指标", "买入", "卖出", "汇总结果"];
  const comparisonRows = [
    ["待交易股票", buy.stock_count || 0, sell.stock_count || 0, total.stock_count || 0],
    ["开盘价执行金额", buy.open_amount, sell.open_amount, total.open_net_cash],
    ["现价执行金额", buy.current_amount, sell.current_amount, total.current_net_cash],
    ["相对开盘损失", buy.loss_amount, sell.loss_amount, total.loss_amount],
  ];
  const resultNotes = [" 只（合计）", "（买入－卖出）", "（买入－卖出）", "（合计）"];
  const comparisonBody = comparisonRows.map(([label, ...values], rowIndex) =>
    `<tr><th class="text">${label}</th>${values.map((value, colIndex) => {
      const suffix = colIndex === 2 ? resultNotes[rowIndex] : rowIndex === 0 ? " 只" : "";
      return `<td class="${rowIndex === 3 ? lossClass(value) : ""}">${formatPendingInteger(value)}${suffix}</td>`;
    }).join("")}</tr>`).join("");
  const snapshotTime = payload.snapshot_time
    ? new Date(payload.snapshot_time).toLocaleTimeString()
    : "—";
  const refreshText = payload.refresh_interval_secs !== null && payload.refresh_interval_secs !== undefined
    ? `${fmt(payload.refresh_interval_secs)} 秒刷新`
    : "刷新周期未知";
  const missing = payload.unpriced_count
    ? ` · ${payload.unpriced_count} 只缺少有效开盘价或现价，未计入汇总`
    : "";
  el.innerHTML =
    `<div class="trade-summary-meta">交易日 ${escapeHtml(payload.trade_date || "—")} · ` +
      `行情批次 ${escapeHtml(snapshotTime)} · ${escapeHtml(refreshText)} · ` +
      `目标版本 ${escapeHtml(payload.target_version || "—")}${missing}</div>` +
    `<div class="pending-section-title">买卖汇总对比</div>` +
    `<div class="pending-comparison-wrap">
       <table class="pending-comparison">
         <thead><tr><th class="text">${comparisonHeaders[0]}</th><th class="pending-buy">${comparisonHeaders[1]}</th><th class="pending-sell">${comparisonHeaders[2]}</th><th>${comparisonHeaders[3]}</th></tr></thead>
         <tbody>${comparisonBody}</tbody>
       </table>
     </div>` +
    `<div class="pending-section-title">总损失</div>` +
    `<div class="pending-loss-grid">
       <div class="pending-loss-card primary">
         <span>总损失金额</span>
         <b class="${lossClass(total.loss_amount)}">${formatPendingInteger(total.loss_amount)}</b>
         <small>现价买入减卖出，相对开盘价多占用的资金</small>
       </div>
       <div class="pending-loss-card">
         <span>损失 BP（开盘价）</span>
         <b>${total.loss_bps_open == null ? "—" : `${formatPendingInteger(total.loss_bps_open)} BP`}</b>
         <small>分母 ${formatPendingInteger(total.open_bps_denominator)} 元</small>
       </div>
       <div class="pending-loss-card">
         <span>损失 BP（现价）</span>
         <b>${total.loss_bps_current == null ? "—" : `${formatPendingInteger(total.loss_bps_current)} BP`}</b>
         <small>分母 ${formatPendingInteger(total.current_bps_denominator)} 元</small>
       </div>
     </div>` +
    `<div class="pending-loss-note">正损失表示按现价执行比按开盘价执行更差；` +
      `BP 分母为待买与待卖交易金额之和的一半。</div>`;

  addCsvButton(el.querySelector(".pending-comparison-wrap"), {
    id: el.id, date: payload.trade_date,
  })(() => ({ headers: comparisonHeaders, rows: comparisonRows }));
}

const tradeLossTableLabels = {
  pending_loss: "待交易股票", delayed_loss: "已成交延后股票",
  submitted: "集合竞价已提交", not_submitted: "集合竞价未提交",
  filled: "集合竞价已成交", remaining: "集合竞价后剩余", plan: "计划交易损失",
};

function renderLatestTradeTables(payload) {
  const container = $("#rt-loss-tables");
  const tables = payload?.latest_tables || {};
  const fields = Object.keys(tradeLossTableLabels).filter((field) => tables[field]);
  for (const section of Array.from(container.children)) {
    if (!fields.includes(section.dataset.leg)) section.remove();
  }
  const names = new Map((payload?.trades || []).map((row) => [row.stock_code, row.stock_name || row.name]));
  for (const field of fields) {
    const id = `rt-loss-table-${field}`;
    CSV_TABLE_NAMES[`${id}-rows`] = tradeLossTableLabels[field];
    let section = $(`#${id}`);
    if (!section) {
      section = document.createElement("section");
      section.id = id;
      section.dataset.leg = field;
      section.innerHTML = `<div class="pending-section-title">${tradeLossTableLabels[field]}</div>
        <div class="trade-summary-meta"></div><div id="${id}-rows" class="table-wrap trade-slippage-table"></div>
        <div class="trade-summary-meta" data-loss-summary></div>`;
    }
    container.append(section);
    const { rows, summary, ts, incomplete } = tables[field];
    section.querySelector(".trade-summary-meta").textContent =
      `估值时间 ${ts.slice(11, 16)} · 现价取分钟收盘价` +
      (incomplete ? " · 交易资料不完整" : "");
    const summaryFields = rows.length ? [] : [
      ["开盘执行金额", "open_amount", "元"], ["现价执行金额", "current_amount", "元"],
      ["损失金额", "loss_amount", "元"],
    ];
    summaryFields.push(["损失 BP", "loss_bps", "BP"]);
    section.querySelector("[data-loss-summary]").textContent = summaryFields.map(([label, key, unit]) =>
      `${label} ${summary[key] == null ? "—" : `${formatPendingInteger(summary[key])} ${unit}`}`).join(" · ");
    renderTradeEstimateTable(`#${id}-rows`, rows.map((row) => ({ ...row, name: names.get(row.stock_code) })),
      summary, payload.trade_date, incomplete, field === "pending_loss");
  }
}

function renderTradeEstimateTable(container, rows, summary, tradeDate, incomplete, pending) {
  renderTable(container, rows, {
    columns: ["side", "stock_code", "name", ...(pending ? ["current_qty", "target_qty"] : []),
      "trade_qty", "open_price", "current_price",
      "open_amount", "current_amount", "loss_amount"],
    headers: {
      side: "方向", stock_code: "证券代码", name: "证券名称", trade_qty: "交易数量",
      current_qty: "当前数量", target_qty: "目标数量",
      open_price: "开盘价", current_price: "现价",
      open_amount: "开盘价执行金额", current_amount: "现价执行金额",
      loss_amount: "损失金额",
    },
    numericCols: new Set([...pendingAmountColumns, "trade_qty"]),
    signCols: new Set(["loss_amount"]),
    displayValue: (col, value) => pendingAmountColumns.has(col)
      ? value == null ? "—" : formatPendingInteger(value) : fmt(value),
    footerRow: { name: "汇总", ...summary },
    emptyText: incomplete ? "资料不完整，无法还原明细" : "无对应交易股票",
    defaultSort: { col: "side", dir: "asc" },
    linkStock: true,
    stockInfoDate: tradeDate,
    cellFn: (col, value) => {
      if (col === "side" && value) return value === "BUY" ? '<td class="text pos">买入</td>' : '<td class="text neg">卖出</td>';
      return undefined;
    },
  });
}

const STOCK_LINE_COLORS = ["#4c8dff", "#26a69a", "#ef5350", "#ab8bea", "#f4a261", "#6ec6d5", "#e78ac3", "#a6d854", "#e5c494", "#80b1d3"];
function updateLossStockPicker(view, payload) {
  const stocks = payload ? payload.stock_series || [] : [];
  const names = new Map((payload ? payload.trades || [] : []).map((trade) => [trade.stock_code, trade.stock_name || trade.name || ""]));
  view.el("loss-stocks-panel").innerHTML = `<div class="ms-list">${stocks.map((stock) =>
    `<label class="ms-opt"><input type="checkbox" value="${escapeHtml(stock.stock_code)}" ${view.selected.has(stock.stock_code) ? "checked" : ""}/>` +
    `<span>${stock.side === "BUY" ? "买入" : "卖出"} ${escapeHtml(names.get(stock.stock_code) || "")} ${escapeHtml(stock.stock_code)}` +
    `<small>计划 ${fmt(stock.trade_qty)} 股 · 权重 ${pct(stock.weight)}</small></span></label>`
  ).join("")}</div><div class="ms-actions"><button type="button" data-act="all">全选</button><button type="button" data-act="none">清空</button></div>`;
  view.el("loss-stocks-toggle").textContent = `展示股票 ${stocks.filter((stock) => view.selected.has(stock.stock_code)).length}/${stocks.length}`;
}

function bindMinuteLossHover(chart, series, points, details, initialSelection, tableLinks, onLegendChange) {
  const renderer = chart.getZr();
  const tooltip = new echarts.graphic.Text({ silent: true, ignore: true, z: 1000 });
  let selection = initialSelection || {};
  renderer.add(tooltip);
  const hide = () => { tooltip.ignore = true; tooltip.dirty(); };
  const select = (event) => {
    selection = event.selected;
    onLegendChange?.(selection);
    hide();
  };
  const findHit = ({ offsetX, offsetY }) => {
    const pointer = [offsetX, offsetY];
    if (!chart.containPixel({ gridIndex: 0 }, pointer)) return null;
    const nearest = chart.convertFromPixel({ xAxisIndex: 0 }, offsetX);
    if (!Number.isInteger(nearest)) return null;
    let hit;
    let best = 6;
    for (const line of series) {
      if (selection[line.name] === false) continue;
      const pixels = [nearest - 1, nearest, nearest + 1].map((index) => {
        const value = line.data[index];
        return value == null ? null : chart.convertToPixel({ xAxisIndex: 0, yAxisIndex: line.yAxisIndex || 0 }, [index, value]);
      });
      pixels.forEach((pixel, index) => {
        if (!pixel?.every(Number.isFinite)) return;
        const next = pixels[index + 1];
        let [x, y] = pixel;
        let sample = nearest - 1 + index;
        if (next?.every(Number.isFinite)) {
          const dx = next[0] - x, dy = next[1] - y;
          const ratio = Math.max(0, Math.min(1, ((offsetX - x) * dx + (offsetY - y) * dy) / (dx * dx + dy * dy || 1)));
          x += ratio * dx;
          y += ratio * dy;
          if (ratio > 0.5) sample += 1;
        }
        const distance = Math.hypot(offsetX - x, offsetY - y);
        if (distance > best) return;
        best = distance;
        hit = { line, sample };
      });
    }
    return hit;
  };
  const click = (event) => {
    const hit = findHit(event);
    const field = hit && tableLinks.get(hit.line.name);
    const title = field && $(`#rt-loss-table-${field} .pending-section-title`);
    if (!title) return;
    title.style.scrollMarginTop = `${$("#tab-realtime > .subbar").offsetHeight + 12}px`;
    title.scrollIntoView({ block: "start", inline: "nearest" });
  };
  const move = (event) => {
    const hit = findHit(event);
    if (!hit) return hide();
    const { offsetX, offsetY } = event;
    const { line, sample } = hit;
    const { amount, opening, note } = details.get(line.name)(sample);
    const fmtLoss = formatPendingInteger;
    const text = [
      points[sample].ts, line.name, `${fmtLoss(line.data[sample])} bp`,
      amount != null ? `损失金额 ${fmtLoss(amount)} 元` : null,
      opening != null ? `开盘金额分母 ${fmtLoss(opening)} 元` : null,
      note,
    ].filter(Boolean).join("\n");
    tooltip.setStyle({
      text, fill: "#e3e9f4", backgroundColor: "#202b40", borderRadius: 4,
      padding: [6, 9], font: "12px sans-serif", lineHeight: 18,
    });
    const rect = tooltip.getBoundingRect();
    tooltip.attr({
      x: Math.max(0, offsetX + rect.width + 12 <= chart.getWidth() ? offsetX + 12 : offsetX - rect.width - 12),
      y: Math.max(0, Math.min(offsetY + 12, chart.getHeight() - rect.height)),
      ignore: false,
    });
  };
  renderer.on("mousemove", move);
  if (tableLinks.size) renderer.on("click", click);
  renderer.on("globalout", hide);
  chart.on("datazoom", hide);
  chart.on("legendselectchanged", select);
  return () => {
    renderer.off("mousemove", move);
    if (tableLinks.size) renderer.off("click", click);
    renderer.off("globalout", hide);
    chart.off("datazoom", hide);
    chart.off("legendselectchanged", select);
    renderer.remove(tooltip);
  };
}

function renderMinuteTradeLoss(view, payload, message = null) {
  const chart = getChart(view.el("trade-loss-chart").id);
  view.unbindHover?.();
  view.unbindHover = null;
  const meta = view.el("trade-loss-meta");
  if (view.hasLatestTables) renderLatestTradeTables(payload);
  const key = payload && state.account
    ? `${state.source}|${accountKey(state.account)}|${payload.trade_date}|${payload.selected_request_id}`
    : null;
  const sameBook = key === view.key;
  if (!sameBook || !(view.payload?.stock_series || []).length) view.selected = new Set((payload ? payload.stock_series || [] : []).map((stock) => stock.stock_code));
  view.key = key;
  view.payload = payload;
  updateLossStockPicker(view, payload);
  const raw = view.el("loss-raw").checked, weighted = view.el("loss-weighted").checked;
  const statusMessages = {
    missing_preopen_target: "暂无当天目标快照",
    missing_preopen_positions: "暂无当天 09:24 before_auction 持仓快照",
    missing_planning_positions: "所选规划缺少规划时的实际持仓",
    no_trades: "所选目标与基准持仓一致，无计划交易",
  };
  const points = payload ? payload.points || [] : [];
  const stocks = payload ? payload.stock_series || [] : [];
  const execution = payload?.execution;
  const auction = payload?.auction;
  const formatLoss = formatPendingInteger;
  const axisFormat = { minInterval: 1, axisLabel: { formatter: (value) => `${formatLoss(value)} bp` } };
  const executionLines = TRADE_LOSS_EXECUTION_LINES.filter(({ group }) => group === "execution" || auction);
  const hasExecutionValues = points.some((point) =>
    executionLines.some(({ group, field }) => point[group]?.[`${field}_bps`] != null));
  const hasValues = hasExecutionValues || points.some((point) => point.loss_bps !== null) || stocks.some((stock) =>
    view.selected.has(stock.stock_code) && stock.points.some((point) =>
      raw && point.price_change_bps !== null || weighted && point.weighted_loss_bps !== null));
  let executionNote = "";
  if (execution) {
    if (execution.incomplete_fill_count) {
      executionNote = ` · ${execution.incomplete_fill_count} 笔成交的时间、方向或数量信息不完整，受影响的分钟留空`;
    } else if (!points.some((point) => point.kind !== "next_open" && point.execution)) {
      executionNote = " · 所选规划生效时段暂无分钟行情";
    }
  }
  if (auction?.incomplete_orders) executionNote += " · 竞价委托资料不完整，提交相关曲线留空";
  if (auction?.incomplete_fills) executionNote += " · 竞价成交资料不完整，成交相关曲线留空";
  if (message || !payload || statusMessages[payload.status] || !hasValues) {
    meta.textContent = payload
      ? `交易日 ${payload.trade_date} · 固定清单 ${payload.stock_count} 只`
      : "";
    const missing = payload ? payload.missing_open_stock_codes || [] : [];
    if (missing.length) meta.textContent += ` · 缺少开盘价：${missing.join("、")}`;
    meta.textContent += executionNote;
    const title = message || (payload && statusMessages[payload.status]) ||
      (!points.length ? view.noMinutesMessage : missing.length ? "缺少计划交易股票开盘价" : "分钟行情未覆盖全部计划交易股票");
    chart.setOption({ title: { text: title, left: "center", top: "center", textStyle: { fontSize: 14, color: "#9ca3af" } } }, true);
    return;
  }
  const nextOpen = points.at(-1)?.kind === "next_open" ? points.at(-1) : null;
  const minutes = nextOpen ? points.slice(0, -1) : points;
  const closingPoint = minutes.at(-1)?.ts.slice(11, 16) === "15:00" ? minutes.at(-1) : null;
  const latest = minutes.filter((point) => point.loss_bps !== null).at(-1);
  const gaps = minutes.filter((point) => point.loss_bps === null).length;
  const formatOvernightChange = (change) => change == null ? null :
    `较当日收盘 ${change > 0 ? "+" : ""}${formatLoss(change)} bp`;
  const overnightNote = formatOvernightChange(nextOpen?.overnight_change_bps);
  const nextOpenNote = nextOpen ? ` · ${nextOpen.ts.slice(0, 10)} 开盘` +
    (nextOpen.loss_bps == null ? "损失暂无完整行情" : `损失 ${formatLoss(nextOpen.loss_bps)} bp`) +
    (nextOpen.missing_stock_codes?.length ? `（${nextOpen.missing_stock_codes.length} 只缺开盘价）` : "") +
    (overnightNote ? `（${overnightNote}）` : "") : "";
  meta.textContent = `交易日 ${payload.trade_date} · 固定买入 ${payload.buy_count} 只 / 卖出 ${payload.sell_count} 只` +
    ` · 开盘交易总额 ${formatLoss(payload.open_amount)}` +
    (latest ? ` · ${latest.ts.slice(11, 16)} 损失 ${formatLoss(latest.loss_bps)} bp` : " · 总损失暂无完整行情") +
    (gaps ? ` · 计划损失有 ${gaps} 个分钟缺价` : "") + nextOpenNote + executionNote;
  const planLineName = "计划交易损失";
  const series = [{
    name: planLineName, type: "line", showSymbol: false, connectNulls: false,
    data: points.map((point) => point.loss_bps),
    lineStyle: { width: 3, color: "#f5a524" }, itemStyle: { color: "#f5a524" },
    markLine: { silent: true, symbol: "none", label: { show: false }, data: [{ yAxis: 0 }] },
  }];
  const details = new Map([[planLineName, (index) => ({
    amount: points[index].loss_amount, opening: payload.loss_bps_denominator,
    note: points[index] === nextOpen ? ["下一交易日开盘", overnightNote].filter(Boolean).join(" · ") : null,
  })]]);
  const tableLinks = new Map();
  if (payload.latest_tables?.plan) tableLinks.set(planLineName, "plan");
  if (execution) {
    for (const { label, group, field, color, lineType } of executionLines) {
      const data = points.map((point) => point[group]?.[`${field}_bps`] ?? null);
      series.push({
        name: label, type: "line",
        connectNulls: false, data,
        lineStyle: { width: 2.5, color, type: lineType }, itemStyle: { color },
      });
      details.set(label, (index) => {
        const point = points[index];
        const closeBp = closingPoint?.[group]?.[`${field}_bps`];
        const openBp = data[index];
        const change = closeBp != null && openBp != null ? formatOvernightChange(openBp - closeBp) : null;
        return {
          amount: point[group]?.[`${field}_amount`],
          opening: point[group]?.[`${field}_bps_denominator`],
          note: point === nextOpen ? ["下一交易日开盘", change].filter(Boolean).join(" · ") : null,
        };
      });
      if (payload.latest_tables?.[field]) tableLinks.set(label, field);
    }
  }
  const names = new Map((payload.trades || []).map((trade) => [trade.stock_code, trade.stock_name || trade.name || ""]));
  stocks.forEach((stock, index) => {
    if (!view.selected.has(stock.stock_code)) return;
    const label = `${names.get(stock.stock_code) || ""} ${stock.stock_code} ${stock.side === "BUY" ? "买" : "卖"}`.trim();
    const color = STOCK_LINE_COLORS[index % STOCK_LINE_COLORS.length];
    for (const [enabled, field, suffix, axis] of [[raw, "price_change_bps", "价格变动", 1], [weighted, "weighted_loss_bps", "加权贡献", 0]]) {
      if (!enabled) continue;
      const name = `${label} · ${suffix}`;
      details.set(name, (index) => {
        const point = stock.points[index];
        const priceLabel = points[index] === nextOpen ? `次日开盘 ${fmt(point.open)}` : `收盘 ${fmt(point.close)}`;
        return {
          amount: axis === 0 ? point.loss_amount : null,
          opening: axis === 0 ? payload.loss_bps_denominator : null,
          note: `${priceLabel} · 当日开盘 ${fmt(stock.open_price)}` +
            (axis === 0 ? ` · 权重 ${pct(stock.weight)}` : "（分母）"),
        };
      });
      series.push({
        id: `${stock.stock_code}|${stock.side}|${field}`,
        name, type: "line", showSymbol: false, connectNulls: false, yAxisIndex: axis,
        data: stock.points.map((point) => point[field]),
        lineStyle: { width: 1.5, type: axis === 1 ? "dashed" : "solid", color }, itemStyle: { color },
      });
      if (payload.latest_tables?.plan) tableLinks.set(name, "plan");
    }
  });
  for (const line of series) {
    line.showSymbol = true;
    line.symbolSize = (value, { dataIndex }) =>
      value != null && (points[dataIndex] === nextOpen ||
        line.data[dataIndex - 1] == null && line.data[dataIndex + 1] == null) ? 6 : 0;
  }
  const previousOptions = sameBook ? chart.getOption() : {};
  const zoom = previousOptions.dataZoom || [];
  const rememberLegendSelection = view.preserveLegendSelection ? (selection) => {
    view.legendSelection ??= new Set();
    for (const line of series) {
      const id = line.id ?? line.name;
      if (selection[line.name] === false) view.legendSelection.delete(id);
      else view.legendSelection.add(id);
    }
  } : undefined;
  const selected = view.legendSelection
    ? Object.fromEntries(series.map((line) => [line.name, view.legendSelection.has(line.id ?? line.name)]))
    : previousOptions.legend?.[0]?.selected;
  chart.setOption({
    animation: false,
    legend: {
      type: "scroll", top: 8, data: series.map((line) => line.name),
      selected,
    },
    grid: { left: 85, right: raw ? 95 : 35, top: 65, bottom: 75 },
    xAxis: {
      type: "category", boundaryGap: false, axisLabel: nextOpen ? { showMaxLabel: true } : undefined,
      data: points.map((point) => point === nextOpen ? `${point.ts.slice(5, 10)} 开盘` : point.ts.slice(11, 16)),
    },
    yAxis: [
      { type: "value", name: "损失 / 贡献 (bp)", ...axisFormat },
      { type: "value", name: "价格变动 (bp)", position: "right", show: raw, ...axisFormat, splitLine: { show: false } },
    ],
    dataZoom: [
      { type: "inside", zoomOnMouseWheel: CHART_WHEEL_ZOOM, start: zoom[0]?.start ?? 0, end: zoom[0]?.end ?? 100 },
      { type: "slider", bottom: 15, start: zoom[0]?.start ?? 0, end: zoom[0]?.end ?? 100 },
    ],
    series,
  }, true);
  view.unbindHover = bindMinuteLossHover(chart, series, points, details, selected, tableLinks, rememberLegendSelection);
}

function createMinuteLossView(prefix, noMinutesMessage, reload) {
  const template = $("#minute-loss-template").content.cloneNode(true);
  template.querySelectorAll("[data-loss-id]").forEach((el) => { el.id = `${prefix}-${el.dataset.lossId}`; });
  $(`#${prefix}-loss-view`).append(template);
  const view = {
    el: (id) => $(`#${prefix}-${id}`),
    noMinutesMessage,
    hasLatestTables: prefix === "rt",
    preserveLegendSelection: prefix === "snap",
    legendSelection: null,
    key: null,
    selected: new Set(),
    payload: null,
    scope: null,
    revision: 0,
  };
  view.el("loss-plan").addEventListener("change", reload);
  const picker = view.el("loss-stocks-ms");
  const panel = view.el("loss-stocks-panel");
  const redraw = () => {
    if (view.payload) renderMinuteTradeLoss(view, view.payload);
  };
  view.el("loss-stocks-toggle").addEventListener("click", () => picker.classList.toggle("open"));
  panel.addEventListener("change", () => {
    view.selected = new Set(Array.from(panel.querySelectorAll("input:checked"), (input) => input.value));
    redraw();
  });
  panel.addEventListener("click", (event) => {
    const act = event.target.dataset.act;
    if (!act) return;
    event.preventDefault();
    view.selected = new Set(act === "all" ? (view.payload?.stock_series || []).map((stock) => stock.stock_code) : []);
    redraw();
  });
  view.el("loss-raw").addEventListener("change", redraw);
  view.el("loss-weighted").addEventListener("change", redraw);
  document.addEventListener("click", (event) => {
    if (!event.composedPath().includes(picker)) picker.classList.remove("open");
  });
  return view;
}

const realtimeLossView = createMinuteLossView("rt", "暂无当天实时分钟行情", () => {
  if (state.account) loadMinuteTradeLoss(realtimeLossView, "/api/realtime/trade-loss", accountParams());
});
const snapshotLossView = createMinuteLossView("snap", "暂无当天米筐分钟行情", loadSnapshotTradeLoss);

function pendingAccountMatches(params) {
  return state.account && params.source === state.source &&
    params.account === state.account.account_id && params.trader === state.account.trader_id;
}

async function loadPendingTradeSnapshot(params) {
  if (!hasNodeApi()) {
    nodeApiHint("#rt-pending-projection");
    return;
  }
  try {
    const payload = await api("/api/realtime/pending-trades", params);
    if (!pendingAccountMatches(params)) return;
    renderPendingTradeProjection(payload);
  } catch (e) {
    if (!pendingAccountMatches(params)) return;
    $("#rt-pending-projection").innerHTML = '<div class="empty">获取失败</div>';
    toast(e.message);
  }
}

async function loadMinuteTradeLoss(view, path, params) {
  const scope = JSON.stringify(params);
  const planSelect = view.el("loss-plan");
  const planTime = view.el("loss-plan-time");
  if (view.scope !== scope) resetMinuteLossView(view, scope, "加载中…");
  const requestId = planSelect.value;
  const revision = ++view.revision;
  const isCurrent = () => revision === view.revision && pendingAccountMatches(params);
  try {
    const payload = await api(path, { ...params, request_id: requestId });
    if (!isCurrent()) return;
    planSelect.innerHTML = '<option value="">最新规划（自动跟随）</option>' +
      (payload.target_plans || []).map((plan) => `<option value="${escapeHtml(plan.request_id)}">${escapeHtml(plan.planning_time)} · ${escapeHtml(plan.target_version)}</option>`).join("");
    planSelect.value = requestId;
    planSelect.disabled = !(payload.target_plans || []).length;
    const positionBasis = {
      before_auction: "09:24 竞价前持仓",
      planning_inputs: "规划时实际持仓",
    }[payload.position_snapshot_type];
    planTime.textContent = payload.planning_time && positionBasis
      ? `规划落库时间：${payload.planning_time} · 持仓基准：${positionBasis}` +
        (payload.execution?.end ? ` · 下次规划：${payload.execution.end}` : "")
      : "";
    renderMinuteTradeLoss(view, payload);
  } catch (e) {
    if (!isCurrent()) return;
    renderMinuteTradeLoss(view, null, "交易损失曲线获取失败");
    toast(e.message);
  }
}

function resetMinuteLossView(view, scope, message) {
  view.revision++;
  view.scope = scope;
  const planSelect = view.el("loss-plan");
  planSelect.innerHTML = '<option value="">最新规划</option>';
  planSelect.disabled = true;
  view.el("loss-plan-time").textContent = "";
  renderMinuteTradeLoss(view, null, message);
}

let snapshotLossDatesRevision = 0;
let snapshotLossAccount = null;
async function loadSnapshotLossDates() {
  const dateSelect = $("#snap-loss-date");
  const params = state.account ? accountParams() : null;
  const scope = JSON.stringify(params);
  const revision = ++snapshotLossDatesRevision;
  if (snapshotLossAccount !== scope) {
    snapshotLossAccount = scope;
    dateSelect.replaceChildren();
    dateSelect.disabled = true;
    resetMinuteLossView(snapshotLossView, null, params ? "加载中…" : "暂无账户");
  }
  if (!params) return;
  try {
    const { dates } = await api("/api/dates", { ...params, table: "live_target_plan" });
    if (revision !== snapshotLossDatesRevision || !pendingAccountMatches(params)) return;
    const preferredDate = dateSelect.value || $("#snap-date").value;
    dateSelect.replaceChildren(...dates.map((date) => new Option(date, date)));
    if (dates.includes(preferredDate)) dateSelect.value = preferredDate;
    dateSelect.disabled = !dates.length;
    if (dates.length) await loadSnapshotTradeLoss();
    else resetMinuteLossView(snapshotLossView, null, "暂无已提交的规划");
  } catch (e) {
    if (revision !== snapshotLossDatesRevision || !pendingAccountMatches(params)) return;
    resetMinuteLossView(snapshotLossView, null, "规划日期获取失败");
    toast(e.message);
  }
}

function loadSnapshotTradeLoss() {
  const tradeDate = $("#snap-loss-date").value;
  if (!tradeDate || !state.account) return;
  return loadMinuteTradeLoss(snapshotLossView, "/api/snapshot/trade-loss", {
    ...accountParams(), trade_date: tradeDate,
  });
}

$("#snap-loss-date").addEventListener("change", loadSnapshotTradeLoss);
$("#snap-loss-refresh").addEventListener("click", loadSnapshotLossDates);

async function loadPendingTradeProjection() {
  if (!state.account) return;
  const params = accountParams();
  await Promise.all([loadPendingTradeSnapshot(params), loadMinuteTradeLoss(realtimeLossView, "/api/realtime/trade-loss", params)]);
}

async function sellStock(code, name, qty) {
  const title = "确认卖出";
  const body = `即将市价卖出<br><b>${name ? name + " " : ""}${code}</b>`
    + (qty ? `<br>可用数量 <b>${Number(qty).toLocaleString()}</b> 股` : "");
  let pin = null;
  if (state.pinRequired) {
    pin = await pinDialog({ title, bodyHtml: body, warnHtml: liveWarnHtml(), okText: "卖出", danger: true });
    if (pin === null) return;
  } else {
    const ok = await confirmDialog({
      title,
      bodyHtml: body + (liveWarnHtml() ? `<div class="modal-warn">${liveWarnHtml()}</div>` : ""),
      okText: "卖出", danger: true,
    });
    if (!ok) return;
  }
  try {
    const r = await api("/api/control/sell", {}, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        account: state.account.account_id, trader: state.account.trader_id,
        stock_code: code, pin,
      }),
    });
    toast(r && r.ok ? `已提交卖出 ${code}` : "已提交");
    loadRealtime();
  } catch (e) { toast(e.message); }
}

// Realtime positions/assets and control need a live-node API; the trade summary does not.
function hasNodeApi() { return !!(state.account && state.account.has_node_api); }
function nodeApiHint(container) {
  $(container).innerHTML = '<div class="empty">该账户未配置实盘节点 API（node_api）</div>';
}

async function loadRealtime() {
  if (!state.account) return;
  const activeSub = document.querySelector("#tab-realtime .rt-sub-panel.active");
  if (activeSub && activeSub.id === "rt-trades") {
    await loadRealtimeTradeSummary();
    $("#rt-updated").textContent = "更新于 " + new Date().toLocaleTimeString();
    return;
  }
  if (activeSub && activeSub.id === "rt-pending") {
    await loadPendingTradeProjection();
    $("#rt-updated").textContent = "更新于 " + new Date().toLocaleTimeString();
    return;
  }
  if (!hasNodeApi()) {
    nodeApiHint("#rt-position-table");
    renderHoldingClassificationCharts("rt", [], {}, "#rt-position-table");
    renderRealtimeAsset(null, "该账户未配置实盘节点 API（node_api）");
    $("#rt-updated").textContent = "";
    return;
  }
  try {
    const { positions, asset, classifications } = await api("/api/realtime/positions",
      { account: state.account.account_id, trader: state.account.trader_id, include_ranks: activeSub?.id === "rt-positions" });
    renderRealtime(positions, asset, classifications || {});
    renderRealtimeAsset(asset);
    $("#rt-updated").textContent = "更新于 " + new Date().toLocaleTimeString();
  } catch (e) {
    $("#rt-position-table").innerHTML = '<div class="empty">获取失败</div>';
    renderHoldingClassificationCharts("rt", [], {}, "#rt-position-table");
    renderRealtimeAsset(null, "获取失败");
    toast(e.message);
  }
}
$("#rt-refresh").addEventListener("click", loadRealtime);
let rtTimer = null;
$("#rt-auto").addEventListener("change", (e) => {
  clearInterval(rtTimer);
  if (e.target.checked) rtTimer = setInterval(loadRealtime, 15000);
});

// ---------------------------------------------------------------------------
// Strategy info tab (策略信息) — 信号 (top-50 origin signals) + 策略 (key config).
// Both read the live node's in-memory strategy state via the control API, so
// the views reflect exactly what this node is trading on. Data-driven so new
// node-side fields render without frontend changes (extendable by design).
// ---------------------------------------------------------------------------
const SI_SIGNAL_COLS = ["rank", "stock_code", "name", "score", "day_change", "day_change_open", "held"];
const SI_SIGNAL_HEADERS = {
  rank: "排名", stock_code: "证券代码", name: "证券名称",
  score: "评分", day_change: "当日涨幅",
  day_change_open: "当日涨幅(开)", held: "已持仓",
};
// 按日快照 → 信号: historical warehouse cross-section (no live-runtime 当日涨幅/已持仓 columns).
const SNAP_SIGNAL_COLS = ["rank", "stock_code", "stock_name", "score"];
const SNAP_SIGNAL_HEADERS = {
  rank: "排名", stock_code: "证券代码", stock_name: "证券名称",
  score: "评分",
};
const SI_INFO_LABELS = {
  risk_model_id: "风险模型 ID", alpha_model_id: "Alpha 模型 ID",
  risk_manager_mode: "风控模式", predictions_database: "预测库", predictions_table: "预测表",
  signal_source: "信号来源", signal_date: "信号日期", signal_loaded_at: "信号加载时间",
  max_positions: "最大持仓数",
};
const SI_SOURCE_LABELS = { primary: "主信号", backup: "备用信号", none: "未加载有效信号" };

function showStratInfoSub(sub) {
  $$(".si-sub-panel").forEach((p) => p.classList.remove("active"));
  const target = $(`#si-${sub}`);
  if (target) target.classList.add("active");
  // The signal summary belongs to the 信号 view only.
  $("#si-summary").style.display = sub === "signals" ? "" : "none";
}

// --- live signal-quality helpers (client-side, mirror the reference IC/RankIC) ---
// Pearson correlation over paired finite numbers.
function _pearson(xs, ys) {
  const n = xs.length;
  if (n < 2) return NaN;
  const mx = xs.reduce((s, v) => s + v, 0) / n;
  const my = ys.reduce((s, v) => s + v, 0) / n;
  let sxy = 0, sxx = 0, syy = 0;
  for (let i = 0; i < n; i++) {
    const dx = xs[i] - mx, dy = ys[i] - my;
    sxy += dx * dy; sxx += dx * dx; syy += dy * dy;
  }
  const denom = Math.sqrt(sxx * syy);
  return denom === 0 ? NaN : sxy / denom;
}
// Average-rank transform (ties share their mean rank) for Spearman.
function _avgRanks(vals) {
  const idx = vals.map((v, i) => [v, i]).sort((a, b) => a[0] - b[0]);
  const ranks = new Array(vals.length);
  let i = 0;
  while (i < idx.length) {
    let j = i;
    while (j + 1 < idx.length && idx[j + 1][0] === idx[i][0]) j++;
    const avg = (i + j) / 2 + 1; // 1-based average rank across the tie block
    for (let k = i; k <= j; k++) ranks[idx[k][1]] = avg;
    i = j + 1;
  }
  return ranks;
}
// safe_corr guard from the reference: need >=3 paired points and >=2 unique values on
// each side, else NaN. method: "pearson" | "spearman".
function _safeCorr(xs, ys, method) {
  if (xs.length < 3) return NaN;
  const uniq = (a) => new Set(a).size;
  if (uniq(xs) < 2 || uniq(ys) < 2) return NaN;
  if (method === "spearman") return _pearson(_avgRanks(xs), _avgRanks(ys));
  return _pearson(xs, ys);
}

// A UI-only rollup of the loaded signal rows — no backend involvement. Shows the
// up/down/flat/held counts plus live signal-quality chips computed from the visible
// rows: RankIC/IC of score vs the realized label, and Top50 收益/胜率. These mirror
// the reference IC/RankIC/TopN definitions. Two label proxies are shown side by side:
//   · 当日涨幅     (close-to-close off 昨收) — the original proxy
//   · 当日涨幅(开)  (last_price/open − 1)    — the open-anchored intraday proxy, closest
//                                             to the offline open-to-open forward label.
function _signalQualityChips(rows, labelKey, suffix) {
  // Pairs with a numeric score AND a numeric label feed the IC/RankIC.
  const valued = rows.filter((r) => typeof r.score === "number" && typeof r[labelKey] === "number");
  const scores = valued.map((r) => r.score);
  const labels = valued.map((r) => r[labelKey]);
  const rankic = _safeCorr(scores, labels, "spearman");
  const ic = _safeCorr(scores, labels, "pearson");
  const corrChip = (label, v) => {
    if (!isFinite(v)) return `<span class="si-chip">${label} <b>样本不足</b></span>`;
    const cls = v > 0 ? "pos" : v < 0 ? "neg" : "";
    return `<span class="si-chip ${cls}">${label} <b>${v.toFixed(4)}</b></span>`;
  };
  // Top50 by score (rows already arrive rank-ordered, but sort defensively). Uses all
  // valued rows when fewer than 50 are present, noting the count.
  const topSorted = valued.slice().sort((a, b) => b.score - a.score);
  const topN = topSorted.slice(0, 50);
  const n = topN.length;
  const topMean = n ? topN.reduce((s, r) => s + r[labelKey], 0) / n : NaN;
  const topWin = n ? topN.filter((r) => r[labelKey] > 0).length / n : NaN;
  const topLabel = (n < 50 ? `Top${n}` : "Top50") + suffix;
  const topRetChip = isFinite(topMean)
    ? `<span class="si-chip ${topMean > 0 ? "pos" : topMean < 0 ? "neg" : ""}">${topLabel}收益 <b>${(topMean * 100).toFixed(2)}%</b></span>`
    : "";
  const topWinChip = isFinite(topWin)
    ? `<span class="si-chip">${topLabel}胜率 <b>${(topWin * 100).toFixed(1)}%</b></span>`
    : "";
  return corrChip("RankIC" + suffix, rankic) + corrChip("IC" + suffix, ic) + topRetChip + topWinChip;
}

function renderSignalSummary(signals) {
  const el = $("#si-summary");
  const rows = signals || [];
  if (!rows.length) { el.innerHTML = ""; return; }
  let up = 0, down = 0, flat = 0, unknown = 0, held = 0;
  for (const r of rows) {
    if (r.held) held += 1;
    const c = r.day_change;
    if (typeof c !== "number") unknown += 1;
    else if (c > 0) up += 1;
    else if (c < 0) down += 1;
    else flat += 1;
  }
  const total = rows.length;
  const rate = (n) => ` <span class="si-rate">${(n / total * 100).toFixed(1)}%</span>`;
  const chip = (label, value, cls = "", withRate = true) =>
    `<span class="si-chip ${cls}">${label} <b>${value}</b>${withRate ? rate(value) : ""}</span>`;

  const countRow =
    chip("共", total, "", false) +
    chip("上涨", up, "pos") +
    chip("下跌", down, "neg") +
    chip("平", flat) +
    (unknown ? chip("无价", unknown) : "") +
    chip("已持仓", held, "held");

  // Three stacked rows: counts, then the two label-proxy metric groups.
  el.innerHTML =
    `<div class="si-row">${countRow}</div>` +
    `<div class="si-row">${_signalQualityChips(rows, "day_change", "(实时)")}</div>` +
    `<div class="si-row">${_signalQualityChips(rows, "day_change_open", "(开盘)")}</div>`;
}

async function loadStratInfo() {
  if (!state.account) return;
  if (!hasNodeApi()) {
    nodeApiHint("#si-signals");
    nodeApiHint("#si-strategy");
    $("#si-meta").textContent = "";
    return;
  }
  const params = { account: state.account.account_id, trader: state.account.trader_id };
  try {
    const sig = await api("/api/strategy/signals", params);
    const source = SI_SOURCE_LABELS[sig.signal_source];
    $("#si-meta").textContent =
      (source ? `${source} · ` : "") +
      `预测库：${sig.predictions_database || "—"}.${sig.predictions_table || "—"} · 信号日期：${sig.signal_date || "—"} · 共 ${sig.count || 0} 条`;
    renderSignalSummary(sig.signals || []);
    renderTable("#si-signals", sig.signals || [], {
      columns: SI_SIGNAL_COLS, headers: SI_SIGNAL_HEADERS,
      intCols: new Set(["rank"]),
      rateCols: new Set(["day_change", "day_change_open"]),
      signCols: new Set(["day_change", "day_change_open"]),
      linkStock: true,
      rowClass: (row) => (row.held ? "held-row" : ""),
      cellFn: (c, v) => (c === "held" ? `<td>${v ? "✓" : ""}</td>` : undefined),
    });
  } catch (e) {
    $("#si-signals").innerHTML = '<div class="empty">获取失败</div>';
    $("#si-meta").textContent = "";
    $("#si-summary").innerHTML = "";
    toast(e.message);
  }
  try {
    const info = await api("/api/strategy/info", params);
    if (info.signal_source) info.signal_source = SI_SOURCE_LABELS[info.signal_source];
    const rows = Object.entries(info).map(([k, v]) => ({
      项: SI_INFO_LABELS[k] || k, 值: v === null || v === undefined ? "" : v,
    }));
    renderTable("#si-strategy", rows, {
      columns: ["项", "值"], noSort: new Set(["项", "值"]), noFilter: new Set(["项", "值"]),
    });
  } catch (e) {
    $("#si-strategy").innerHTML = '<div class="empty">获取失败</div>';
    toast(e.message);
  }
}
$("#si-refresh").addEventListener("click", loadStratInfo);
let siTimer = null;
$("#si-auto").addEventListener("change", (e) => {
  clearInterval(siTimer);
  if (e.target.checked) siTimer = setInterval(loadStratInfo, 15000);
});

// ---------------------------------------------------------------------------
// Trading control tab (交易管理) — suspend / resume / sell-all + audit log
// ---------------------------------------------------------------------------
const CTRL_LOG_COLS = ["ts", "action", "detail", "result"];
const CTRL_LOG_HEADERS = { ts: "时间", action: "操作", detail: "详情", result: "结果" };
let ctrlReplanTimer = null;
let controlRequest = 0;
let activeAccount = null;
let activePending = null;

function renderActiveExecution(active, paused) {
  const start = $("#ctrl-active-start"), stop = $("#ctrl-active-stop");
  const cleaning = ["stopping", "cleanup_blocked"].includes(active?.status);
  const showStop = !!active?.enabled || cleaning;
  const label = $("#ctrl-active-state");
  const text = active && SchedulerUI.activeText(active);
  if (activePending && active?.last_command?.command_id === activePending.id) {
    if (active.last_command.status === "rejected") toast(active.last_command.reason);
    activePending = null;
  } else if (activePending && Date.now() - activePending.at > 15000) {
    toast("尚未确认操作结果，请核对当前执行状态");
    activePending = null;
  }
  label.textContent = activePending ? "等待调度器处理" : text?.label || "状态不可用";
  label.className = "ctrl-value " + (cleaning ? "neg" : active?.enabled ? "pos" : "");
  $("#ctrl-active-info").textContent = text?.detail || "";
  start.hidden = showStop;
  stop.hidden = !showStop;
  start.disabled = !active || showStop || paused || !!activePending;
  stop.disabled = !active?.enabled || cleaning || !!activePending;
  stop.dataset.sessionId = active?.session_id || "";
}

async function loadControl() {
  clearTimeout(ctrlReplanTimer);
  const account = schedulerIdentity(), request = ++controlRequest;
  if (activeAccount !== account || !hasNodeApi()) {
    activeAccount = account;
    activePending = null;
    renderActiveExecution(null, true);
  }
  if (!state.account) return;
  // The 实盘 (real-money) caveat banner: shown whenever the selected data source is 实盘,
  // independent of node-api availability.
  $("#ctrl-live-caveat").hidden = state.source !== "实盘";
  if (!hasNodeApi()) {
    $("#ctrl-state").textContent = "未配置节点";
    $("#ctrl-state").className = "ctrl-value";
    $("#ctrl-suspend-today").disabled = true;
    $("#ctrl-suspend").disabled = $("#ctrl-resume").disabled = true;
    $("#ctrl-tu-state").textContent = "未配置节点";
    $("#ctrl-tu-state").className = "ctrl-value";
    $("#ctrl-tu-pause").disabled = $("#ctrl-tu-resume").disabled = true;
    $("#ctrl-replan").disabled = true;
    $("#ctrl-auto-replan-off").disabled = $("#ctrl-auto-replan-on").disabled = true;
    $("#ctrl-replan-state").textContent = $("#ctrl-auto-replan-state").textContent = "未配置节点";
    setSellAllEnabled(false, "该账户未配置实盘节点 API（node_api）");
    nodeApiHint("#ctrl-log");
    return;
  }
  let pollDelay = 5000;
  try {
    const st = await api("/api/control/state",
      { account: state.account.account_id, trader: state.account.trader_id });
    if (request !== controlRequest || account !== schedulerIdentity()) return;
    const paused = !!st.trading_paused;
    renderActiveExecution(st.active_execution, paused);
    const pauseMode = st.trading_pause_mode;
    const b = $("#ctrl-state");
    b.textContent = pauseMode === "today" ? `已暂停今日（${st.trading_pause_date}）` :
      (paused ? "持续暂停" : "运行中");
    b.className = "ctrl-value " + (paused ? "neg" : "pos");
    $("#ctrl-suspend-today").disabled = pauseMode !== "running";
    $("#ctrl-suspend").disabled = paused && pauseMode !== "today";
    $("#ctrl-resume").disabled = !paused;
    const tuPaused = !!st.target_updates_paused;
    const tb = $("#ctrl-tu-state");
    tb.textContent = tuPaused ? "已暂停" : "自动更新中";
    tb.className = "ctrl-value " + (tuPaused ? "neg" : "pos");
    $("#ctrl-tu-pause").disabled = tuPaused;
    $("#ctrl-tu-resume").disabled = !tuPaused;
    const planningLabels = { committed: "已完成", safety: "使用安全目标", keep_current: "保留当前目标", failed: "失败", interrupted: "已中断" };
    $("#ctrl-replan-state").textContent = st.replanning ? "进行中" :
      (st.last_planning ? `${planningLabels[st.last_planning.status]}（${st.replan_counts.automatic} 次自动 / ${st.replan_counts.manual} 次手动）` : "就绪");
    $("#ctrl-replan").disabled = st.replanning;
    $("#ctrl-auto-replan-state").textContent = st.auto_replan_enabled ? "已启用" : "已禁止";
    $("#ctrl-auto-replan-off").disabled = !st.auto_replan_enabled;
    $("#ctrl-auto-replan-on").disabled = st.auto_replan_enabled;
    setSellAllEnabled(state.sellEnabled && !st.replanning, st.replanning ? "重新规划进行中" : "");
    const busy = activePending || st.replanning || ["stopping", "cleanup_blocked"].includes(st.active_execution?.status);
    pollDelay = busy ? 1000 : st.active_execution?.enabled ? 3000 : 15000;
    const actions = (st.recent_actions || []).map(row => ({
      ...row, detail: row.detail == null ? "" : JSON.stringify(row.detail),
    }));
    renderTable("#ctrl-log", actions, {
      columns: CTRL_LOG_COLS, headers: CTRL_LOG_HEADERS,
    });
  } catch (e) {
    if (request !== controlRequest || account !== schedulerIdentity()) return;
    renderActiveExecution(null, true);
    $("#ctrl-log").innerHTML = '<div class="empty">获取失败</div>';
    toast(e.message);
  } finally {
    if (request === controlRequest && account === schedulerIdentity()) {
      ctrlReplanTimer = setTimeout(() => {
        if (request === controlRequest && account === schedulerIdentity() &&
            $("#tab-control").classList.contains("active") && $("#ctrl-control").classList.contains("active")) loadControl();
      }, pollDelay);
    }
  }
}

// The 实盘 (real-money) caveat re-stated inside the confirm dialog, so the warning is
// present at the exact moment of action, not only in the page banner.
function liveWarnHtml() {
  return state.source === "实盘"
    ? "⚠ 当前数据源为 <b>实盘</b>（真实资金），此操作将直接作用于真实账户，务必谨慎。"
    : "";
}

// Confirm (and, when a PIN is configured, collect a 4-digit PIN for) a 控制 write action.
// 刷新 never routes through here. Suspend/resume/sell-all all confirm; sell-all is danger.
async function controlPost(path, { title, bodyHtml, danger = false, extraParams = {} } = {}) {
  if (!hasNodeApi()) { toast("该账户未配置实盘节点 API"); return; }
  const account = schedulerIdentity();
  const activeAction = path.startsWith("/api/control/active_execution/");
  const params = { account: state.account.account_id, trader: state.account.trader_id, ...extraParams };
  if (state.pinRequired) {
    const pin = await pinDialog({ title, bodyHtml, warnHtml: liveWarnHtml(), okText: "确认", danger });
    if (pin === null) return;
    params.pin = pin;
  } else {
    const ok = await confirmDialog({ title, bodyHtml: bodyHtml + (liveWarnHtml() ? `<div class="modal-warn">${liveWarnHtml()}</div>` : ""), okText: "确认", danger });
    if (!ok) return;
  }
  if (account !== schedulerIdentity()) return;
  if (activeAction) {
    if (activePending || account !== activeAccount) return;
    activePending = { id: null, at: Date.now() };
    $("#ctrl-active-start").disabled = $("#ctrl-active-stop").disabled = true;
  }
  try {
    const response = await api(path, params, { method: "POST" });
    if (account !== schedulerIdentity()) return;
    if (activeAction) activePending = { id: response.command_id, at: Date.now() };
    loadControl();
  } catch (e) {
    if (account !== schedulerIdentity()) return;
    if (activeAction) { activePending = null; loadControl(); }
    toast(e.message);
  }
}
$("#ctrl-active-start").addEventListener("click", () =>
  controlPost("/api/control/active_execution/start", { title: "开启主动执行", danger: true,
    bodyHtml: "确认按当日正式目标提前交易？可交易且可撤单时将开始执行，可能中断纠偏并撤单。授权当日有效。" }));
$("#ctrl-active-stop").addEventListener("click", (event) =>
  controlPost("/api/control/active_execution/stop", { title: "结束主动执行并撤单", danger: true,
    extraParams: { session_id: event.currentTarget.dataset.sessionId },
    bodyHtml: "确认结束并撤销本次未完成委托？已成交部分保留。清理后定时交易或纠偏可能再次下单，如需停止自动交易，请使用暂停交易。" }));
$("#ctrl-suspend-today").addEventListener("click", () =>
  controlPost("/api/control/suspend_today", { title: "确认暂停今日交易", bodyHtml: "暂停该账户<b>今日</b>的自动交易。日期切换后自动恢复；已发委托按现有规则处理。" }));
$("#ctrl-suspend").addEventListener("click", () =>
  controlPost("/api/control/suspend", { title: "确认持续暂停交易", bodyHtml: "暂停该账户的自动交易，直到手动恢复。" }));
$("#ctrl-resume").addEventListener("click", () =>
  controlPost("/api/control/resume", { title: "确认恢复交易", bodyHtml: "确认<b>恢复</b>该账户的自动交易？" }));
$("#ctrl-tu-pause").addEventListener("click", () =>
  controlPost("/api/control/pause_target_updates", { title: "确认暂停目标更新", bodyHtml: "确认<b>暂停</b>自动目标更新（每日/每小时刷新与快照恢复）？手动卖出不受影响。" }));
$("#ctrl-tu-resume").addEventListener("click", () =>
  controlPost("/api/control/resume_target_updates", { title: "确认恢复目标更新", bodyHtml: "确认<b>恢复</b>自动目标更新？" }));
$("#ctrl-sell-all").addEventListener("click", () =>
  controlPost("/api/control/sell_all", { title: "确认全部卖出", bodyHtml: "确认<b>卖出全部可卖持仓</b>？此操作不可撤销。", danger: true }));
$("#ctrl-refresh").addEventListener("click", loadControl);
$("#ctrl-replan").addEventListener("click", () =>
  controlPost("/api/control/replan", { title: "确认重新规划", bodyHtml: "撤销本策略未完成订单，等待成交确认后，按最新价格重新规划。完成后保持之前的暂停状态。" }));
$("#ctrl-auto-replan-off").addEventListener("click", () =>
  controlPost("/api/control/auto_replan", { title: "禁止自动重规划", bodyHtml: "禁止价格触及涨跌停时自动重规划，手动操作仍可使用。", extraParams: { enabled: false } }));
$("#ctrl-auto-replan-on").addEventListener("click", () =>
  controlPost("/api/control/auto_replan", { title: "启用自动重规划", bodyHtml: "启用价格触及涨跌停时自动重规划。", extraParams: { enabled: true } }));

// ---------------------------------------------------------------------------
// 交易管理 → 当前目标 — the node's in-memory target book (target vs current qty).
// Reads /api/strategy/targets (live strategy memory). A row is highlighted green
// when current_qty == target_qty (已达标); frozen names are flagged separately.
// ---------------------------------------------------------------------------
const TGT_COLS = ["stock_code", "name", "target_qty", "current_qty", "diff", "frozen", "achieved"];
const TGT_HEADERS = {
  stock_code: "证券代码", name: "证券名称", target_qty: "目标数量",
  current_qty: "当前数量", diff: "差额", frozen: "冻结", achieved: "已达标",
};

async function loadTargets() {
  if (!state.account) return;
  if (!hasNodeApi()) {
    nodeApiHint("#tgt-table");
    $("#tgt-meta").textContent = "";
    return;
  }
  try {
    const t = await api("/api/strategy/targets",
      { account: state.account.account_id, trader: state.account.trader_id });
    const achieved = (t.targets || []).filter((r) => r.achieved).length;
    $("#tgt-meta").textContent =
      `版本：${t.target_version || "—"} · 目标日期：${t.target_date || "—"} · ` +
      `共 ${t.count || 0} 只，已达标 ${achieved} 只` +
      (t.achieved_version ? " · 版本已全部达标" : "");
    renderTable("#tgt-table", t.targets || [], {
      columns: TGT_COLS, headers: TGT_HEADERS,
      intCols: new Set(["target_qty", "current_qty", "diff"]),
      signCols: new Set(["diff"]),
      linkStock: true,
      rowClass: (row) => (row.achieved ? "achieved-row" : ""),
      cellFn: (c, v, row) => {
        if (c === "achieved") return `<td>${v ? "✓" : ""}</td>`;
        if (c === "frozen") return `<td class="text" title="${row.frozen_reason || ""}">${v ? "❄" : ""}</td>`;
        return undefined;
      },
    });
  } catch (e) {
    $("#tgt-table").innerHTML = '<div class="empty">获取失败</div>';
    $("#tgt-meta").textContent = "";
    toast(e.message);
  }
}
$("#tgt-refresh").addEventListener("click", loadTargets);
let tgtTimer = null;
$("#tgt-auto").addEventListener("change", (e) => {
  clearInterval(tgtTimer);
  if (e.target.checked) tgtTimer = setInterval(loadTargets, 15000);
});

// Published scheduler snapshots only. This page never posts trading controls.
let schedulerTimer = null;
let schedulerRequest = 0;
let schedulerPendingAccount = null;
let schedulerData = null;
let schedulerAccount = null;

function schedulerIdentity() {
  return state.account ? `${state.source}|${accountKey(state.account)}` : null;
}
function invalidateSchedulerAccount() {
  const account = schedulerIdentity();
  if (account === schedulerAccount && account !== null) return;
  ++schedulerRequest;
  clearTimeout(schedulerTimer);
  schedulerAccount = account;
  schedulerPendingAccount = null;
  $("#sched-refresh").disabled = false;
  $("#sched-status").textContent = account ? "等待获取状态" : "未选择账户";
  $("#sched-status").className = "sched-badge neutral";
  $("#sched-meta").textContent = "";
  schedulerMessage(account ? "正在获取当前账户的任务状态…" : "请先选择配置了运行节点的账户。");
}
function schedulerVisible() {
  return $("#tab-control").classList.contains("active") &&
    $("#ctrl-scheduler").classList.contains("active") && !document.hidden;
}
function scheduleSchedulerRefresh() {
  clearTimeout(schedulerTimer);
  if (schedulerVisible() && $("#sched-auto").checked && schedulerPendingAccount === null) {
    schedulerTimer = setTimeout(loadScheduler, 10000);
  }
}
function schedulerMessage(message, { error = false } = {}) {
  schedulerData = null;
  $("#sched-content").hidden = true;
  $("#sched-message").hidden = false;
  $("#sched-message").textContent = message;
  $("#sched-message").className = "sched-message" + (error ? " error" : "");
}
async function loadScheduler() {
  clearTimeout(schedulerTimer);
  const account = schedulerIdentity();
  if (account && schedulerPendingAccount === account) return;
  const request = ++schedulerRequest;
  if (!account || !hasNodeApi()) {
    schedulerPendingAccount = null;
    $("#sched-refresh").disabled = false;
    $("#sched-status").textContent = "未连接节点";
    $("#sched-status").className = "sched-badge neutral";
    $("#sched-meta").textContent = "";
    schedulerMessage("当前账户未配置运行节点，无法获取任务状态。");
    return;
  }
  if (schedulerAccount !== account) {
    schedulerAccount = account;
    schedulerMessage("正在获取当前账户的任务状态…");
  }
  schedulerPendingAccount = account;
  $("#sched-refresh").disabled = true;
  $("#sched-status").textContent = "正在刷新";
  $("#sched-status").className = "sched-badge neutral";
  try {
    const data = await api("/api/scheduler", { account: state.account.account_id, trader: state.account.trader_id });
    if (request !== schedulerRequest || account !== schedulerIdentity()) return;
    if (!data.enabled) {
      $("#sched-status").textContent = "未启用编排";
      $("#sched-meta").textContent = accountLabel(state.account);
      schedulerMessage("当前节点未启用任务编排，暂无任务配置和运行记录。");
      return;
    }
    schedulerData = data;
    $("#sched-message").hidden = true;
    $("#sched-content").hidden = false;
    $("#sched-meta").textContent = `${accountLabel(state.account)} · 快照 ${SchedulerUI.time(data.snapshot_time)} · ` +
      `时区 ${data.timezone} · 记录范围：本次节点运行`;
    SchedulerUI.render(data, renderTable);
  } catch (error) {
    if (request !== schedulerRequest || account !== schedulerIdentity()) return;
    $("#sched-status").textContent = "获取失败";
    $("#sched-meta").textContent = accountLabel(state.account);
    schedulerMessage(`无法获取当前节点状态：${error.message}`, { error: true });
  } finally {
    if (request === schedulerRequest) {
      schedulerPendingAccount = null;
      $("#sched-refresh").disabled = false;
      scheduleSchedulerRefresh();
    }
  }
}
function loadControlPage() {
  if ($("#ctrl-scheduler").classList.contains("active")) loadScheduler();
  else if ($("#ctrl-targets").classList.contains("active")) loadTargets();
  else loadControl();
}
$("#sched-refresh").addEventListener("click", loadScheduler);
$("#sched-auto").addEventListener("change", scheduleSchedulerRefresh);
for (const id of ["#sched-history-task", "#sched-history-state"]) {
  $(id).addEventListener("change", () => { if (schedulerData) SchedulerUI.renderHistory(schedulerData, renderTable); });
}
document.addEventListener("visibilitychange", scheduleSchedulerRefresh);

// ---------------------------------------------------------------------------
// Data quality (数据质量 · DQC)
// ---------------------------------------------------------------------------
// Global data-integration quality — NOT account-scoped, so (unlike loadSignalQuality)
// these loaders never gate on state.account / hasNodeApi(). Colors follow dqcStatusClass:
// FAIL red, PASS green (opposite of A-share up/down). Every backend query dedups to the
// latest run per grouping (see web/dqc_report.py).

// Categorical colors per check_layer for the health stacked bar (NOT the up/down palette).
const DQC_LAYER_COLORS = {
  semantic: "#e5484d", statistical: "#f5a524", consistency: "#7c5cff",
  completeness: "#3aa0ff", freshness: "#2bb673", system: "#8a94a8",
};

const DQC_CHECK_HEADERS = {
  check_layer: "检查层", check_type: "类型", rule_id: "规则", severity: "级别", status: "状态",
  checked_count: "检查数", issue_count: "问题数", issue_rate: "问题率",
  observed_value: "观测值", expected_min: "下限", expected_max: "上限",
  baseline_mean: "基线均值", baseline_std: "基线std", z_score: "z", message: "说明", run_id: "run",
};
const DQC_CHECK_COLS = [
  "check_layer", "check_type", "rule_id", "severity", "status",
  "checked_count", "issue_count", "issue_rate",
  "observed_value", "expected_min", "expected_max",
  "baseline_mean", "baseline_std", "z_score", "message",
];

// The as_of_date resolved by the latest /api/dqc/checks call — carried into sample loads.
let dqcChecksDate = null;
// Metric-scope map (entity_name -> metric_scope) + full option list, from metric_options.
let dqcMetricOptions = [];
// Whether the 最新运行检查 table dropdown has been populated (once per session).
let dqcCheckTablesLoaded = false;

function dqcDefaultDates() {
  if (!$("#dqc-start").value) $("#dqc-start").value = monthsBefore(null, 1);
  if (!$("#dqc-end").value) $("#dqc-end").value = todayISO();
  return { start: $("#dqc-start").value, end: $("#dqc-end").value };
}

async function loadDqc() {
  dqcDefaultDates();
  await loadDqcCheckTables();  // populate the table dropdown before the first checks load
  await Promise.all([loadDqcHealth(), loadDqcChecks(), loadDqcMetricOptions()]);
  // If the 发布校验 sub-panel is the active one, refresh it too.
  if ($("#dqc-validation") && $("#dqc-validation").classList.contains("active")) loadValidation();
}

// Populate the 最新运行检查 table dropdown once, defaulting to dws_stock_factor_wide.
async function loadDqcCheckTables() {
  if (dqcCheckTablesLoaded) return;
  const sel = $("#dqc-checks-table-sel");
  try {
    const res = await api("/api/dqc/run_tables", {});
    const tables = res.tables || [];
    sel.innerHTML = tables.map((t) => `<option>${t}</option>`).join("");
    if (tables.includes("dws_stock_factor_wide")) sel.value = "dws_stock_factor_wide";
    dqcCheckTablesLoaded = true;
  } catch (e) { toast(e.message); }
}

async function loadDqcHealth() {
  const { start, end } = dqcDefaultDates();
  try {
    const res = await api("/api/dqc/health", { start, end });
    const rows = res.rows || [];
    // Pivot (as_of_date, check_layer) -> one stacked bar series per layer carrying fail counts.
    const dates = Array.from(new Set(rows.map((r) => r.as_of_date))).sort();
    const layers = Array.from(new Set(rows.map((r) => r.check_layer))).sort();
    const idx = {};
    dates.forEach((d, i) => (idx[d] = i));
    const series = layers.map((layer) => {
      const data = new Array(dates.length).fill(0);
      rows.filter((r) => r.check_layer === layer).forEach((r) => { data[idx[r.as_of_date]] = r.fails; });
      return {
        name: layer, type: "bar", stack: "fail", data,
        itemStyle: { color: DQC_LAYER_COLORS[layer] || "#8a94a8" },
      };
    });
    const opt = baseLineOption("每日 FAIL 检查数（按检查层）");
    opt.xAxis.data = dates;
    opt.yAxis.name = "FAIL 数";
    opt.tooltip = { trigger: "axis", axisPointer: { type: "shadow" } };
    opt.series = series;
    getChart("dqc-health-chart").setOption(opt, true);
  } catch (e) { toast(e.message); }
}

async function loadDqcChecks() {
  const table = $("#dqc-checks-table-sel").value || undefined;
  try {
    const res = await api("/api/dqc/checks", { table });
    dqcChecksDate = res.as_of_date || null;
    const tbl = res.table ? ` · ${res.table}` : "";
    $("#dqc-checks-date").textContent = dqcChecksDate ? `（${dqcChecksDate}${tbl}）` : "";
    renderTable("#dqc-checks-table", res.rows || [], {
      columns: DQC_CHECK_COLS,
      headers: DQC_CHECK_HEADERS,
      csvDate: dqcChecksDate,
      intCols: new Set(["checked_count", "issue_count"]),
      rateCols: new Set(["issue_rate"]),
      // status / severity → colored chip; rule_id → clickable to drill into the rule.
      cellFn: (c, v, row) => {
        if (c === "status") return `<td class="text"><span class="chip ${dqcStatusClass(v)}">${v || ""}</span></td>`;
        if (c === "severity") return `<td class="text"><span class="chip ${dqcSeverityClass(v)}">${v || ""}</span></td>`;
        if (c === "rule_id") return `<td class="text"><a class="dqc-rule-link" data-rule="${v}" data-ctype="${row.check_type || ""}">${v || ""}</a></td>`;
        return undefined;
      },
      rowClass: (row) => (row.status === "FAIL" ? "dqc-fail-row" : row.status === "MONITOR" ? "dqc-monitor-row" : ""),
      defaultSort: {},  // backend already orders FAIL-first; keep that until the user sorts
      onRender: (el) => {
        el.querySelectorAll("a.dqc-rule-link").forEach((a) =>
          a.addEventListener("click", () => onDqcRuleClick(a.dataset.rule, a.dataset.ctype)));
      },
    });
  } catch (e) { toast(e.message); $("#dqc-checks-table").innerHTML = '<div class="empty">无数据</div>'; }
}

// Route a clicked check by its check_type. Row-level checks (cross-check / spot-check) have
// offending-row samples → load them. The aggregate drift rule (dqc_metric_drift) also now
// persists per-metric samples (one row per drifted metric, sample_type=metric_drift) → load
// them too. Other metric-level checks (row_count, bounds, drift warm-up/example …) do NOT
// produce row samples; the way to investigate those is the metric-trend chart, so send the
// user there with a hint instead of an empty samples table.
const DQC_ROWLEVEL_TYPES = new Set(["cross_check", "spot_check", "cross_validation", "business_cross_validation"]);
const DQC_SAMPLE_RULES = new Set(["dqc_metric_drift"]);

function onDqcRuleClick(rule_id, check_type) {
  const ct = String(check_type || "").toLowerCase();
  const rowLevel = DQC_ROWLEVEL_TYPES.has(ct) || ct.includes("cross") || ct.includes("spot")
    || DQC_SAMPLE_RULES.has(rule_id);
  if (rowLevel) { loadDqcSamples(rule_id, dqcChecksDate); return; }
  // Metric-level (e.g. drift): guide the user to the trend chart.
  const hint = $("#dqc-samples-hint");
  hint.textContent = `规则 ${rule_id} 为指标级检查（${check_type || "metric"}），无逐行样本；`
    + `请在上方「指标趋势 / 漂移」选择指标与实体绘制趋势图查看漂移。`;
  $("#dqc-samples-table").innerHTML = '<div class="empty">指标级检查无问题明细行，请用上方趋势图调查</div>';
  $("#dqc-sql-box").hidden = true;
  const anchor = document.querySelector('#tab-dqc .dqc-heading + .subbar') || $("#dqc-metric-chart");
  if (anchor) anchor.scrollIntoView({ behavior: "smooth", block: "center" });
}

async function loadDqcMetricOptions() {
  try {
    const res = await api("/api/dqc/metric_options", {});
    dqcMetricOptions = res.rows || [];
    // 4667 (metric_name, entity_name) pairs are unusable as two flat lists, so the selectors
    // cascade: pick one of the 16 metric_names, and the entity dropdown filters to the
    // entities that actually carry that metric.
    const metrics = Array.from(new Set(dqcMetricOptions.map((r) => r.metric_name))).sort();
    $("#dqc-metric-name").innerHTML = metrics.map((m) => `<option>${m}</option>`).join("");
    refreshDqcEntityOptions();
  } catch (e) { toast(e.message); }
}

// Populate the entity dropdown with entities that carry the currently-selected metric_name.
// The currently-selected entity is kept when it still exists under the new metric; an explicit
// `preferEntity` overrides that. Returns the entity that ended up selected (or "" if none).
function refreshDqcEntityOptions(preferEntity) {
  const metric = $("#dqc-metric-name").value;
  const prev = $("#dqc-metric-entity").value;
  const entities = Array.from(new Set(
    dqcMetricOptions.filter((r) => r.metric_name === metric).map((r) => r.entity_name)
  )).sort();
  $("#dqc-metric-entity").innerHTML = entities.map((e) => `<option>${e}</option>`).join("");
  const keep = (preferEntity && entities.includes(preferEntity)) ? preferEntity
    : (entities.includes(prev) ? prev : null);
  if (keep) $("#dqc-metric-entity").value = keep;
  return $("#dqc-metric-entity").value;
}

async function plotDqcMetric() {
  const metric_name = $("#dqc-metric-name").value;
  const entity_name = $("#dqc-metric-entity").value;
  if (!metric_name || !entity_name) { toast("请选择指标与实体"); return; }
  const { start, end } = dqcDefaultDates();
  try {
    const res = await api("/api/dqc/metric_trend",
      { metric_name, entity_name, start, end, as_of_date: dqcChecksDate || undefined });
    const rows = res.rows || [];
    const dates = rows.map((r) => r.trade_date);
    const values = rows.map((r) => r.metric_value);
    const opt = baseLineOption(`${metric_name} · ${entity_name}`);
    opt.xAxis.data = dates;
    const series = [{ name: metric_name, type: "line", showSymbol: false, data: values, lineStyle: { color: "#3aa0ff" }, itemStyle: { color: "#3aa0ff" } }];
    // Overlay the drift baseline (flat mean line) + ±std band when a baseline exists.
    const b = res.baseline;
    if (b && typeof b.baseline_mean === "number") {
      series.push({
        name: "基线均值", type: "line", showSymbol: false,
        data: dates.map(() => b.baseline_mean),
        lineStyle: { color: "#f5a524", type: "dashed", width: 1 }, itemStyle: { color: "#f5a524" },
      });
      if (typeof b.baseline_std === "number" && b.baseline_std > 0) {
        series[0].markArea = {
          silent: true,
          itemStyle: { color: "rgba(245,165,36,0.10)" },
          data: [[{ yAxis: b.baseline_mean - b.baseline_std }, { yAxis: b.baseline_mean + b.baseline_std }]],
        };
      }
    }
    opt.series = series;
    getChart("dqc-metric-chart").setOption(opt, true);
  } catch (e) { toast(e.message); }
}

// From a drift sample's 查看趋势 button: point the metric/entity selectors at that drifted
// (metric_name, entity_name), plot its trend, and scroll the chart into view — turning the
// drift-detail row into the "how did this drift?" investigation the trend chart is for.
function showDriftTrend(metric_name, entity_name) {
  if (!metric_name || !entity_name) { toast("样本缺少指标/实体"); return; }
  const mSel = $("#dqc-metric-name");
  if (Array.from(mSel.options).some((o) => o.value === metric_name)) mSel.value = metric_name;
  refreshDqcEntityOptions(entity_name);
  plotDqcMetric();
  const chart = $("#dqc-metric-chart");
  if (chart) chart.scrollIntoView({ behavior: "smooth", block: "center" });
}

// Sample columns differ by shape; render a generous superset and let renderTable
// drop absent keys (it renders only `columns` present in the data's first row via
// Object.keys fallback — but here we pin an explicit union and blanks show empty).
const DQC_SAMPLE_HEADERS = {
  trade_date: "交易日", source_code: "代码", instrument_id: "标的", entity_name: "实体/字段",
  factor_id: "因子", factor_name: "因子名", expression: "表达式",
  actual_value: "实际值", expected_value: "期望值", abs_diff: "绝对差", rel_diff: "相对差",
  history_start: "历史起", history_end: "历史止", oracle: "校验器", sample_type: "样本类型",
  // metric_drift samples (rule_id=dqc_metric_drift): per-metric drift detail.
  metric_name: "指标", metric_scope: "范围", observed_value: "当前值",
  baseline_mean: "基线均值", baseline_std: "基线标准差", baseline_days: "基线天数",
  z_score: "Z 分数", relative_change: "相对变化",
};

async function loadDqcSamples(rule_id, as_of_date) {
  if (!as_of_date) { toast("无检查日期，无法加载样本"); return; }
  const hint = $("#dqc-samples-hint");
  // The samples section is far down the page — always scroll it into view on click so a
  // successful (or empty) load is visible instead of looking like nothing happened.
  const scrollToSamples = () => hint.scrollIntoView({ behavior: "smooth", block: "start" });
  hint.textContent = `规则 ${rule_id}（${as_of_date}）加载中…`;
  $("#dqc-sql-box").hidden = true;
  scrollToSamples();
  try {
    // Scope samples to the table selected in 最新运行检查 (the samples originate from that
    // section). 'all' → no filter (every table's samples); the server ignores 'all' too.
    const table = $("#dqc-checks-table-sel").value || undefined;
    const limit = 500;
    const res = await api("/api/dqc/samples", { rule_id, as_of_date, limit, table });
    const rows = res.rows || [];
    if (rows.length === 0) {
      // Metric-level rules (drift / row-count / bounds) have no offending-row samples — that
      // is expected, not an error. Say so explicitly rather than a bare "无数据".
      hint.textContent = `规则 ${rule_id}（${as_of_date}）· 无逐行样本（该检查为指标级，无问题明细行）`;
      renderTable("#dqc-samples-table", [], { csvDate: as_of_date, csvLimit: limit, emptyText: "该规则无逐行样本" });
      return;
    }
    hint.textContent = `规则 ${rule_id}（${as_of_date}）· ${rows.length} 条`;
    // Drift samples (rule_id=dqc_metric_drift) are per-metric, not per-row: they carry
    // metric_name/z_score/baseline_*, no source_code. Their investigation is the trend chart,
    // not a warehouse point-query — so use a different column set + a 查看趋势 action.
    const isDrift = rule_id === "dqc_metric_drift";
    // Column union across whatever keys the flattened samples carry, in a sensible order.
    const preferred = isDrift
      ? ["metric_name", "entity_name", "observed_value", "baseline_mean", "baseline_std",
         "baseline_days", "z_score", "relative_change", "trade_date"]
      : ["trade_date", "source_code", "entity_name", "factor_id", "factor_name", "expression",
         "actual_value", "expected_value", "abs_diff", "rel_diff", "history_start", "history_end",
         "oracle", "sample_type"];
    const present = new Set();
    rows.forEach((r) => Object.keys(r).forEach((k) => present.add(k)));
    let columns = preferred.filter((c) => present.has(c));
    columns.push("__sql");  // synthetic column: the investigate action
    renderTable("#dqc-samples-table", rows, {
      columns,
      headers: { ...DQC_SAMPLE_HEADERS, __sql: "调查" },
      csvDate: as_of_date,
      csvLimit: limit,
      csvExclude: ["__sql"],
      rateCols: new Set(["rel_diff", "relative_change"]),
      defaultSort: isDrift ? { col: "z_score", dir: "desc" } : undefined,
      noSort: new Set(["__sql", "expression"]),
      noFilter: new Set(["__sql"]),
      cellFn: (c, v, row) => {
        if (c === "__sql") {
          if (isDrift) {
            return `<td class="text"><button class="dqc-trend-btn" `
              + `data-metric="${row.metric_name || ""}" data-entity="${row.entity_name || ""}">查看趋势</button></td>`;
          }
          return `<td class="text"><button class="dqc-sql-btn" data-code="${row.source_code || ""}" `
            + `data-td="${row.trade_date || ""}" data-hs="${row.history_start || ""}" `
            + `data-he="${row.history_end || ""}">生成 SQL</button></td>`;
        }
        return undefined;
      },
      onRender: (el) => {
        el.querySelectorAll("button.dqc-sql-btn").forEach((b) =>
          b.addEventListener("click", () => showInvestigateSql({
            source_code: b.dataset.code, trade_date: b.dataset.td,
            history_start: b.dataset.hs, history_end: b.dataset.he,
          })));
        el.querySelectorAll("button.dqc-trend-btn").forEach((b) =>
          b.addEventListener("click", () => showDriftTrend(b.dataset.metric, b.dataset.entity)));
      },
    });
  } catch (e) { toast(e.message); $("#dqc-samples-table").innerHTML = '<div class="empty">无数据</div>'; }
}

async function showInvestigateSql(row) {
  if (!row.source_code || !row.trade_date) { toast("样本缺少 source_code / trade_date"); return; }
  // trade_date may carry a time part ("2026-09-15 00:00:00"); the SQL builder only needs the date.
  const td = String(row.trade_date).slice(0, 10);
  const params = { source_code: row.source_code, trade_date: td };
  if (row.history_start && row.history_end) {
    params.history_start = String(row.history_start).slice(0, 10);
    params.history_end = String(row.history_end).slice(0, 10);
  }
  try {
    const res = await api("/api/dqc/investigate_sql", params);
    const box = $("#dqc-sql-box");
    const block = (title, sql) => sql
      ? `<div class="dqc-sql-block"><div class="dqc-sql-title">${title}`
        + `<button class="dqc-copy-btn" title="复制">复制 SQL</button></div>`
        + `<pre><code>${sql.replace(/&/g, "&amp;").replace(/</g, "&lt;")}</code></pre></div>`
      : "";
    box.innerHTML =
      `<div class="dqc-sql-head">调查 SQL · ${row.source_code} @ ${td}（粘贴到 ClickHouse 执行）</div>`
      + block("问题行（point query）", res.point_sql)
      + block("历史窗口（rolling history）", res.history_sql);
    box.hidden = false;
    box.querySelectorAll("button.dqc-copy-btn").forEach((btn) =>
      btn.addEventListener("click", () => {
        const sql = btn.closest(".dqc-sql-block").querySelector("code").textContent;
        navigator.clipboard.writeText(sql).then(() => toast("已复制"), () => toast("复制失败"));
      }));
    box.scrollIntoView({ behavior: "smooth", block: "nearest" });
  } catch (e) { toast(e.message); }
}

const DQC_VAL_RUN_HEADERS = {
  layer: "层", stage: "阶段", table_name: "表", target_table_name: "目标表",
  mode: "模式", status: "状态", started_at: "开始", finished_at: "结束", run_id: "run",
};
const DQC_VAL_RUN_COLS = ["layer", "stage", "table_name", "target_table_name", "mode", "status", "started_at", "finished_at"];
const DQC_VAL_RESULT_HEADERS = {
  table_name: "表", layer: "层", stage: "阶段", rule_id: "规则", severity: "级别",
  status: "状态", issue_count: "问题数", issue_rate: "问题率", description: "描述", message: "说明", run_id: "run",
};
const DQC_VAL_RESULT_COLS = ["table_name", "layer", "stage", "rule_id", "severity", "status", "issue_count", "issue_rate", "description", "message"];

async function loadValidation() {
  const { start, end } = dqcDefaultDates();
  const chip = (c, v) => (c === "status")
    ? `<td class="text"><span class="chip ${dqcStatusClass(v)}">${v || ""}</span></td>`
    : (c === "severity") ? `<td class="text"><span class="chip ${dqcSeverityClass(v)}">${v || ""}</span></td>` : undefined;
  const failRow = (row) => (row.status === "FAIL" ? "dqc-fail-row" : "");
  try {
    const runs = await api("/api/dqc/validation/runs", { start, end });
    renderTable("#dqc-val-runs-table", runs.rows || [], {
      columns: DQC_VAL_RUN_COLS, headers: DQC_VAL_RUN_HEADERS,
      csvDate: csvDateRange(start, end), csvLimit: 2000,
      cellFn: chip, rowClass: failRow, defaultSort: {},
    });
  } catch (e) { toast(e.message); $("#dqc-val-runs-table").innerHTML = '<div class="empty">无数据</div>'; }
  try {
    const results = await api("/api/dqc/validation/results", { start, end });
    renderTable("#dqc-val-results-table", results.rows || [], {
      columns: DQC_VAL_RESULT_COLS, headers: DQC_VAL_RESULT_HEADERS,
      csvDate: csvDateRange(start, end), csvLimit: 2000,
      intCols: new Set(["issue_count"]),
      rateCols: new Set(["issue_rate"]),
      cellFn: chip, rowClass: failRow, defaultSort: {},
    });
  } catch (e) { toast(e.message); $("#dqc-val-results-table").innerHTML = '<div class="empty">无数据</div>'; }
}

$("#dqc-refresh").addEventListener("click", loadDqc);
$("#dqc-start").addEventListener("change", loadDqc);
$("#dqc-end").addEventListener("change", loadDqc);
$("#dqc-checks-table-sel").addEventListener("change", loadDqcChecks);
$("#dqc-metric-name").addEventListener("change", () => {
  // Keep the entity selection across a metric switch, and redraw right away if it survived.
  if (refreshDqcEntityOptions()) plotDqcMetric();
});
$("#dqc-metric-entity").addEventListener("change", plotDqcMetric);
$("#dqc-metric-plot").addEventListener("click", plotDqcMetric);

// ---------------------------------------------------------------------------
// Significant change records (global, manually maintained, newest first)
// ---------------------------------------------------------------------------
let editingChangeId = null;

function formatChangeTime(value) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return String(value || "");
  return new Intl.DateTimeFormat("zh-CN", {
    year: "numeric", month: "2-digit", day: "2-digit", weekday: "long",
    hour: "2-digit", minute: "2-digit", hour12: false,
  }).format(date);
}

function closeChangeForm() {
  editingChangeId = null;
  $("#change-form").reset();
  $("#change-form").hidden = true;
}

function openChangeForm(record = null) {
  editingChangeId = record ? record.id : null;
  $("#change-form-title").textContent = record ? "修改变更记录" : "新增变更记录";
  $("#change-title").value = record ? record.title : "";
  $("#change-details").value = record ? record.details : "";
  $("#change-form").hidden = false;
  $("#change-title").focus();
}

async function loadChangeRecords() {
  const container = $("#change-records");
  container.innerHTML = '<div class="empty">加载中…</div>';
  try {
    const { records } = await api("/api/change_records");
    if (!records.length) {
      container.innerHTML = '<div class="empty">暂无变更记录</div>';
      return;
    }
    container.innerHTML = records.map((record) => {
      const updated = record.updated_at && record.updated_at !== record.created_at
        ? `<div class="change-record-updated">修改于 ${escapeHtml(formatChangeTime(record.updated_at))}</div>` : "";
      return `<article class="change-record" data-id="${escapeHtml(record.id)}">
        <div class="change-record-head">
          <div>
            <h4 class="change-record-title">${escapeHtml(record.title)}</h4>
            <div class="change-record-date">${escapeHtml(formatChangeTime(record.created_at))}</div>
            ${updated}
          </div>
          <div class="change-record-actions">
            <button type="button" class="ghost change-edit">修改</button>
            <button type="button" class="danger change-delete">删除</button>
          </div>
        </div>
        <div class="change-record-details">${escapeHtml(record.details).replace(/\n/g, "<br>")}</div>
      </article>`;
    }).join("");

    container.querySelectorAll(".change-edit").forEach((button) => {
      button.addEventListener("click", () => {
        const id = button.closest(".change-record").dataset.id;
        openChangeForm(records.find((record) => record.id === id));
      });
    });
    container.querySelectorAll(".change-delete").forEach((button) => {
      button.addEventListener("click", async () => {
        const record = records.find((item) => item.id === button.closest(".change-record").dataset.id);
        const pin = await pinDialog({
          title: "删除变更记录",
          bodyHtml: `确定删除 <b>${escapeHtml(record.title)}</b>？删除后无法恢复。`,
          okText: "删除", danger: true,
        });
        if (pin === null) return;
        try {
          await api(`/api/change_records/${encodeURIComponent(record.id)}`, {}, {
            method: "DELETE",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ pin }),
          });
          if (editingChangeId === record.id) closeChangeForm();
          await loadChangeRecords();
        } catch (e) { toast(e.message); }
      });
    });
  } catch (e) {
    toast(e.message);
    container.innerHTML = '<div class="empty">加载失败</div>';
  }
}

$("#change-add").addEventListener("click", () => openChangeForm());
$("#change-refresh").addEventListener("click", loadChangeRecords);
$("#change-cancel").addEventListener("click", closeChangeForm);
$("#change-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const payload = {
    title: $("#change-title").value.trim(),
    details: $("#change-details").value.trim(),
  };
  if (!payload.title || !payload.details) {
    toast("标题和详细内容均不能为空");
    return;
  }
  const id = editingChangeId;
  const path = id ? `/api/change_records/${encodeURIComponent(id)}` : "/api/change_records";
  try {
    await api(path, {}, {
      method: id ? "PUT" : "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    closeChangeForm();
    await loadChangeRecords();
  } catch (e) { toast(e.message); }
});

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------
resetMetricSelection(ASSET_METRICS);
defaultSeriesRange();
// Restore the last-visited page (from a prior refresh) before init kicks off the
// account-change flow, so data loads directly into the page the user was on.
restoreActiveNav();
initSources().catch((e) => toast("初始化失败: " + e.message));
