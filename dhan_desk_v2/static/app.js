"use strict";
const $ = id => document.getElementById(id);
const REQUIRED_ENTRY_GATES = [
  "dhan_authenticated", "ledger_healthy", "mapping_fresh",
  "opening_candle_complete", "market_feed_fresh", "market_window",
  "live_switch"
];
const REQUIRED_EXIT_GATES = ["dhan_authenticated", "ledger_healthy"];
const GATE_LABELS = {
  dhan_authenticated: "Dhan login",
  ledger_healthy: "PostgreSQL ledger",
  mapping_fresh: "session mapping",
  opening_candle_complete: "09:15 opening candle",
  market_feed_fresh: "market feed",
  market_window: "09:16–09:30 entry window",
  live_switch: "LIVE switch"
};
const FAILED_EXIT_STATUSES = new Set(["REJECTED", "EXIT_FAILED", "BLOCKED_BEFORE_SEND"]);
const BAD_ORDER_STATUSES = new Set(["REJECTED", "EXIT_FAILED", "BLOCKED_BEFORE_SEND", "CANCELLED", "EXPIRED"]);
const GOOD_ORDER_STATUSES = new Set(["FILLED", "ACKNOWLEDGED"]);

let state = null;
let refreshInFlight = false;
let settingsHydrated = false;
let settingsDirty = false;
let lastSettingsKey = "";
let csvDirty = false;
let blotterTab = "orders";
let pendingClose = null;
let closeSubmitting = false;
const notices = { csv: "", settings: "", positions: "" };

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, ch => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  }[ch]));
}

function humanize(value) {
  return String(value ?? "—").replaceAll("_", " ");
}

function numeric(value) {
  if (value === null || value === undefined || value === "" || typeof value === "boolean") return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function formatNumber(value, digits = 2) {
  const parsed = numeric(value);
  if (parsed === null) return "—";
  return parsed.toLocaleString("en-IN", {
    minimumFractionDigits: digits, maximumFractionDigits: digits
  });
}

function formatPrice(value) {
  return formatNumber(value, 2);
}

function formatPercent(value) {
  const parsed = numeric(value);
  if (parsed === null) return "—";
  return `${parsed > 0 ? "+" : ""}${parsed.toFixed(2)}%`;
}

function formatMoney(value, { signed = true } = {}) {
  const parsed = numeric(value);
  if (parsed === null) return "—";
  const sign = parsed < 0 ? "-" : (signed && parsed > 0 ? "+" : "");
  const absolute = Math.abs(parsed).toLocaleString("en-IN", {
    minimumFractionDigits: 2, maximumFractionDigits: 2
  });
  return `${sign}₹${absolute}`;
}

function pnlClass(value) {
  const parsed = numeric(value);
  if (parsed === null || parsed === 0) return "";
  return parsed > 0 ? "positive" : "negative";
}

function formatEventTime(value) {
  if (!value) return "—";
  const stamp = new Date(value);
  if (Number.isNaN(stamp.getTime())) return String(value).slice(11, 19) || String(value);
  return stamp.toLocaleTimeString("en-IN", {
    hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit",
    timeZone: "Asia/Kolkata"
  });
}

async function api(url, options = {}) {
  const response = await fetch(url, {
    credentials: "same-origin", cache: "no-store", ...options
  });
  if (response.status === 401) {
    location.assign("/login");
    throw Error("Sign in required");
  }
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = body && body.detail !== undefined ? body.detail : body;
    if (typeof detail === "string" && detail) throw Error(detail);
    throw Error(detail && typeof detail === "object" ? JSON.stringify(detail) : "Request failed");
  }
  return body;
}

function selectedRows() {
  const selection = (state && state.selection) || {};
  return Array.isArray(selection.selection) ? selection.selection : [];
}

function renderTopbar() {
  const auth = state.dhan_auth || {};
  const feed = state.market_feed || {};
  const authState = String(auth.state || "UNKNOWN");
  $("dhanStatus").textContent = authState === "AUTHENTICATED"
    ? "Dhan authenticated"
    : `Dhan ${humanize(authState).toLowerCase()}`;
  $("dhanDot").className = "dot " + (authState === "AUTHENTICATED" ? "good"
    : authState === "FAILED" ? "bad" : "");
  const feedState = String(feed.state || "WAITING");
  $("feedStatus").textContent = `Feed ${humanize(feedState).toLowerCase()}`;
  $("feedDot").className = "dot " + (feedState === "CONNECTED" ? "good"
    : feedState === "ERROR" || feedState === "DISCONNECTED" ? "bad" : "");
  const orderState = String(state.order_update_state || "NOT_CONFIGURED");
  $("orderStatus").textContent = `Orders ${humanize(orderState).toLowerCase()}`;
  $("orderDot").className = "dot " + (orderState === "CONNECTED" ? "good"
    : orderState === "ERROR" || orderState === "DISCONNECTED" ? "bad" : "");
  $("clockStatus").textContent = `${state.session_date} · ${String(state.server_time || "").slice(11, 16)} IST`;
}

function setGateState(id, ok, blockedLabel = "BLOCKED") {
  const element = $(id);
  if (!element) return;
  element.textContent = ok ? "READY" : blockedLabel;
  element.className = "status-line-state " + (ok ? "success" : "error");
}

function renderReadiness() {
  const readiness = state.readiness || {};
  const entryFailed = REQUIRED_ENTRY_GATES.filter(key => readiness[key] !== true)
    .map(key => GATE_LABELS[key] || key);
  const exitFailed = REQUIRED_EXIT_GATES.filter(key => readiness[key] !== true)
    .map(key => GATE_LABELS[key] || key);
  const entryReady = state.entry_ready === true;
  const exitReady = state.exit_ready === true;
  $("readinessTitle").textContent = entryReady ? "Entries ready" : "Entries blocked";
  let text;
  if (entryReady) {
    text = "Every required entry gate passed. Exits are broker-routed and reconciled against Dhan books.";
  } else if (!readiness.live_switch) {
    text = "LIVE switch is OFF.";
    if (entryFailed.length) text += ` Still waiting on: ${entryFailed.join(", ")}.`;
  } else {
    text = `Waiting on: ${entryFailed.join(", ") || "readiness gates"}.`;
  }
  if (exitReady) text += " Exit path ready.";
  else text += ` Exits blocked by: ${exitFailed.join(", ") || "Dhan login / ledger health"}.`;
  $("readinessText").textContent = text;

  const mm = state.mapping_monitor || {};
  $("mappingState").textContent = `${mm.mapped_count || 0}/${mm.selected_count || 0} symbols mapped`
    + (mm.mapping_complete ? " · exact Dhan IDs" : " · waiting for complete mapping");
  setGateState("mappingGateState", readiness.mapping_fresh === true, "WAIT");

  const rangesReady = mm.opening_ranges_ready || 0;
  const selected = mm.selected_count || 0;
  $("rangeState").textContent = selected
    ? `${rangesReady}/${selected} opening ranges ready · 09:15 candle evaluated after 09:16 IST`
    : "No session symbols mapped yet";
  setGateState("rangeGateState", readiness.opening_candle_complete === true, "WAIT");

  const feed = state.market_feed || {};
  const age = numeric(feed.last_tick_age_seconds);
  $("feedState").textContent = `Feed ${humanize(feed.state || "WAITING").toLowerCase()}`
    + (age !== null ? ` · last tick ${age.toFixed(1)}s ago` : " · no accepted tick yet")
    + ` · entry window ${readiness.market_window ? "OPEN" : "CLOSED"}`;
  setGateState("feedGateState", readiness.market_feed_fresh === true, "WAIT");

  const authState = String((state.dhan_auth || {}).state || "UNKNOWN");
  $("runtimeState").textContent = `${state.execution_runtime === "CONNECTED" ? "Runtime connected" : "Runtime not connected"}`
    + ` · Dhan ${humanize(authState).toLowerCase()}`
    + ` · ledger ${readiness.ledger_healthy ? "healthy" : "unavailable"}`;
  setGateState("runtimeGateState",
    state.execution_runtime === "CONNECTED" && readiness.dhan_authenticated === true
      && readiness.ledger_healthy === true);

  const brokerFresh = readiness.broker_books_fresh === true;
  $("exitState").textContent = exitReady
    ? `Exits ready · broker books ${brokerFresh ? "fresh" : "awaiting refresh"} · manual exits require reconciliation`
    : `Exits blocked by: ${exitFailed.join(", ") || "readiness"}`;
  setGateState("exitGateState", exitReady);
}

function renderLiveControl() {
  const button = $("liveGate");
  if (!button || !state) return;
  const on = Boolean(state.live_switch);
  button.disabled = false;
  button.className = `btn gate ${on ? "on" : "off"}`;
  button.innerHTML = `<i class="dot ${on ? "good" : "bad"}"></i><span>${on ? "LIVE ON" : "LIVE OFF"}</span>`;
  button.title = on
    ? "Click to disable live trading"
    : "Arm live trading; entries still require every readiness gate and exits require Dhan login + ledger health";
}

function syncSettingControls() {
  const liveOn = Boolean(state && state.live_switch);
  const sizeMode = $("sizeMode").value;
  $("quantityWrap").classList.toggle("hidden", sizeMode !== "QUANTITY");
  $("capitalWrap").classList.toggle("hidden", sizeMode !== "CAPITAL");
  const stopMode = $("stopMode").value;
  $("stopPercentWrap").classList.toggle("hidden", stopMode !== "PERCENT");
  for (const element of $("settingsForm").querySelectorAll("input,select,button")) {
    element.disabled = liveOn;
  }
  if (!liveOn) {
    $("stopPercent").disabled = stopMode !== "PERCENT";
  }
}

function renderSettings() {
  const saved = state.settings || {};
  const key = JSON.stringify(saved);
  if (!settingsHydrated || !settingsDirty || key !== lastSettingsKey) {
    $("sizeMode").value = String(saved.size_mode || "QUANTITY");
    $("quantity").value = String(saved.quantity ?? 2);
    $("capital").value = String(saved.capital_per_stock ?? "100000");
    $("triggerMode").value = String(saved.trigger_mode || "SIGNAL_DIRECTION");
    $("stopMode").value = String(saved.stop_mode || "OFF");
    $("stopPercent").value = String(saved.stop_percent ?? "1");
    $("eodTime").value = String(saved.eod_time || "15:00");
    settingsHydrated = true;
    lastSettingsKey = key;
    settingsDirty = false;
  }
  syncSettingControls();
}

function renderPreparationControls() {
  const selection = state.selection || {};
  const locked = Boolean(selection.locked);
  const rows = selectedRows();
  const liveOn = Boolean(state.live_switch);
  $("csvFile").disabled = locked || liveOn;
  $("csvInput").disabled = locked || liveOn;
  $("lockList").disabled = locked || liveOn;
  $("unlockList").disabled = !locked || liveOn;
  $("resetList").disabled = !rows.length || liveOn;
  $("refreshMapping").disabled = !locked || liveOn;
  $("listState").textContent = locked ? "Session list locked"
    : rows.length ? "List unlocked · edit CSV" : "Waiting for CSV";

  const csvText = rows.length
    ? "symbol,direction\n" + rows.map(row => `${row.symbol},${row.direction}`).join("\n")
    : "";
  if (locked) {
    if ($("csvInput").value !== csvText) $("csvInput").value = csvText;
    csvDirty = false;
  } else if (!csvDirty && rows.length && !$("csvInput").value.trim()) {
    $("csvInput").value = csvText;
  }
}

function renderSelectionGroups() {
  const selection = state.selection || {};
  const mapping = selection.mapping && typeof selection.mapping === "object" ? selection.mapping : {};
  const rows = selectedRows();
  for (const [target, side] of [["longRows", "LONG"], ["shortRows", "SHORT"]]) {
    const chosen = rows.filter(row => String(row.direction || "").toUpperCase() === side);
    $(target).innerHTML = chosen.length ? chosen.map(row => {
      const entry = mapping[row.symbol] || {};
      const securityId = entry.security_id || "";
      return `<tr><td><b>${escapeHtml(row.symbol)}</b></td><td>${escapeHtml(securityId || "—")}</td>`
        + `<td><span class="map-tag ${securityId ? "yes" : "no"}">${securityId ? "Mapped" : "Pending"}</span></td></tr>`;
    }).join("") : `<tr><td class="empty" colspan="3">No ${side} symbols.</td></tr>`;
  }
}

function renderMetrics() {
  const metrics = state.metrics || {};
  const positions = Array.isArray(state.positions) ? state.positions : [];
  const realized = numeric(metrics.realized_pnl) ?? 0;
  $("metricRealized").textContent = formatMoney(realized);
  $("metricRealized").className = "metric-value " + pnlClass(realized);
  $("metricRealizedFoot").textContent =
    `${metrics.closed_trades || 0} closed · ${metrics.winning_trades || 0}W / ${metrics.losing_trades || 0}L`
    + (metrics.unknown_pnl_exits ? ` · ${metrics.unknown_pnl_exits} unpriced exit(s)` : "");

  const openCount = positions.length;
  const openPnl = numeric(metrics.open_pnl);
  const staleCount = positions.filter(row => row.mark_stale).length;
  if (!openCount) {
    $("metricOpen").textContent = "—";
    $("metricOpen").className = "metric-value";
    $("metricOpenFoot").textContent = "No open positions";
  } else if (openPnl === null) {
    $("metricOpen").textContent = "—";
    $("metricOpen").className = "metric-value";
    $("metricOpenFoot").textContent =
      `${metrics.positions_marked || 0}/${metrics.open_positions || openCount} marked · waiting for live ticks`;
  } else {
    $("metricOpen").textContent = formatMoney(openPnl);
    $("metricOpen").className = "metric-value " + pnlClass(openPnl);
    $("metricOpenFoot").textContent =
      `${metrics.positions_marked || 0}/${metrics.open_positions || openCount} marked`
      + (staleCount ? ` · ${staleCount} stale mark(s)` : "")
      + (metrics.open_pnl_complete === false ? " · partial marks" : "");
  }

  $("metricPositions").textContent = String(openCount);
  const pendingExits = positions.filter(row => {
    const status = String((row.exit_intent || {}).status || "").toUpperCase();
    return status && !FAILED_EXIT_STATUSES.has(status);
  }).length;
  $("metricPositionsFoot").textContent = pendingExits
    ? `${pendingExits} exit order(s) awaiting confirmation`
    : "Broker-confirmed positions";

  const cumulative = numeric(metrics.cumulative_realized_pnl) ?? 0;
  $("metricCumulative").textContent = formatMoney(cumulative);
  $("metricCumulative").className = "metric-value " + pnlClass(cumulative);
  $("metricCumulativeFoot").textContent =
    `Durable ledger · ${metrics.closed_trades || 0} closed today`;
}

function positionStateCell(position) {
  const exit = position.exit_intent || null;
  const status = exit ? String(exit.status || "").toUpperCase() : "";
  const tags = [];
  if (!exit) {
    tags.push('<span class="map-tag yes">OPEN</span>');
  } else if (FAILED_EXIT_STATUSES.has(status) || BAD_ORDER_STATUSES.has(status)) {
    tags.push(`<span class="map-tag no" title="${escapeHtml(exit.reason || "")}">EXIT ${escapeHtml(humanize(status))}</span>`);
  } else {
    tags.push(`<span class="map-tag yes" title="${escapeHtml(exit.reason || "")}">EXIT ${escapeHtml(humanize(status))}</span>`);
  }
  if (position.mark_stale) tags.push('<span class="map-tag no">STALE MARK</span>');
  if (exit && exit.manual_action_required) tags.push('<span class="map-tag no">MANUAL ACTION</span>');
  return tags.join(" ");
}

function renderPositions() {
  const rows = Array.isArray(state.positions) ? state.positions : [];
  $("positionsCount").textContent = `${rows.length} open`;
  if (!rows.length) {
    const message = state.execution_runtime === "CONNECTED"
      ? "No open positions. Broker-confirmed fills appear here after reconciliation."
      : "No open positions. Runtime is not connected.";
    $("positionsRows").innerHTML = `<tr><td class="empty" colspan="9">${escapeHtml(message)}</td></tr>`;
    renderPositionNote();
    return;
  }
  $("positionsRows").innerHTML = rows.map(position => {
    const exit = position.exit_intent || null;
    const exitStatus = exit ? String(exit.status || "").toUpperCase() : "";
    const activeExit = Boolean(exit) && !FAILED_EXIT_STATUSES.has(exitStatus);
    const exitReady = state.exit_ready === true && state.execution_runtime === "CONNECTED";
    const disabled = activeExit || !exitReady;
    let title;
    if (activeExit) title = `Exit order ${humanize(exitStatus)} — waiting for broker confirmation`;
    else if (!exitReady) title = "Exits blocked: Dhan login, ledger health and connected runtime are required";
    else if (exit && FAILED_EXIT_STATUSES.has(exitStatus)) title = "Retry a broker-routed market exit for the open position";
    else title = "Submit a real exit order through Dhan; position remains open until reconciliation confirms the fill";
    const label = exit && FAILED_EXIT_STATUSES.has(exitStatus) ? "Retry close" : "Close";
    const side = String(position.direction || "").toUpperCase();
    const pnl = numeric(position.unrealized_pnl);
    const pnlPercent = numeric(position.unrealized_pnl_percent);
    const mark = numeric(position.mark_price);
    const markAge = numeric(position.tick_age_seconds);
    const markTitle = markAge !== null ? `Tick age ${markAge.toFixed(1)}s` : "No accepted tick";
    const stopText = position.stop_price === null || position.stop_price === undefined
      ? "OFF" : formatPrice(position.stop_price);
    const pnlHtml = pnl === null
      ? "—"
      : `<span class="${pnlClass(pnl)}">${escapeHtml(formatMoney(pnl))}</span>`
        + (pnlPercent !== null ? `<br><small>${escapeHtml(formatPercent(pnlPercent))}</small>` : "");
    return `<tr>`
      + `<td><b>${escapeHtml(position.symbol)}</b></td>`
      + `<td><span class="side-${side === "SHORT" ? "short" : "long"}">${escapeHtml(side)}</span></td>`
      + `<td class="num">${escapeHtml(position.quantity)}</td>`
      + `<td class="num">${escapeHtml(formatPrice(position.average_fill))}</td>`
      + `<td class="num" title="${escapeHtml(markTitle)}">${escapeHtml(formatPrice(mark))}${position.mark_stale ? ' <span class="negative">stale</span>' : ""}</td>`
      + `<td class="num">${pnlHtml}</td>`
      + `<td class="num">${escapeHtml(stopText)}</td>`
      + `<td>${positionStateCell(position)}</td>`
      + `<td><button class="btn btn-outline" type="button" data-close-id="${escapeHtml(position.position_id)}"`
        + `${disabled ? " disabled" : ""} title="${escapeHtml(title)}">${escapeHtml(label)}</button></td>`
      + `</tr>`;
  }).join("");
  renderPositionNote();
}

function renderPositionNote() {
  $("closeStatus").textContent = notices.positions || defaultPositionNote();
}

function defaultPositionNote() {
  const rows = Array.isArray(state.positions) ? state.positions : [];
  if (!rows.length) {
    return "Manual exits submit a broker order; positions are archived only after terminal broker confirmation.";
  }
  const pending = rows.filter(row => {
    const status = String((row.exit_intent || {}).status || "").toUpperCase();
    return status && !FAILED_EXIT_STATUSES.has(status);
  }).length;
  const stale = rows.filter(row => row.mark_stale).length;
  return `${rows.length} open · ${pending} exit order(s) awaiting confirmation · `
    + `${stale} stale mark(s) · ${state.exit_ready ? "exit path ready" : "exits blocked"}`;
}

function orderStatusHtml(status) {
  const upper = String(status || "UNKNOWN").toUpperCase();
  if (GOOD_ORDER_STATUSES.has(upper)) {
    return `<span class="map-tag yes">${escapeHtml(humanize(upper))}</span>`;
  }
  if (BAD_ORDER_STATUSES.has(upper)) {
    return `<span class="map-tag no">${escapeHtml(humanize(upper))}</span>`;
  }
  return `<span class="status-line-state">${escapeHtml(humanize(upper))}</span>`;
}

function renderBlotter() {
  const orders = Array.isArray(state.orders) ? state.orders : [];
  const fills = Array.isArray(state.fills) ? state.fills : [];
  const trades = Array.isArray(state.trades) ? state.trades : [];
  $("tabOrders").setAttribute("aria-pressed", String(blotterTab === "orders"));
  $("tabFills").setAttribute("aria-pressed", String(blotterTab === "fills"));
  $("ordersWrap").classList.toggle("hidden", blotterTab !== "orders");
  $("fillsWrap").classList.toggle("hidden", blotterTab !== "fills");
  $("blotterPill").textContent = `${blotterTab === "orders" ? orders.length : fills.length} rows`;

  $("orderRows").innerHTML = orders.length ? orders.map(order => {
    const flags = [];
    if (Array.isArray(order.failed_gates) && order.failed_gates.length) {
      flags.push(`gates: ${order.failed_gates.join(", ")}`);
    }
    if (order.manual_action_required) flags.push("manual action");
    if (order.reconciled) flags.push("reconciled");
    if (order.broker_order_id) flags.push(`#${order.broker_order_id}`);
    const side = String(order.direction || "").toUpperCase();
    return `<tr>`
      + `<td>${escapeHtml(formatEventTime(order.updated_at || order.created_at))}</td>`
      + `<td>${escapeHtml(String(order.intent_type || "").toUpperCase())}</td>`
      + `<td><b>${escapeHtml(order.symbol)}</b></td>`
      + `<td><span class="side-${side === "SHORT" ? "short" : "long"}">${escapeHtml(side)}</span></td>`
      + `<td class="num">${escapeHtml(order.quantity ?? "—")}</td>`
      + `<td>${orderStatusHtml(order.status)}</td>`
      + `<td>${escapeHtml(order.reason || "—")}</td>`
      + `<td>${escapeHtml(flags.join(" · ") || "—")}</td>`
      + `</tr>`;
  }).join("") : '<tr><td class="empty" colspan="8">No order intents for this session.</td></tr>';

  $("fillRows").innerHTML = fills.length ? fills.map(fill => {
    const side = String(fill.side || "").toUpperCase();
    const detail = fill.detail && typeof fill.detail === "object" ? fill.detail : {};
    const pnl = numeric(fill.realized_pnl);
    return `<tr>`
      + `<td>${escapeHtml(formatEventTime(fill.created_at))}</td>`
      + `<td><b>${escapeHtml(fill.symbol)}</b></td>`
      + `<td>${escapeHtml(String(fill.intent_type || "").toUpperCase())}</td>`
      + `<td><span class="side-${side === "SHORT" ? "short" : "long"}">${escapeHtml(side || "—")}</span></td>`
      + `<td class="num">${escapeHtml(fill.quantity ?? "—")}</td>`
      + `<td class="num">${escapeHtml(formatPrice(fill.price))}</td>`
      + `<td class="num">${pnl === null ? "—" : `<span class="${pnlClass(pnl)}">${escapeHtml(formatMoney(pnl))}</span>`}</td>`
      + `<td>${escapeHtml(detail.reason || "—")}</td>`
      + `</tr>`;
  }).join("") : '<tr><td class="empty" colspan="8">No fills recorded for this session.</td></tr>';

  $("tradesPill").textContent = `${trades.length} trades`;
  $("tradeRows").innerHTML = trades.length ? trades.map(trade => {
    const side = String(trade.direction || "").toUpperCase();
    const pnl = numeric(trade.realized_pnl);
    return `<tr>`
      + `<td>${escapeHtml(formatEventTime(trade.closed_at))}</td>`
      + `<td><b>${escapeHtml(trade.symbol)}</b></td>`
      + `<td><span class="side-${side === "SHORT" ? "short" : "long"}">${escapeHtml(side)}</span></td>`
      + `<td class="num">${escapeHtml(trade.quantity ?? "—")}</td>`
      + `<td class="num">${escapeHtml(formatPrice(trade.entry_price))}</td>`
      + `<td class="num">${escapeHtml(formatPrice(trade.exit_price))}</td>`
      + `<td class="num">${pnl === null ? "—" : `<span class="${pnlClass(pnl)}">${escapeHtml(formatMoney(pnl))}</span>`}</td>`
      + `<td>${escapeHtml(trade.exit_reason || "—")}</td>`
      + `</tr>`;
  }).join("") : '<tr><td class="empty" colspan="8">No closed trades for this session.</td></tr>';
}

function renderHistory() {
  const rows = Array.isArray(state.daily_history) ? state.daily_history : [];
  $("historyPill").textContent = `${rows.length} session${rows.length === 1 ? "" : "s"}`;
  $("historyRows").innerHTML = rows.length ? rows.map(row => {
    const realized = numeric(row.realized_pnl);
    const cumulative = numeric(row.cumulative_realized_pnl);
    return `<tr>`
      + `<td>${escapeHtml(row.session_date)}</td>`
      + `<td class="num"><span class="${pnlClass(realized)}">${escapeHtml(formatMoney(realized))}</span></td>`
      + `<td class="num"><span class="${pnlClass(cumulative)}">${escapeHtml(formatMoney(cumulative))}</span></td>`
      + `<td class="num">${escapeHtml(row.exit_fills ?? 0)}</td>`
      + `<td class="num">${escapeHtml(row.closed_trades ?? 0)}</td>`
      + `<td class="num">${escapeHtml(row.winning_trades ?? 0)} / ${escapeHtml(row.losing_trades ?? 0)}</td>`
      + `</tr>`;
  }).join("") : '<tr><td class="empty" colspan="6">No history yet.</td></tr>';
}

function renderEquityChart() {
  const points = Array.isArray(state.equity_curve) ? state.equity_curve : [];
  const chart = $("equityChart");
  $("equityPill").textContent = points.length
    ? `${points.length} session${points.length === 1 ? "" : "s"}` : "No data";
  if (!points.length) {
    chart.innerHTML = '<div class="empty">No equity history yet.</div>';
    return;
  }
  const values = points.map(point => {
    const parsed = numeric(point.cumulative_realized_pnl);
    return parsed === null ? 0 : parsed;
  });
  const dates = points.map(point => String(point.session_date || ""));
  const width = 640, height = 220, padX = 24, padY = 24;
  let minimum = Math.min(0, ...values);
  let maximum = Math.max(0, ...values);
  if (minimum === maximum) { minimum -= 1; maximum += 1; }
  const span = maximum - minimum;
  const x = index => points.length === 1
    ? width / 2 : padX + (index * (width - 2 * padX)) / (points.length - 1);
  const y = value => height - padY - ((value - minimum) / span) * (height - 2 * padY);
  const coordinates = values.map((value, index) => `${x(index).toFixed(2)},${y(value).toFixed(2)}`).join(" ");
  const zeroY = y(0).toFixed(2);
  const last = values[values.length - 1];
  const stroke = last < 0 ? "#ff687e" : last > 0 ? "#45e2b0" : "#23c8f2";
  const dots = points.map((point, index) =>
    `<circle cx="${x(index).toFixed(2)}" cy="${y(values[index]).toFixed(2)}" r="4" fill="${stroke}">`
    + `<title>${escapeHtml(dates[index])} · ${escapeHtml(formatMoney(values[index]))}</title></circle>`
  ).join("");
  chart.innerHTML = `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="Cumulative realized P and L equity curve">`
    + `<line x1="${padX}" y1="${zeroY}" x2="${width - padX}" y2="${zeroY}" stroke="#34516b" stroke-width="1" stroke-dasharray="5 5"/>`
    + (points.length > 1
      ? `<polyline fill="none" stroke="${stroke}" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round" points="${coordinates}"/>`
      : "")
    + dots
    + `<text x="${padX}" y="${height - 5}" fill="#8fa6ba" font-size="10">${escapeHtml(dates[0])}</text>`
    + `<text x="${width - padX}" y="${height - 5}" fill="#8fa6ba" font-size="10" text-anchor="end">${escapeHtml(dates[dates.length - 1])}</text>`
    + `</svg>`;
}

function renderMappingMonitor() {
  const monitor = state.mapping_monitor || {};
  const rows = Array.isArray(monitor.symbols) ? monitor.symbols : [];
  $("mappingMonitorPill").textContent = `${monitor.mapped_count || 0} / ${monitor.selected_count || 0} mapped`;
  $("mappingRows").innerHTML = rows.length ? rows.map(row => {
    const mapped = row.mapped === true;
    const candleState = String(row.opening_candle_state || "UNAVAILABLE");
    const candleGood = candleState === "READY";
    const candleClass = candleGood ? "map-tag yes"
      : candleState === "INVALID" ? "map-tag no" : "status-line-state";
    const side = String(row.direction || "").toUpperCase();
    const segment = row.exchange_segment || row.instrument
      ? `${row.exchange_segment || "—"} / ${row.instrument || "—"}` : "—";
    return `<tr>`
      + `<td><b>${escapeHtml(row.symbol)}</b></td>`
      + `<td><span class="side-${side === "SHORT" ? "short" : "long"}">${escapeHtml(side)}</span></td>`
      + `<td>${escapeHtml(row.security_id || "—")}</td>`
      + `<td>${escapeHtml(segment)}</td>`
      + `<td><span class="map-tag ${mapped ? "yes" : "no"}">${mapped ? "MAPPED" : "UNMAPPED"}</span></td>`
      + `<td><span class="${candleClass}">${escapeHtml(humanize(candleState))}</span></td>`
      + `</tr>`;
  }).join("") : '<tr><td class="empty" colspan="6">Lock a session CSV to monitor mapping.</td></tr>';
}

function renderOrbMonitor() {
  const monitor = state.orb_monitor || {};
  const rows = Array.isArray(monitor.symbols) ? monitor.symbols : [];
  const ready = rows.filter(row => row.opening_candle_ready === true).length;
  $("orbMonitorPill").textContent =
    `${monitor.entry_window ? "WINDOW OPEN" : "WINDOW CLOSED"} · ${ready}/${rows.length} ready`;
  $("orbRows").innerHTML = rows.length ? rows.map(row => {
    const side = String(row.direction || "").toUpperCase();
    const stateName = String(row.state || "UNKNOWN");
    const age = numeric(row.tick_age_seconds);
    const goodStates = new Set(["IN_POSITION", "MONITORING_ENTRY_WINDOW"]);
    const badStates = new Set(["UNMAPPED", "INVALID_OPENING_RANGE"]);
    const stateClass = goodStates.has(stateName) ? "map-tag yes"
      : badStates.has(stateName) ? "map-tag no" : "status-line-state";
    return `<tr>`
      + `<td><b>${escapeHtml(row.symbol)}</b></td>`
      + `<td><span class="side-${side === "SHORT" ? "short" : "long"}">${escapeHtml(side)}</span></td>`
      + `<td class="num">${escapeHtml(formatPrice(row.opening_high))}</td>`
      + `<td class="num">${escapeHtml(formatPrice(row.opening_low))}</td>`
      + `<td class="num">${escapeHtml(formatPrice(row.last_price))}</td>`
      + `<td class="num">${age === null ? "—" : `${age.toFixed(1)}s`}</td>`
      + `<td><span class="${stateClass}">${escapeHtml(humanize(stateName))}</span></td>`
      + `</tr>`;
  }).join("") : '<tr><td class="empty" colspan="7">Lock and map a session CSV to monitor ORB.</td></tr>';
}

function describeEvent(event) {
  const detail = event.detail && typeof event.detail === "object" ? event.detail : {};
  switch (event.event_type) {
    case "ORDER_INTENT": {
      const parts = [detail.intent_type, detail.symbol, detail.status].filter(Boolean);
      if (detail.reason) parts.push(detail.reason);
      if (Array.isArray(detail.failed_gates) && detail.failed_gates.length) {
        parts.push(`gates: ${detail.failed_gates.join(", ")}`);
      }
      if (detail.broker_status) parts.push(`broker ${detail.broker_status}`);
      if (detail.manual_action_required) parts.push("manual action");
      return parts.join(" · ");
    }
    case "CSV_LOCKED":
      return `${detail.symbols ?? 0} symbols locked · SHA ${String(detail.sha256 || "").slice(0, 12)}…`;
    case "MAPPING_REFRESHED":
      return `${detail.mapped_symbols ?? 0} symbols mapped · SHA ${String(detail.sha256 || "").slice(0, 12)}…`;
    case "LIVE_SWITCH":
      return `Live switch ${detail.enabled ? "ON" : "OFF"}`;
    case "POSITION_OPENED":
      return `${detail.direction || ""} ${detail.symbol || ""} × ${detail.quantity ?? "—"} @ ${detail.average_fill ?? "—"}`;
    case "POSITION_CLOSED":
      return `${detail.direction || ""} ${detail.symbol || ""} × ${detail.quantity ?? "—"} exit ${detail.exit_price ?? "—"} · P&L ${detail.realized_pnl ?? "—"} · ${detail.reason || ""}`;
    case "POSITION_PARTIAL_EXIT":
      return `${detail.direction || ""} ${detail.symbol || ""} partial exit ${detail.exit_quantity ?? "—"} · remaining ${detail.remaining_quantity ?? "—"} · P&L ${detail.realized_pnl ?? "—"}`;
    case "MANUAL_CLOSE_REQUESTED":
      return `${detail.symbol || ""} × ${detail.quantity ?? "—"} routed to Dhan`;
    case "MANUAL_CLOSE_DISPATCHED":
      return `${detail.symbol || ""} · ${detail.status || ""} · awaiting broker reconciliation`;
    case "MANUAL_CLOSE_BLOCKED":
      return `${detail.symbol || ""} · blocked: ${(Array.isArray(detail.failed_gates) && detail.failed_gates.join(", ")) || "readiness gates"}`;
    case "MANUAL_CLOSE_REJECTED":
      return `${detail.symbol || ""} · broker rejected; position retained`;
    case "MANUAL_CLOSE_UNKNOWN":
      return `${detail.symbol || ""} · submission unknown; reconciliation required`;
    case "SELECTION_UNLOCKED":
      return "Session list unlocked";
    case "SELECTION_RESET":
      return "Session list reset";
    case "SELECTION_RESET_SKIPPED":
      return `Scheduled reset skipped · ${detail.outcome || ""}`;
    default: {
      const raw = Object.keys(detail).length ? JSON.stringify(detail) : "";
      return raw.length > 140 ? `${raw.slice(0, 140)}…` : raw;
    }
  }
}

function renderEvents() {
  const events = Array.isArray(state.events) ? state.events : [];
  $("updatedAt").textContent = `Updated ${String(state.server_time || "").slice(11, 19)} IST`;
  $("events").innerHTML = events.length ? events.map(event =>
    `<li><span class="event-time">${escapeHtml(formatEventTime(event.created_at))}</span>`
    + `<span><strong>${escapeHtml(humanize(event.event_type || "EVENT"))}</strong> `
    + `${escapeHtml(describeEvent(event))}</span></li>`
  ).join("") : "<li>No events recorded for this session.</li>";
}

function renderStatusMessages() {
  const liveOn = Boolean(state && state.live_switch);
  const selection = (state && state.selection) || {};
  const rows = selectedRows();
  if (liveOn) {
    $("csvStatus").textContent = "LIVE ON — turn LIVE OFF before changing the stock list.";
  } else if (notices.csv) {
    $("csvStatus").textContent = notices.csv;
  } else if (selection.locked) {
    $("csvStatus").textContent = `Session list locked · ${rows.length} symbols · mapping refreshes keep history.`;
  } else {
    $("csvStatus").textContent = "Up to 500 symbols; any mix of LONG and SHORT.";
  }
  if (liveOn) {
    $("settingsStatus").textContent = "LIVE ON — turn LIVE OFF to edit strategy & risk settings.";
  } else {
    $("settingsStatus").textContent = notices.settings;
  }
  renderPositionNote();
}

function renderAll() {
  renderTopbar();
  renderReadiness();
  renderLiveControl();
  renderPreparationControls();
  renderSelectionGroups();
  renderSettings();
  renderMetrics();
  renderPositions();
  renderBlotter();
  renderHistory();
  renderEquityChart();
  renderMappingMonitor();
  renderOrbMonitor();
  renderEvents();
  renderStatusMessages();
}

async function refresh() {
  if (refreshInFlight) return;
  refreshInFlight = true;
  try {
    state = await api("/api/state");
    renderAll();
  } catch (error) {
    $("readinessTitle").textContent = "Service unavailable";
    $("readinessText").textContent = error.message;
  } finally {
    refreshInFlight = false;
  }
}

async function setLive() {
  if (!state || refreshInFlight) return;
  const enabled = !state.live_switch;
  if (enabled && !confirm("Enable live Dhan order execution? This can place real orders in your account.")) return;
  const button = $("liveGate");
  button.disabled = true;
  try {
    await api("/api/live/control", {
      method: "PUT", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled })
    });
    if (enabled) { notices.csv = ""; notices.settings = ""; }
    await refresh();
  } catch (error) {
    $("readinessText").textContent = error.message;
  } finally {
    if (state) renderLiveControl();
  }
}

function openCloseDialog(position) {
  pendingClose = position;
  const exit = position.exit_intent || null;
  const exitNote = exit
    ? ` Previous exit status: ${humanize(String(exit.status || "UNKNOWN"))}.`
    : "";
  const text = `Submit a real market exit for ${position.symbol} (${position.direction}, qty ${position.quantity}) to Dhan.`
    + ` The position is NOT removed locally until Dhan confirms a terminal fill and reconciliation archives it.${exitNote}`;
  $("closeDialogText").textContent = text;
  const confirmButton = $("closeConfirm");
  confirmButton.disabled = false;
  confirmButton.textContent = "Submit exit order";
  const dialog = $("closeDialog");
  if (typeof dialog.showModal === "function") {
    dialog.showModal();
  } else if (window.confirm(text)) {
    confirmClose();
  } else {
    pendingClose = null;
  }
}

async function confirmClose() {
  if (!pendingClose || closeSubmitting) return;
  const position = pendingClose;
  closeSubmitting = true;
  const confirmButton = $("closeConfirm");
  confirmButton.disabled = true;
  confirmButton.textContent = "Submitting…";
  const dialog = $("closeDialog");
  try {
    const result = await api(`/api/positions/${encodeURIComponent(position.position_id)}/close`, {
      method: "POST"
    });
    notices.positions = `${position.symbol}: ${result.message || `exit ${humanize(result.status)} — awaiting broker confirmation`}`;
  } catch (error) {
    notices.positions = `${position.symbol}: ${error.message}`;
  } finally {
    closeSubmitting = false;
    pendingClose = null;
    confirmButton.disabled = false;
    confirmButton.textContent = "Submit exit order";
    if (dialog.open) dialog.close();
    renderStatusMessages();
    await refresh();
  }
}

$("csvFile").addEventListener("change", async event => {
  const file = event.target.files && event.target.files[0];
  if (!file) return;
  try {
    $("csvInput").value = await file.text();
    csvDirty = true;
    notices.csv = `Loaded ${file.name}. Review and lock the session list.`;
  } catch (error) {
    notices.csv = error.message;
  }
  renderStatusMessages();
});

$("csvInput").addEventListener("input", () => { csvDirty = true; });

$("lockList").addEventListener("click", async () => {
  try {
    const result = await api("/api/csv/lock", {
      method: "POST", headers: { "Content-Type": "text/csv" }, body: $("csvInput").value
    });
    csvDirty = false;
    notices.csv = `List locked · SHA-256 ${String(result.sha256 || "").slice(0, 16)}…`
      + ` · mapping ${result.mapping_ready ? "ready" : "partial"}`;
    await refresh();
  } catch (error) {
    notices.csv = error.message;
    renderStatusMessages();
  }
});

$("unlockList").addEventListener("click", async () => {
  if (!confirm("Unlock the stock list? The Dhan quote feed will stop until the replacement list is locked and mapped.")) return;
  try {
    await api("/api/csv/unlock", { method: "POST" });
    notices.csv = "List unlocked. Edit the CSV, then lock it again.";
    await refresh();
  } catch (error) {
    notices.csv = error.message;
    renderStatusMessages();
  }
});

$("resetList").addEventListener("click", async () => {
  if (!confirm("Reset today’s stock list and mapping? Trading history is retained.")) return;
  try {
    await api("/api/csv/reset", { method: "POST" });
    $("csvInput").value = "";
    csvDirty = false;
    notices.csv = "Today’s list reset.";
    await refresh();
  } catch (error) {
    notices.csv = error.message;
    renderStatusMessages();
  }
});

$("refreshMapping").addEventListener("click", async () => {
  try {
    const result = await api("/api/mapping/refresh", { method: "POST" });
    notices.csv = `${Object.keys(result.mapping || {}).length} exact Dhan mappings refreshed`
      + ` · feed ${humanize(result.feed_state).toLowerCase()}`;
    await refresh();
  } catch (error) {
    notices.csv = error.message;
    renderStatusMessages();
  }
});

$("sizeMode").addEventListener("change", syncSettingControls);
$("stopMode").addEventListener("change", syncSettingControls);
$("settingsForm").addEventListener("input", () => { settingsDirty = true; });
$("settingsForm").addEventListener("change", () => { settingsDirty = true; });

$("settingsForm").addEventListener("submit", async event => {
  event.preventDefault();
  if (state && state.live_switch) return;
  const payload = {
    size_mode: $("sizeMode").value,
    quantity: Number($("quantity").value),
    capital_per_stock: String($("capital").value || "100000"),
    trigger_mode: $("triggerMode").value,
    stop_mode: $("stopMode").value,
    stop_percent: String($("stopPercent").value || "1"),
    eod_time: $("eodTime").value
  };
  const saveButton = $("settingsSave");
  saveButton.disabled = true;
  try {
    const result = await api("/api/settings", {
      method: "PUT", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    notices.settings = result.saved ? "Settings saved." : "Settings not saved.";
    settingsDirty = false;
    if (result.settings) lastSettingsKey = JSON.stringify(result.settings);
    await refresh();
  } catch (error) {
    notices.settings = error.message;
    renderStatusMessages();
  } finally {
    syncSettingControls();
  }
});

$("positionsRows").addEventListener("click", event => {
  const button = event.target.closest("button[data-close-id]");
  if (!button || button.disabled || !state) return;
  const positionId = button.getAttribute("data-close-id");
  const position = (state.positions || []).find(row => String(row.position_id) === positionId);
  if (position) openCloseDialog(position);
});

$("tabOrders").addEventListener("click", () => { blotterTab = "orders"; renderBlotter(); });
$("tabFills").addEventListener("click", () => { blotterTab = "fills"; renderBlotter(); });

$("closeCancel").addEventListener("click", () => {
  if (!closeSubmitting) {
    pendingClose = null;
    $("closeDialog").close();
  }
});
$("closeConfirm").addEventListener("click", confirmClose);
$("closeDialog").addEventListener("click", event => {
  if (event.target === $("closeDialog") && !closeSubmitting) {
    pendingClose = null;
    $("closeDialog").close();
  }
});
$("closeDialog").addEventListener("close", () => {
  if (!closeSubmitting) pendingClose = null;
});
$("liveGate").addEventListener("click", setLive);
$("logout").addEventListener("click", async () => {
  try { await api("/api/auth/logout", { method: "POST" }); }
  finally { location.assign("/login"); }
});

refresh();
setInterval(refresh, 5000);
