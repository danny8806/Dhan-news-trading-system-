"use strict";

/* Dhan Live Desk — dashboard controller.
   Safety rules mirror the backend: the UI never removes a position after a
   manual exit, CSV/settings edits are locked while LIVE is armed, and every
   change is re-read from /api/state after the API confirms it. */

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
  market_window: "Selected ORB entry window",
  live_switch: "LIVE switch"
};
const FAILED_EXIT_STATUSES = new Set(["REJECTED", "EXIT_FAILED", "BLOCKED_BEFORE_SEND"]);
const BAD_ORDER_STATUSES = new Set([
  "REJECTED", "EXIT_FAILED", "BLOCKED_BEFORE_SEND", "CANCELLED", "EXPIRED"
]);
const GOOD_ORDER_STATUSES = new Set(["FILLED", "ACKNOWLEDGED"]);
const PENDING_ORDER_STATUSES = new Set([
  "PENDING", "QUEUED", "SUBMITTED", "OPEN", "PARTIALLY_FILLED", "PARTIAL"
]);
const MONTHS_SHORT = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const MAX_CSV_BYTES = 64 * 1024;
const SYMBOL_PATTERN = /^[A-Z0-9&_-]{1,30}$/;
const EOD_PATTERN = /^(?:09:(?:1[7-9]|[2-5][0-9])|1[0-4]:[0-5][0-9]|15:(?:0[0-9]|1[0-7]))$/;
const POLL_INTERVAL_MS = 5000;
const READINESS_ICONS = {
  ready: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 4.5 6v5.5c0 4.4 3 8.1 7.5 9.5 4.5-1.4 7.5-5.1 7.5-9.5V6L12 3Z"/><path d="m8.5 12 2.4 2.4 4.6-4.8"/></svg>',
  partial: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 4.5 6v5.5c0 4.4 3 8.1 7.5 9.5 4.5-1.4 7.5-5.1 7.5-9.5V6L12 3Z"/><path d="M12 8v4.5"/><circle cx="12" cy="15.5" r=".9" fill="currentColor" stroke="none"/></svg>',
  blocked: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 4.5 6v5.5c0 4.4 3 8.1 7.5 9.5 4.5-1.4 7.5-5.1 7.5-9.5V6L12 3Z"/><path d="m9.2 9.4 5.6 5.2M14.8 9.4l-5.6 5.2"/></svg>'
};
const NAV_SECTIONS = ["overview", "positionsPanel", "analytics", "monitors", "blotter"];
const EVENT_CATEGORY = {
  ORDER_INTENT: "orders",
  MANUAL_CLOSE_REQUESTED: "orders",
  MANUAL_CLOSE_DISPATCHED: "orders",
  MANUAL_CLOSE_BLOCKED: "orders",
  MANUAL_CLOSE_REJECTED: "orders",
  MANUAL_CLOSE_UNKNOWN: "orders",
  POSITION_OPENED: "trades",
  POSITION_CLOSED: "trades",
  POSITION_PARTIAL_EXIT: "trades"
};

let state = null;
let refreshInFlight = false;
let refreshQueued = false;
let connected = true;
let everConnected = false;
let lastSuccessAt = null;

let settingsHydrated = false;
let settingsDirty = false;
let settingsSaving = false;
let lastSettingsKey = "";

let csvDirty = false;
let csvBusy = false;
let liveBusy = false;

let blotterTab = "orders";
let blotterSearch = "";
let activityFilter = "all";
let equityRange = "all";

let pendingClose = null;
let closeSubmitting = false;
let confirmRequest = null;
let confirmSubmitting = false;

const notices = { csv: null, settings: null, positions: null };
let chartGeometry = null;

/* ── Generic helpers ─────────────────────────────────── */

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
  if (value === null || value === undefined || typeof value === "boolean") return "—";
  // Price strings come from exact Decimal API fields. Never use Number or
  // fixed precision here: a sub-paise local stop must stay visible unchanged.
  const match = String(value).trim().match(/^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/);
  if (!match) return "—";
  const exponent = Number(match[4] || 0);
  if (!Number.isInteger(exponent) || Math.abs(exponent) > 1000) return "—";
  const digits = match[2] + (match[3] || "");
  const point = match[2].length + exponent;
  let whole, fraction;
  if (point <= 0) {
    whole = "0";
    fraction = "0".repeat(-point) + digits;
  } else if (point >= digits.length) {
    whole = digits + "0".repeat(point - digits.length);
    fraction = "";
  } else {
    whole = digits.slice(0, point);
    fraction = digits.slice(point);
  }
  whole = whole.replace(/^0+(?=\d)/, "");
  if (whole.length > 3) {
    const leading = whole.slice(0, -3).replace(/\B(?=(\d{2})+(?!\d))/g, ",");
    whole = leading + "," + whole.slice(-3);
  }
  return match[1] + whole + "." + fraction.padEnd(2, "0");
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

function formatCompactMoney(value) {
  const parsed = numeric(value);
  if (parsed === null) return "—";
  const sign = parsed < 0 ? "-" : parsed > 0 ? "+" : "";
  const absolute = Math.abs(parsed);
  if (absolute >= 100000) return `${sign}₹${(absolute / 100000).toFixed(2)}L`;
  if (absolute >= 10000) return `${sign}₹${(absolute / 1000).toFixed(0)}k`;
  if (absolute >= 1000) return `${sign}₹${(absolute / 1000).toFixed(1)}k`;
  return `${sign}₹${absolute.toFixed(0)}`;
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

function formatClockFromMs(ms) {
  const date = new Date(ms);
  if (Number.isNaN(date.getTime())) return "—";
  return date.toLocaleTimeString("en-IN", {
    hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit",
    timeZone: "Asia/Kolkata"
  });
}

function formatDateShort(value) {
  const raw = String(value || "");
  const match = /^(\d{4})-(\d{2})-(\d{2})/.exec(raw);
  if (!match) return raw || "—";
  const month = MONTHS_SHORT[Number(match[2]) - 1] || match[2];
  return `${match[3]} ${month}`;
}

function selectedRows() {
  const selection = (state && state.selection) || {};
  return Array.isArray(selection.selection) ? selection.selection : [];
}

function setNotice(key, text, tone = "neutral") {
  notices[key] = text ? { text: String(text), tone } : null;
}

function applyHelperTone(element, baseClass, tone) {
  const toneClass = tone === "error" ? " is-error"
    : tone === "success" ? " is-success"
    : tone === "warning" ? " is-warning" : "";
  element.className = baseClass + toneClass;
}

async function api(url, options = {}) {
  const response = await fetch(url, {
    credentials: "same-origin", cache: "no-store", ...options
  });
  if (response.status === 401) {
    location.assign("/login");
    const error = new Error("Sign in required");
    error.status = 401;
    throw error;
  }
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = body && body.detail !== undefined ? body.detail : body;
    const message = typeof detail === "string" && detail
      ? detail
      : detail && typeof detail === "object" ? JSON.stringify(detail) : "Request failed";
    const error = new Error(message);
    error.status = response.status;
    error.body = body;
    throw error;
  }
  return body;
}

/* ── Toasts ──────────────────────────────────────────── */

function toast(message, tone = "info", { duration = 5200 } = {}) {
  const stack = $("toastStack");
  if (!stack) return;
  const item = document.createElement("div");
  item.className = `toast toast-${tone}`;
  item.setAttribute("role", tone === "error" ? "alert" : "status");

  const icon = document.createElement("span");
  icon.className = "toast-icon";
  icon.setAttribute("aria-hidden", "true");
  icon.textContent = tone === "success" ? "✓" : tone === "error" || tone === "warning" ? "!" : "i";

  const text = document.createElement("span");
  text.className = "toast-text";
  text.textContent = String(message);

  const close = document.createElement("button");
  close.type = "button";
  close.className = "toast-close";
  close.setAttribute("aria-label", "Dismiss notification");
  close.textContent = "×";

  item.append(icon, text, close);
  stack.appendChild(item);
  while (stack.children.length > 4) stack.firstElementChild.remove();

  let timer = null;
  const remove = () => {
    if (!item.isConnected) return;
    if (timer) clearTimeout(timer);
    item.classList.add("is-leaving");
    setTimeout(() => item.remove(), 190);
  };
  close.addEventListener("click", remove);
  if (duration > 0) timer = setTimeout(remove, duration);
}

/* ── Connection state ────────────────────────────────── */

function renderConnectionState(ok, error) {
  const wasDisconnected = !connected;
  connected = ok;
  const banner = $("connectionBanner");
  const cluster = document.querySelector(".status-cluster");
  banner.classList.toggle("hidden", ok);
  if (cluster) cluster.classList.toggle("is-stale", !ok);
  if (!ok) {
    let copy = "Unable to reach the desk service. Retrying every 5 seconds.";
    if (state && lastSuccessAt) {
      copy = `Showing last known state from ${formatClockFromMs(lastSuccessAt)} IST. Retrying every 5 seconds.`;
      if (error && error.message) copy += ` (${error.message})`;
    } else if (error && error.message) {
      copy = `Unable to reach the desk service: ${error.message}. Retrying every 5 seconds.`;
    }
    $("connectionBannerText").textContent = copy;
  } else if (wasDisconnected && everConnected) {
    toast("Connection restored — dashboard state is live again.", "success");
  }
  if (ok) everConnected = true;
}

/* ── Top bar ─────────────────────────────────────────── */

function renderTopbar() {
  if (!state) return;
  const auth = state.dhan_auth || {};
  const feed = state.market_feed || {};
  const authState = String(auth.state || "UNKNOWN");
  $("dhanStatus").textContent = authState === "AUTHENTICATED"
    ? "Dhan authenticated" : `Dhan ${humanize(authState).toLowerCase()}`;
  $("dhanDot").className = "dot " + (authState === "AUTHENTICATED" ? "good"
    : authState === "FAILED" ? "bad" : "");
  $("dhanPill").title = `Dhan authentication: ${humanize(authState)}`;

  const feedState = String(feed.state || "WAITING");
  $("feedStatus").textContent = `Feed ${humanize(feedState).toLowerCase()}`;
  $("feedDot").className = "dot " + (feedState === "CONNECTED" ? "good"
    : feedState === "ERROR" || feedState === "DISCONNECTED" ? "bad" : "");
  $("feedPill").title = `Market feed: ${humanize(feedState)}`;

  const orderState = String(state.order_update_state || "NOT_CONFIGURED");
  $("orderStatus").textContent = `Orders ${humanize(orderState).toLowerCase()}`;
  $("orderDot").className = "dot " + (orderState === "CONNECTED" ? "good"
    : orderState === "ERROR" || orderState === "DISCONNECTED" ? "bad" : "");
  $("orderPill").title = `Order update feed: ${humanize(orderState)}`;

  const clock = String(state.server_time || "").slice(11, 16);
  $("clockStatus").textContent = `${state.session_date || "—"} · ${clock || "--:--"} IST`;
}

/* ── Readiness & live control ────────────────────────── */

function setGateState(id, ok, blockedLabel = "WAIT") {
  const element = $(id);
  if (!element) return;
  element.textContent = ok ? "READY" : blockedLabel;
  element.className = "gate-state " + (ok ? "is-ok" : blockedLabel === "BLOCKED" ? "is-error" : "is-wait");
}

function renderReadiness() {
  if (!state) return;
  const readiness = state.readiness || {};
  const entryFailed = REQUIRED_ENTRY_GATES.filter(key => readiness[key] !== true)
    .map(key => GATE_LABELS[key] || key);
  const exitFailed = REQUIRED_EXIT_GATES.filter(key => readiness[key] !== true)
    .map(key => GATE_LABELS[key] || key);
  const entryReady = state.entry_ready === true;
  const exitReady = state.exit_ready === true;
  const liveOn = Boolean(state.live_switch);

  $("readinessTitle").textContent = entryReady ? "Entries ready" : "Entries blocked";
  let text;
  if (entryReady) {
    text = "Every required entry gate passed. Exits are broker-routed and reconciled against Dhan books.";
  } else if (!readiness.live_switch) {
    text = "LIVE switch is OFF.";
    const others = entryFailed.filter(label => label !== GATE_LABELS.live_switch);
    if (others.length) text += ` Still waiting on: ${others.join(", ")}.`;
  } else {
    text = `Waiting on: ${entryFailed.join(", ") || "readiness gates"}.`;
  }
  text += exitReady
    ? " Exit path ready."
    : ` Exits blocked by: ${exitFailed.join(", ") || "Dhan login / ledger health"}.`;
  $("readinessText").textContent = text;

  const mode = entryReady && exitReady ? "is-ready" : entryReady || !liveOn ? "is-partial" : "is-blocked";
  $("readinessCard").className = "readiness-card " + mode;
  $("readinessIcon").innerHTML = mode === "is-ready"
    ? READINESS_ICONS.ready : mode === "is-blocked" ? READINESS_ICONS.blocked : READINESS_ICONS.partial;

  const mm = state.mapping_monitor || {};
  $("mappingState").textContent = `${mm.mapped_count || 0}/${mm.selected_count || 0} symbols mapped`
    + (mm.mapping_complete ? " · exact Dhan IDs" : " · waiting for complete mapping");
  setGateState("mappingGateState", readiness.mapping_fresh === true, "WAIT");

  const rangesReady = mm.opening_ranges_ready || 0;
  const selected = mm.selected_count || 0;
  const orb = state.orb_monitor || {};
  const orbMinutes = Number(orb.orb_minutes || state.settings?.orb_minutes || 1);
  const readyAfter = orb.opening_candle_ready_after || `09:${String(15 + orbMinutes).padStart(2, "0")}`;
  $("rangeState").textContent = selected
    ? `${rangesReady}/${selected} opening ranges ready · first ${orbMinutes} minute${orbMinutes === 1 ? "" : "s"} · entries after ${readyAfter} IST`
    : "No session symbols mapped yet";
  setGateState("rangeGateState", readiness.opening_candle_complete === true, "WAIT");

  const feed = state.market_feed || {};
  const age = numeric(feed.last_tick_age_seconds);
  $("feedState").textContent = `Feed ${humanize(feed.state || "WAITING").toLowerCase()}`
    + (age !== null ? ` · last tick ${age.toFixed(1)}s ago` : " · no accepted tick yet")
    + ` · entry window ${readiness.market_window ? "OPEN" : "CLOSED"}`;
  setGateState("feedGateState", readiness.market_feed_fresh === true, "WAIT");
  const windowLabel = $("entryWindowLabel");
  if (windowLabel) windowLabel.textContent = `Entry window · ${orb.entry_window_start || readyAfter}–${orb.entry_window_end || "09:30"} IST`;

  const authState = String((state.dhan_auth || {}).state || "UNKNOWN");
  $("runtimeState").textContent = `${state.execution_runtime === "CONNECTED" ? "Runtime connected" : "Runtime not connected"}`
    + ` · Dhan ${humanize(authState).toLowerCase()}`
    + ` · ledger ${readiness.ledger_healthy ? "healthy" : "unavailable"}`;
  setGateState("runtimeGateState",
    state.execution_runtime === "CONNECTED" && readiness.dhan_authenticated === true
      && readiness.ledger_healthy === true, "BLOCKED");

  const brokerFresh = readiness.broker_books_fresh === true;
  $("exitState").textContent = exitReady
    ? `Exits ready · broker books ${brokerFresh ? "fresh" : "awaiting refresh"} · manual exits require reconciliation`
    : `Exits blocked by: ${exitFailed.join(", ") || "readiness"}`;
  setGateState("exitGateState", exitReady, "BLOCKED");
}

function renderLiveControl() {
  const button = $("liveGate");
  if (!button || !state) return;
  const on = Boolean(state.live_switch);
  const label = button.querySelector(".switch-copy strong");
  button.disabled = liveBusy;
  button.className = "live-switch " + (on ? "is-on" : "is-off");
  button.setAttribute("aria-pressed", String(on));
  button.setAttribute("aria-label", "Toggle live trading");
  button.title = liveBusy
    ? "Updating live switch…"
    : on ? "Click to turn LIVE trading OFF"
    : "Arm live trading; entries still require every readiness gate and exits require Dhan login + ledger health";
  if (label) label.textContent = liveBusy
    ? (on ? "LIVE ON…" : "LIVE OFF…") : on ? "LIVE ON" : "LIVE OFF";
}

/* ── CSV selection editor ────────────────────────────── */

function parseCsvRows(raw) {
  const text = String(raw ?? "").replace(/^\uFEFF/, "");
  const rows = [];
  let row = [];
  let field = "";
  let inQuotes = false;
  let justClosed = false;
  let i = 0;
  const endField = () => { row.push(field); field = ""; justClosed = false; };
  const endRow = () => { endField(); rows.push(row); row = []; };
  while (i < text.length) {
    const ch = text[i];
    if (inQuotes) {
      if (ch === '"') {
        if (text[i + 1] === '"') { field += '"'; i += 2; continue; }
        inQuotes = false; justClosed = true; i += 1; continue;
      }
      field += ch; i += 1; continue;
    }
    if (justClosed) {
      if (ch === ",") { endField(); i += 1; continue; }
      if (ch === "\r" || ch === "\n") {
        if (ch === "\r" && text[i + 1] === "\n") i += 1;
        endRow(); i += 1; continue;
      }
      throw new Error("CSV syntax is invalid");
    }
    if (ch === '"') {
      if (field.length !== 0) throw new Error("CSV syntax is invalid");
      inQuotes = true; i += 1; continue;
    }
    if (ch === ",") { endField(); i += 1; continue; }
    if (ch === "\r" || ch === "\n") {
      if (ch === "\r" && text[i + 1] === "\n") i += 1;
      endRow(); i += 1; continue;
    }
    field += ch; i += 1;
  }
  if (inQuotes) throw new Error("CSV syntax is invalid");
  endRow();
  return rows.filter(cells => cells.some(cell => cell.trim() !== ""));
}

function validateCsvText(raw) {
  const textValue = String(raw ?? "");
  const emptyCounts = { rows: 0, long: 0, short: 0 };
  const byteLength = new TextEncoder().encode(textValue).length;
  if (!textValue.trim()) {
    return { status: "empty", message: "Paste CSV rows or upload a file.", counts: emptyCounts };
  }
  if (byteLength > MAX_CSV_BYTES) {
    return { status: "error", message: "CSV must be valid text no larger than 64 KB", counts: emptyCounts };
  }
  let parsed;
  try {
    parsed = parseCsvRows(textValue);
  } catch (_) {
    return { status: "error", message: "CSV syntax is invalid", counts: emptyCounts };
  }
  const header = parsed.length ? parsed[0].map(cell => cell.trim().toLowerCase()) : [];
  if (header.length !== 2 || header[0] !== "symbol" || header[1] !== "direction") {
    return { status: "error", message: "CSV header must be symbol,direction", counts: emptyCounts };
  }
  const data = parsed.slice(1);
  const counts = { rows: data.length, long: 0, short: 0 };
  for (const row of data) {
    if (row.length !== 2) continue;
    const dir = row[1].trim().toUpperCase();
    if (dir === "LONG") counts.long += 1;
    else if (dir === "SHORT") counts.short += 1;
  }
  if (data.length < 1 || data.length > 500) {
    return { status: "error", message: "CSV must contain 1 to 500 symbols", counts };
  }
  const seen = new Set();
  for (let i = 0; i < data.length; i += 1) {
    const line = i + 2;
    const row = data[i];
    if (row.length !== 2) {
      return { status: "error", message: `CSV row ${line} must contain symbol,direction`, counts };
    }
    const symbol = row[0].trim().toUpperCase();
    const direction = row[1].trim().toUpperCase();
    if (!SYMBOL_PATTERN.test(symbol)) {
      return { status: "error", message: `CSV row ${line} has an invalid symbol`, counts };
    }
    if (direction !== "LONG" && direction !== "SHORT") {
      return { status: "error", message: `CSV row ${line} direction must be LONG or SHORT`, counts };
    }
    if (seen.has(symbol)) {
      return { status: "error", message: `CSV repeats ${symbol}`, counts };
    }
    seen.add(symbol);
  }
  return {
    status: "valid",
    message: `${data.length} valid row${data.length === 1 ? "" : "s"} · Dhan universe verified on lock`,
    counts
  };
}

function csvStatsHtml(counts) {
  if (!counts.rows) return '<span class="stat-chip">No rows</span>';
  const parts = [`<span class="stat-chip">${counts.rows} row${counts.rows === 1 ? "" : "s"}</span>`];
  if (counts.long) parts.push(`<span class="stat-chip stat-long"><i></i>${counts.long} long</span>`);
  if (counts.short) parts.push(`<span class="stat-chip stat-short"><i></i>${counts.short} short</span>`);
  return parts.join("");
}

function renderCsvEditorState() {
  if (!state) return;
  const liveOn = false;
  const selection = state.selection || {};
  const locked = Boolean(selection.locked);
  const input = $("csvInput");
  const info = validateCsvText(input.value);
  $("csvStats").innerHTML = csvStatsHtml(info.counts);

  const mode = $("csvEditorMode");
  if (locked) {
    mode.textContent = "Locked";
    mode.className = "editor-mode is-locked";
  } else if (liveOn) {
    mode.textContent = "Read-only · LIVE ON";
    mode.className = "editor-mode is-locked";
  } else {
    mode.textContent = csvDirty ? "Editing" : "Editable";
    mode.className = "editor-mode";
  }

  const validation = $("csvValidation");
  let message;
  let toneClass;
  if (info.status === "error") {
    message = info.message;
    toneClass = "is-error";
  } else if (locked) {
    message = info.status === "valid"
      ? `Locked · ${info.counts.rows} symbol${info.counts.rows === 1 ? "" : "s"} in this session`
      : info.message;
    toneClass = info.status === "valid" ? "is-ok" : "is-empty";
  } else if (liveOn) {
    message = info.status === "empty"
      ? "LIVE ON — turn LIVE OFF before editing the CSV."
      : `${info.message} · read-only while LIVE ON`;
    toneClass = "is-empty";
  } else {
    message = info.message;
    toneClass = info.status === "valid" ? "is-ok" : info.status === "empty" ? "is-empty" : "is-error";
  }
  validation.textContent = message;
  validation.className = "csv-validation " + toneClass;
}

function renderPreparationControls() {
  if (!state) return;
  const selection = state.selection || {};
  const locked = Boolean(selection.locked);
  const rows = selectedRows();
  const input = $("csvInput");

  input.disabled = locked;
  $("csvFile").disabled = locked;
  $("csvFileLabel").classList.toggle("is-disabled", locked);
  $("csvFileLabel").setAttribute("aria-disabled", String(locked));

  const csvText = rows.length
    ? "symbol,direction\n" + rows.map(row => `${row.symbol},${row.direction}`).join("\n")
    : "";
  if (locked) {
    if (input.value !== csvText) input.value = csvText;
    csvDirty = false;
  } else if (!csvDirty && rows.length && !input.value.trim()) {
    input.value = csvText;
  }

  const info = validateCsvText(input.value);
  $("lockList").disabled = locked || csvBusy || info.status !== "valid";
  $("unlockList").disabled = !locked || csvBusy;
  $("resetList").disabled = !rows.length || csvBusy;
  $("refreshMapping").disabled = !locked || csvBusy;

  const listState = $("listState");
  listState.textContent = locked ? "Session list locked"
    : rows.length ? "List unlocked · edit CSV" : "Waiting for CSV";
  listState.className = "pill" + (locked ? " pill-accent" : "");

  renderCsvEditorState();
}

function renderSelectionGroups() {
  if (!state) return;
  const selection = state.selection || {};
  const mapping = selection.mapping && typeof selection.mapping === "object" ? selection.mapping : {};
  const rows = selectedRows();
  for (const [target, side, countId] of [["longRows", "LONG", "longCount"], ["shortRows", "SHORT", "shortCount"]]) {
    const chosen = rows.filter(row => String(row.direction || "").toUpperCase() === side);
    $(countId).textContent = String(chosen.length);
    $(target).innerHTML = chosen.length ? chosen.map(row => {
      const entry = mapping[row.symbol] || {};
      const securityId = entry.security_id || "";
      return `<tr>`
        + `<td><span class="symbol-name">${escapeHtml(row.symbol)}</span></td>`
        + `<td><span class="mono">${escapeHtml(securityId || "—")}</span></td>`
        + `<td><span class="badge ${securityId ? "badge-ok" : "badge-warn"}">${securityId ? "Mapped" : "Pending"}</span></td>`
        + `</tr>`;
    }).join("") : `<tr><td class="empty" colspan="3">No ${side.toLowerCase()} symbols locked.</td></tr>`;
  }
}

/* ── Strategy & risk settings ────────────────────────── */

function readSettingsForm() {
  const checked = (id) => Boolean($(id).checked);
  return {
    size_mode: $("sizeMode").value,
    quantity: $("quantity").value,
    capital_per_stock: $("capital").value,
    trigger_mode: $("triggerMode").value,
    orb_minutes: Number($("orbMinutes").value),
    trailing_candle_minutes: Number($("trailingCandleMinutes").value),
    fixed_stop_enabled: checked("fixedStopEnabled"),
    opposite_orb_stop_enabled: checked("oppositeOrbStopEnabled"),
    long_stop_percent: $("longStopPercent").value,
    short_stop_percent: $("shortStopPercent").value,
    trailing_stop_enabled: checked("trailingStopEnabled"),
    long_trail_percent: $("longTrailPercent").value,
    short_trail_percent: $("shortTrailPercent").value,
    trail_stage_enabled: checked("trailStageEnabled"),
    long_trail_stage2_percent: $("longTrailStage2Percent").value,
    short_trail_stage2_percent: $("shortTrailStage2Percent").value,
    trail_activation_percent: $("trailActivationPercent").value,
    trail_stage2_activation_percent: $("trailStage2ActivationPercent").value,
    trail_reference: $("trailReference").value,
    break_even_enabled: checked("breakEvenEnabled"),
    break_even_percent: $("breakEvenPercent").value,
    target_enabled: checked("targetEnabled"),
    target_percent: $("targetPercent").value,
    stop_mode: checked("fixedStopEnabled") ? "PERCENT" : checked("oppositeOrbStopEnabled") ? "ORB_HIGH_LOW" : "OFF",
    stop_percent: $("longStopPercent").value,
    eod_time: $("eodTime").value
  };
}

function validateSettingsValues(values) {
  if (!["QUANTITY", "CAPITAL"].includes(values.size_mode)) {
    return { ok: false, message: "size_mode must be QUANTITY or CAPITAL" };
  }
  const quantityRaw = String(values.quantity ?? "").trim();
  const quantity = Number(quantityRaw);
  if (!/^\d+$/.test(quantityRaw) || !Number.isInteger(quantity) || quantity < 1 || quantity > 100000) {
    return { ok: false, message: "quantity must be between 1 and 100000" };
  }
  const capitalRaw = String(values.capital_per_stock ?? "").trim();
  const capital = Number(capitalRaw);
  if (!capitalRaw || !Number.isFinite(capital) || capital <= 0) {
    return { ok: false, message: "capital_per_stock must be positive" };
  }
  if (!["SIGNAL_DIRECTION", "FIRST_CROSS_ANY_DIRECTION"].includes(values.trigger_mode)) {
    return { ok: false, message: "unsupported ORB trigger mode" };
  }
  if (![1, 2, 3, 5].includes(Number(values.orb_minutes))) return { ok: false, message: "Choose a 1, 2, 3 or 5 minute ORB" };
  if (![0, 1, 2, 3, 5].includes(Number(values.trailing_candle_minutes))) return { ok: false, message: "Choose a valid trailing candle interval" };
  const numericSettings = [
    ["long_stop_percent", .1, 20], ["short_stop_percent", .1, 20],
    ["long_trail_percent", .1, 20], ["short_trail_percent", .1, 20],
    ["long_trail_stage2_percent", .1, 20], ["short_trail_stage2_percent", .1, 20],
    ["trail_activation_percent", 0, 20], ["trail_stage2_activation_percent", .1, 20],
    ["break_even_percent", .1, 20], ["target_percent", .1, 20]
  ];
  for (const [key, min, max] of numericSettings) {
    const raw = String(values[key] ?? "").trim();
    const parsed = Number(raw);
    if (!raw || !Number.isFinite(parsed) || parsed < min || parsed > max) {
      return { ok: false, message: `${key} must be between ${min} and ${max}` };
    }
  }
  if (values.trail_stage_enabled && values.trailing_stop_enabled &&
      (Number(values.long_trail_stage2_percent) > Number(values.long_trail_percent) ||
       Number(values.short_trail_stage2_percent) > Number(values.short_trail_percent))) {
    return { ok: false, message: "Stage 2 trail must be no wider than Stage 1" };
  }
  if (values.trail_reference !== "CLOSE") return { ok: false, message: "Trailing uses completed candle closes" };
  if (!EOD_PATTERN.test(String(values.eod_time ?? ""))) {
    return { ok: false, message: "Exit time must be between 09:17 and 15:17 IST" };
  }
  return {
    ok: true,
    payload: {
      size_mode: values.size_mode,
      quantity,
      capital_per_stock: capitalRaw,
      trigger_mode: values.trigger_mode,
      orb_minutes: Number(values.orb_minutes),
      trailing_candle_minutes: Number(values.trailing_candle_minutes),
      fixed_stop_enabled: values.fixed_stop_enabled,
      opposite_orb_stop_enabled: values.opposite_orb_stop_enabled,
      long_stop_percent: String(values.long_stop_percent),
      short_stop_percent: String(values.short_stop_percent),
      trailing_stop_enabled: values.trailing_stop_enabled,
      long_trail_percent: String(values.long_trail_percent),
      short_trail_percent: String(values.short_trail_percent),
      trail_stage_enabled: values.trail_stage_enabled,
      long_trail_stage2_percent: String(values.long_trail_stage2_percent),
      short_trail_stage2_percent: String(values.short_trail_stage2_percent),
      trail_activation_percent: String(values.trail_activation_percent),
      trail_stage2_activation_percent: String(values.trail_stage2_activation_percent),
      trail_reference: values.trail_reference,
      break_even_enabled: values.break_even_enabled,
      break_even_percent: String(values.break_even_percent),
      target_enabled: values.target_enabled,
      target_percent: String(values.target_percent),
      stop_mode: values.stop_mode,
      stop_percent: String(values.long_stop_percent),
      eod_time: values.eod_time
    }
  };
}

function hydrateSettingsForm(saved) {
  $("sizeMode").value = String(saved.size_mode || "QUANTITY");
  $("quantity").value = String(saved.quantity ?? 2);
  $("capital").value = String(saved.capital_per_stock ?? "100000");
  $("triggerMode").value = String(saved.trigger_mode || "SIGNAL_DIRECTION");
  $("orbMinutes").value = String(saved.orb_minutes ?? 1);
  $("trailingCandleMinutes").value = String(saved.trailing_candle_minutes ?? 0);
  $("fixedStopEnabled").checked = saved.fixed_stop_enabled ?? saved.stop_mode === "PERCENT";
  $("oppositeOrbStopEnabled").checked = saved.opposite_orb_stop_enabled ?? saved.stop_mode === "ORB_HIGH_LOW";
  $("longStopPercent").value = String(saved.long_stop_percent ?? saved.stop_percent ?? "1");
  $("shortStopPercent").value = String(saved.short_stop_percent ?? saved.stop_percent ?? "1");
  $("trailingStopEnabled").checked = Boolean(saved.trailing_stop_enabled);
  $("longTrailPercent").value = String(saved.long_trail_percent ?? "1");
  $("shortTrailPercent").value = String(saved.short_trail_percent ?? "1");
  $("trailStageEnabled").checked = saved.trail_stage_enabled !== false;
  $("longTrailStage2Percent").value = String(saved.long_trail_stage2_percent ?? "0.5");
  $("shortTrailStage2Percent").value = String(saved.short_trail_stage2_percent ?? "0.5");
  $("trailActivationPercent").value = String(saved.trail_activation_percent ?? "0");
  $("trailStage2ActivationPercent").value = String(saved.trail_stage2_activation_percent ?? "1");
  $("trailReference").value = "CLOSE";
  $("breakEvenEnabled").checked = Boolean(saved.break_even_enabled);
  $("breakEvenPercent").value = String(saved.break_even_percent ?? "1");
  $("targetEnabled").checked = Boolean(saved.target_enabled);
  $("targetPercent").value = String(saved.target_percent ?? "1");
  $("eodTime").value = String(saved.eod_time || "15:00");
}

function settingsSummaryChips(saved) {
  const chips = [];
  const sizeMode = String(saved.size_mode || "QUANTITY");
  if (sizeMode === "CAPITAL") {
    const capital = numeric(saved.capital_per_stock);
    const digits = capital !== null && Math.abs(capital % 1) > 1e-9 ? 2 : 0;
    chips.push(`₹${formatNumber(capital, digits)} capital / stock`);
  } else {
    chips.push(`${escapeHtml(saved.quantity ?? "—")} qty / stock`);
  }
  const trigger = String(saved.trigger_mode || "SIGNAL_DIRECTION");
  chips.push(trigger === "FIRST_CROSS_ANY_DIRECTION" ? "First cross · either direction" : "Signal direction only");
  chips.push(`ORB · first ${escapeHtml(saved.orb_minutes ?? 1)} minute${Number(saved.orb_minutes ?? 1) === 1 ? "" : "s"}`);
  const trailInterval = Number(saved.trailing_candle_minutes || saved.orb_minutes || 1);
  chips.push(`Trail candles · ${trailInterval}m close`);
  if (saved.fixed_stop_enabled ?? saved.stop_mode === "PERCENT") chips.push(`Fixed SL · L ${escapeHtml(saved.long_stop_percent ?? saved.stop_percent ?? "—")}% / S ${escapeHtml(saved.short_stop_percent ?? saved.stop_percent ?? "—")}%`);
  if (saved.opposite_orb_stop_enabled ?? saved.stop_mode === "ORB_HIGH_LOW") chips.push("Opposite ORB stop");
  if (saved.trailing_stop_enabled) chips.push(`Trail · L ${escapeHtml(saved.long_trail_percent ?? "—")}% / S ${escapeHtml(saved.short_trail_percent ?? "—")}%`);
  if (saved.break_even_enabled) chips.push(`Breakeven · ${escapeHtml(saved.break_even_percent ?? "1")}%`);
  if (saved.target_enabled) chips.push(`Target · ${escapeHtml(saved.target_percent ?? "—")}%`);
  chips.push(`EOD exit · ${escapeHtml(saved.eod_time || "—")} IST`);
  return chips.map(text => `<span class="summary-chip">${text}</span>`).join("");
}

function updateSettingsActionState(liveOn = Boolean(state && state.live_switch)) {
  const validation = validateSettingsValues(readSettingsForm());
  const saveButton = $("settingsSave");
  const resetButton = $("settingsReset");
  saveButton.disabled = liveOn || settingsSaving || !settingsDirty || !validation.ok;
  resetButton.disabled = liveOn || settingsSaving || !settingsDirty;

  const badge = $("settingsDirtyBadge");
  let badgeText;
  let badgeClass;
  if (liveOn) { badgeText = "Locked · LIVE ON"; badgeClass = "is-locked"; }
  else if (settingsSaving) { badgeText = "Saving…"; badgeClass = "is-saving"; }
  else if (!settingsDirty) { badgeText = "Saved"; badgeClass = "is-saved"; }
  else if (!validation.ok) { badgeText = "Check values"; badgeClass = "is-error"; }
  else { badgeText = "Unsaved changes"; badgeClass = "is-dirty"; }
  badge.textContent = badgeText;
  badge.className = "settings-state " + badgeClass;
  saveButton.textContent = settingsSaving ? "Saving…" : "Save settings";

  const helper = $("settingsStatus");
  if (liveOn) {
    helper.textContent = "LIVE ON — turn LIVE OFF to edit strategy & risk settings.";
    applyHelperTone(helper, "helper", "warning");
  } else if (settingsSaving) {
    helper.textContent = "Saving strategy & risk settings…";
    applyHelperTone(helper, "helper", "neutral");
  } else if (settingsDirty && !validation.ok) {
    helper.textContent = validation.message;
    applyHelperTone(helper, "helper", "error");
  } else if (notices.settings) {
    helper.textContent = notices.settings.text;
    applyHelperTone(helper, "helper", notices.settings.tone);
  } else {
    helper.textContent = "";
    helper.className = "helper";
  }
}

function syncSettingControls() {
  const liveOn = Boolean(state && state.live_switch);
  const sizeMode = $("sizeMode").value;
  $("quantityWrap").classList.toggle("hidden", sizeMode !== "QUANTITY");
  $("capitalWrap").classList.toggle("hidden", sizeMode !== "CAPITAL");
  for (const element of $("settingsForm").querySelectorAll("input,select")) {
    element.disabled = liveOn || settingsSaving;
  }
  for (const input of $("settingsForm").querySelectorAll('.setting-toggle input[type="checkbox"]')) {
    input.closest(".setting-toggle").querySelector(".setting-toggle-state").textContent = input.checked ? "ON" : "OFF";
  }
  const dependent = {
    fixedStopEnabled: ["longStopPercent", "shortStopPercent"],
    trailingStopEnabled: ["trailingCandleMinutes", "longTrailPercent", "shortTrailPercent", "trailStageEnabled", "trailActivationPercent", "trailStage2ActivationPercent", "longTrailStage2Percent", "shortTrailStage2Percent", "trailReference"],
    breakEvenEnabled: ["breakEvenPercent"],
    targetEnabled: ["targetPercent"]
  };
  for (const [switchId, fieldIds] of Object.entries(dependent)) {
    for (const id of fieldIds) {
      const active = $(switchId).checked && (switchId !== "trailingStopEnabled" || !["trailStage2ActivationPercent", "longTrailStage2Percent", "shortTrailStage2Percent"].includes(id) || $("trailStageEnabled").checked);
      $(id).closest(".field").classList.toggle("is-inactive", !active);
    }
  }
  updateSettingsActionState(liveOn);
}

function settingsKey(settings) {
  const saved = settings && typeof settings === "object" ? settings : {};
  return JSON.stringify([
    "capital_per_stock", "eod_time", "quantity", "size_mode",
    "stop_mode", "stop_percent", "trigger_mode", "orb_minutes", "trailing_candle_minutes",
    "fixed_stop_enabled", "opposite_orb_stop_enabled", "long_stop_percent", "short_stop_percent",
    "trailing_stop_enabled", "long_trail_percent", "short_trail_percent", "trail_stage_enabled",
    "long_trail_stage2_percent", "short_trail_stage2_percent", "trail_activation_percent",
    "trail_stage2_activation_percent", "trail_reference", "break_even_enabled",
    "break_even_percent", "target_enabled", "target_percent"
  ].map(key => [key, saved[key] === undefined || saved[key] === null ? null : String(saved[key])]));
}

function renderSettings() {
  if (!state) return;
  const saved = state.settings || {};
  const key = settingsKey(saved);
  if (!settingsHydrated || !settingsDirty || key !== lastSettingsKey) {
    if (lastSettingsKey && key !== lastSettingsKey) notices.settings = null;
    hydrateSettingsForm(saved);
    settingsHydrated = true;
    lastSettingsKey = key;
    settingsDirty = false;
  }
  $("settingsSummary").innerHTML = settingsSummaryChips(saved);
  syncSettingControls();
}

/* ── KPI metrics ─────────────────────────────────────── */

function renderMetrics() {
  if (!state) return;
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
  const openFlag = $("metricOpenFlag");
  const openCard = $("cardOpen");
  const showStale = openCount > 0 && staleCount > 0;
  openFlag.classList.toggle("hidden", !showStale);
  openFlag.textContent = `${staleCount} stale mark${staleCount === 1 ? "" : "s"}`;
  openCard.classList.toggle("is-warning", openCount > 0 && (staleCount > 0 || metrics.open_pnl_complete === false));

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
      + (staleCount ? ` · ${staleCount} stale mark${staleCount === 1 ? "" : "s"}` : "")
      + (metrics.open_pnl_complete === false ? " · partial marks" : "");
  }

  $("metricPositions").textContent = String(openCount);
  const pendingExits = positions.filter(row => {
    const status = String((row.exit_intent || {}).status || "").toUpperCase();
    return status && !FAILED_EXIT_STATUSES.has(status);
  }).length;
  $("metricPositionsFoot").textContent = pendingExits
    ? `${pendingExits} exit order${pendingExits === 1 ? "" : "s"} awaiting confirmation`
    : "Broker-confirmed positions";

  const cumulative = numeric(metrics.cumulative_realized_pnl) ?? 0;
  $("metricCumulative").textContent = formatMoney(cumulative);
  $("metricCumulative").className = "metric-value " + pnlClass(cumulative);
  $("metricCumulativeFoot").textContent =
    `Durable ledger · ${metrics.closed_trades || 0} closed trade${Number(metrics.closed_trades || 0) === 1 ? "" : "s"} today`;
}

/* ── Open positions ──────────────────────────────────── */

function positionStateBadges(position) {
  const exit = position.exit_intent || null;
  const status = exit ? String(exit.status || "").toUpperCase() : "";
  const badges = [];
  const reasonTitle = exit && exit.reason ? ` title="${escapeHtml(exit.reason)}"` : "";
  const exitLabel = status.startsWith("EXIT_") ? humanize(status)
    : `EXIT ${humanize(status || "PENDING")}`;
  if (!exit) {
    badges.push('<span class="badge badge-accent">OPEN</span>');
  } else if (FAILED_EXIT_STATUSES.has(status) || BAD_ORDER_STATUSES.has(status)) {
    badges.push(`<span class="badge badge-bad"${reasonTitle}>${escapeHtml(exitLabel)}</span>`);
  } else {
    badges.push(`<span class="badge badge-warn"${reasonTitle}>${escapeHtml(exitLabel)}</span>`);
  }
  if (position.mark_stale) badges.push('<span class="badge badge-warn">STALE MARK</span>');
  if (exit && exit.manual_action_required) badges.push('<span class="badge badge-bad">MANUAL ACTION</span>');
  return `<div class="badge-stack">${badges.join("")}</div>`;
}

function defaultPositionNote() {
  const rows = Array.isArray(state && state.positions) ? state.positions : [];
  if (!rows.length) {
    return "Manual exits submit a broker order; positions are archived only after terminal broker confirmation.";
  }
  const pending = rows.filter(row => {
    const status = String((row.exit_intent || {}).status || "").toUpperCase();
    return status && !FAILED_EXIT_STATUSES.has(status);
  }).length;
  const stale = rows.filter(row => row.mark_stale).length;
  return `${rows.length} open · ${pending} exit order${pending === 1 ? "" : "s"} awaiting confirmation · `
    + `${stale} stale mark${stale === 1 ? "" : "s"} · ${state.exit_ready ? "exit path ready" : "exits blocked"}`;
}

function renderPositionNote() {
  const element = $("closeStatus");
  if (notices.positions) {
    element.textContent = notices.positions.text;
    applyHelperTone(element, "panel-foot-note", notices.positions.tone);
  } else {
    element.textContent = defaultPositionNote();
    element.className = "panel-foot-note";
  }
}

function renderPositions() {
  if (!state) return;
  const rows = Array.isArray(state.positions) ? state.positions : [];
  $("positionsCount").textContent = `${rows.length} open`;
  if (!rows.length) {
    const message = state.execution_runtime === "CONNECTED"
      ? "No open positions. Broker-confirmed fills appear here after reconciliation."
      : "No open positions. Runtime is not connected.";
    $("positionsRows").innerHTML = `<tr class="empty-row"><td class="empty" colspan="9">${escapeHtml(message)}</td></tr>`;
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
    const sideClass = side === "SHORT" ? "short" : "long";
    const pnl = numeric(position.unrealized_pnl);
    const pnlPercent = numeric(position.unrealized_pnl_percent);
    const mark = numeric(position.mark_price);
    const markAge = numeric(position.tick_age_seconds);
    const markTitle = markAge !== null ? `Tick age ${markAge.toFixed(1)}s` : "No accepted tick";
    const stopText = position.stop_price === null || position.stop_price === undefined
      ? "OFF" : formatPrice(position.stop_price_exact ?? position.stop_price);
    const stopMeta = `${humanize(position.active_stop_mode || "OFF")}`
      + (position.trail_stage ? ` · trail ${position.trail_stage}` : "");
    const candleMeta = position.last_processed_candle
      ? `Last closed candle ${String(position.last_processed_candle).replace("T", " ").slice(0, 16)}`
      : "No closed candle processed";
    const pnlHtml = pnl === null
      ? '<span class="muted">—</span>'
      : `<span class="pnl-value ${pnlClass(pnl)}">${escapeHtml(formatMoney(pnl))}</span>`
        + (pnlPercent !== null ? `<span class="pnl-sub">${escapeHtml(formatPercent(pnlPercent))}</span>` : "");
    return `<tr>`
      + `<td data-label="Symbol"><span class="symbol-name">${escapeHtml(position.symbol)}</span></td>`
      + `<td data-label="Side"><span class="side-tag side-${sideClass}">${escapeHtml(side || "—")}</span></td>`
      + `<td class="num" data-label="Qty">${escapeHtml(position.quantity ?? "—")}</td>`
      + `<td class="num" data-label="Avg fill">${escapeHtml(formatPrice(position.average_fill_exact ?? position.average_fill))}</td>`
      + `<td class="num" data-label="Mark" title="${escapeHtml(markTitle)}"><span class="mono">${escapeHtml(formatPrice(position.mark_price_exact ?? mark))}</span>`
        + (position.mark_stale ? ' <span class="stale-flag">stale</span>' : "") + `</td>`
      + `<td class="num" data-label="P&amp;L">${pnlHtml}</td>`
      + `<td class="num" data-label="Stop"><span>${escapeHtml(stopText)}</span>`
        + `<span class="pnl-sub">${escapeHtml(stopMeta)}</span>`
        + `<span class="pnl-sub">${escapeHtml(candleMeta)}</span></td>`
      + `<td data-label="State">${positionStateBadges(position)}</td>`
      + `<td class="col-action" data-label="Action"><button class="btn btn-exit btn-sm" type="button" data-close-id="${escapeHtml(position.position_id)}"`
        + `${disabled ? " disabled" : ""} title="${escapeHtml(title)}">${escapeHtml(label)}</button></td>`
      + `</tr>`;
  }).join("");
  renderPositionNote();
}

/* ── Blotter, fills & closed trades ──────────────────── */

function orderStatusBadge(status) {
  const upper = String(status || "UNKNOWN").toUpperCase();
  let cls = "badge-neutral";
  if (GOOD_ORDER_STATUSES.has(upper)) cls = "badge-ok";
  else if (BAD_ORDER_STATUSES.has(upper)) cls = "badge-bad";
  else if (PENDING_ORDER_STATUSES.has(upper)) cls = "badge-warn";
  return `<span class="badge ${cls}">${escapeHtml(humanize(upper))}</span>`;
}

function renderBlotter() {
  if (!state) return;
  const orders = Array.isArray(state.orders) ? state.orders : [];
  const fills = Array.isArray(state.fills) ? state.fills : [];
  const trades = Array.isArray(state.trades) ? state.trades : [];
  const query = blotterSearch.trim().toLowerCase();

  $("tabOrders").setAttribute("aria-pressed", String(blotterTab === "orders"));
  $("tabFills").setAttribute("aria-pressed", String(blotterTab === "fills"));
  $("ordersWrap").classList.toggle("hidden", blotterTab !== "orders");
  $("fillsWrap").classList.toggle("hidden", blotterTab !== "fills");
  $("blotterSearch").placeholder = blotterTab === "orders"
    ? "Filter orders by symbol, status, reason…" : "Filter fills by symbol, side, reason…";

  const orderRowsHtml = orders.map(order => {
    const flags = [];
    if (Array.isArray(order.failed_gates) && order.failed_gates.length) {
      flags.push(`gates: ${order.failed_gates.join(", ")}`);
    }
    if (order.manual_action_required) flags.push("manual action");
    if (order.reconciled) flags.push("reconciled");
    if (order.broker_order_id) flags.push(`#${order.broker_order_id}`);
    return { order, flags };
  });
  const orderMatches = orderRowsHtml.filter(({ order, flags }) => {
    if (!query) return true;
    const haystack = [
      order.symbol, order.intent_type, order.direction, order.status, order.reason,
      flags.join(" "), order.broker_order_id,
      formatEventTime(order.updated_at || order.created_at)
    ].join(" ").toLowerCase();
    return haystack.includes(query);
  });

  const fillMatches = fills.filter(fill => {
    if (!query) return true;
    const detail = fill.detail && typeof fill.detail === "object" ? fill.detail : {};
    const haystack = [
      fill.symbol, fill.intent_type, fill.side, fill.quantity, fill.price,
      fill.realized_pnl, detail.reason, formatEventTime(fill.created_at)
    ].join(" ").toLowerCase();
    return haystack.includes(query);
  });

  $("blotterPill").textContent = query
    ? `${blotterTab === "orders" ? orderMatches.length : fillMatches.length} of ${blotterTab === "orders" ? orders.length : fills.length} rows`
    : `${blotterTab === "orders" ? orders.length : fills.length} rows`;

  if (!orders.length) {
    $("orderRows").innerHTML = '<tr class="empty-row"><td class="empty" colspan="8">No order intents for this session.</td></tr>';
  } else if (!orderMatches.length) {
    $("orderRows").innerHTML = `<tr class="empty-row"><td class="empty" colspan="8">No orders match “${escapeHtml(blotterSearch.trim())}”.</td></tr>`;
  } else {
    $("orderRows").innerHTML = orderMatches.map(({ order, flags }) => {
      const side = String(order.direction || "").toUpperCase();
      const sideClass = side === "SHORT" ? "short" : "long";
      return `<tr>`
        + `<td class="time-cell" data-label="Time">${escapeHtml(formatEventTime(order.updated_at || order.created_at))}</td>`
        + `<td data-label="Type"><span class="type-tag">${escapeHtml(String(order.intent_type || "").toUpperCase())}</span></td>`
        + `<td data-label="Symbol"><span class="symbol-name">${escapeHtml(order.symbol)}</span></td>`
        + `<td data-label="Side"><span class="side-tag side-${sideClass}">${escapeHtml(side || "—")}</span></td>`
        + `<td class="num" data-label="Qty">${escapeHtml(order.quantity ?? "—")}</td>`
        + `<td data-label="Status">${orderStatusBadge(order.status)}</td>`
        + `<td class="cell-wide" data-label="Reason">${escapeHtml(order.reason || "—")}</td>`
        + `<td class="cell-wide" data-label="Order / Flags">${escapeHtml(flags.join(" · ") || "—")}</td>`
        + `</tr>`;
    }).join("");
  }

  if (!fills.length) {
    $("fillRows").innerHTML = '<tr class="empty-row"><td class="empty" colspan="8">No fills recorded for this session.</td></tr>';
  } else if (!fillMatches.length) {
    $("fillRows").innerHTML = `<tr class="empty-row"><td class="empty" colspan="8">No fills match “${escapeHtml(blotterSearch.trim())}”.</td></tr>`;
  } else {
    $("fillRows").innerHTML = fillMatches.map(fill => {
      const side = String(fill.side || "").toUpperCase();
      const sideClass = side === "SHORT" ? "short" : "long";
      const detail = fill.detail && typeof fill.detail === "object" ? fill.detail : {};
      const pnl = numeric(fill.realized_pnl);
      return `<tr>`
        + `<td class="time-cell" data-label="Time">${escapeHtml(formatEventTime(fill.created_at))}</td>`
        + `<td data-label="Symbol"><span class="symbol-name">${escapeHtml(fill.symbol)}</span></td>`
        + `<td data-label="Type"><span class="type-tag">${escapeHtml(String(fill.intent_type || "").toUpperCase())}</span></td>`
        + `<td data-label="Side"><span class="side-tag side-${sideClass}">${escapeHtml(side || "—")}</span></td>`
        + `<td class="num" data-label="Qty">${escapeHtml(fill.quantity ?? "—")}</td>`
        + `<td class="num" data-label="Price">${escapeHtml(formatPrice(fill.price_exact ?? fill.price))}</td>`
        + `<td class="num" data-label="Realized P&amp;L">${pnl === null ? "—" : `<span class="pnl-value ${pnlClass(pnl)}">${escapeHtml(formatMoney(pnl))}</span>`}</td>`
        + `<td data-label="Reason">${escapeHtml(detail.reason || "—")}</td>`
        + `</tr>`;
    }).join("");
  }

  $("tradesPill").textContent = `${trades.length} trade${trades.length === 1 ? "" : "s"}`;
  $("tradeRows").innerHTML = trades.length ? trades.map(trade => {
    const side = String(trade.direction || "").toUpperCase();
    const sideClass = side === "SHORT" ? "short" : "long";
    const pnl = numeric(trade.realized_pnl);
    return `<tr>`
      + `<td class="time-cell" data-label="Time">${escapeHtml(formatEventTime(trade.closed_at))}</td>`
      + `<td data-label="Symbol"><span class="symbol-name">${escapeHtml(trade.symbol)}</span></td>`
      + `<td data-label="Side"><span class="side-tag side-${sideClass}">${escapeHtml(side || "—")}</span></td>`
      + `<td class="num" data-label="Qty">${escapeHtml(trade.quantity ?? "—")}</td>`
      + `<td class="num" data-label="Entry">${escapeHtml(formatPrice(trade.entry_price_exact ?? trade.entry_price))}</td>`
      + `<td class="num" data-label="Exit">${escapeHtml(formatPrice(trade.exit_price_exact ?? trade.exit_price))}</td>`
      + `<td class="num cell-wide" data-label="Realized P&amp;L">${pnl === null ? "—" : `<span class="pnl-value ${pnlClass(pnl)}">${escapeHtml(formatMoney(pnl))}</span>`}</td>`
      + `<td class="cell-wide" data-label="Reason">${escapeHtml(trade.exit_reason || "—")}</td>`
      + `</tr>`;
  }).join("") : '<tr class="empty-row"><td class="empty" colspan="8">No closed trades for this session.</td></tr>';
}

/* ── Daily history ───────────────────────────────────── */

function renderHistory() {
  if (!state) return;
  const rows = Array.isArray(state.daily_history) ? state.daily_history : [];
  $("historyPill").textContent = `${rows.length} session${rows.length === 1 ? "" : "s"}`;
  if (!rows.length) {
    $("historyRows").innerHTML = '<tr class="empty-row"><td class="empty" colspan="6">No history yet.</td></tr>';
    return;
  }
  const latestDate = rows.reduce((max, row) => {
    const day = String(row.session_date || "");
    return day > max ? day : max;
  }, "");
  $("historyRows").innerHTML = rows.map(row => {
    const realized = numeric(row.realized_pnl);
    const cumulative = numeric(row.cumulative_realized_pnl);
    const isLatest = String(row.session_date || "") === latestDate;
    return `<tr>`
      + `<td data-label="Session"><span class="mono">${escapeHtml(row.session_date)}</span>${isLatest ? ' <span class="latest-tag">Latest</span>' : ""}</td>`
      + `<td class="num" data-label="Realized P&amp;L"><span class="pnl-value ${pnlClass(realized)}">${escapeHtml(formatMoney(realized))}</span></td>`
      + `<td class="num" data-label="Cumulative"><span class="pnl-value ${pnlClass(cumulative)}">${escapeHtml(formatMoney(cumulative))}</span></td>`
      + `<td class="num" data-label="Exits">${escapeHtml(row.exit_fills ?? 0)}</td>`
      + `<td class="num" data-label="Trades">${escapeHtml(row.closed_trades ?? 0)}</td>`
      + `<td class="num cell-wide" data-label="W / L"><span class="win-loss"><span class="w">${escapeHtml(row.winning_trades ?? 0)}</span><span class="sep">/</span><span class="l">${escapeHtml(row.losing_trades ?? 0)}</span></span></td>`
      + `</tr>`;
  }).join("");
}

/* ── Interactive equity curve ────────────────────────── */

function niceStep(span, targetTicks) {
  const rough = Math.abs(span) / Math.max(1, targetTicks);
  if (!Number.isFinite(rough) || rough <= 0) return 1;
  const power = Math.pow(10, Math.floor(Math.log10(rough)));
  const fraction = rough / power;
  const nice = fraction <= 1 ? 1 : fraction <= 2 ? 2 : fraction <= 2.5 ? 2.5 : fraction <= 5 ? 5 : 10;
  return nice * power;
}

function formatAxisTick(value, step) {
  const parsed = numeric(value);
  if (parsed === null) return "";
  const clean = Math.abs(parsed) < 1e-9 ? 0 : parsed;
  const sign = clean < 0 ? "-" : clean > 0 ? "+" : "";
  const abs = Math.abs(clean);
  if (abs === 0) return "₹0";
  if (step < 1) return `${sign}₹${abs.toFixed(step < 0.1 ? 2 : 1)}`;
  if (abs >= 100000) return `${sign}₹${(abs / 100000).toFixed(2)}L`;
  if (abs >= 10000) return `${sign}₹${(abs / 1000).toFixed(0)}k`;
  if (abs >= 1000) return `${sign}₹${(abs / 1000).toFixed(1)}k`;
  return `${sign}₹${abs.toFixed(0)}`;
}

function equitySeries() {
  const raw = Array.isArray(state && state.equity_curve) ? [...state.equity_curve] : [];
  return raw.sort((a, b) => String(a.session_date || "").localeCompare(String(b.session_date || "")));
}

function renderEquityChart() {
  const chart = $("equityChart");
  if (!chart) return;
  const allPoints = equitySeries();
  const visible = equityRange === "7" ? allPoints.slice(-7)
    : equityRange === "30" ? allPoints.slice(-30) : allPoints;
  for (const button of document.querySelectorAll("[data-equity-range]")) {
    button.setAttribute("aria-pressed", String(button.getAttribute("data-equity-range") === equityRange));
  }
  $("equityPill").textContent = visible.length
    ? `${visible.length} session${visible.length === 1 ? "" : "s"}` : "No data";

  const summary = $("equitySummary");
  if (!visible.length) {
    summary.innerHTML = "";
    chart.innerHTML = '<div class="chart-empty"><strong>No equity history yet</strong><span>Closed session P&amp;L will build the curve.</span></div>';
    chartGeometry = null;
    return;
  }

  const values = visible.map(point => numeric(point.cumulative_realized_pnl) ?? 0);
  const realized = visible.map(point => numeric(point.realized_pnl));
  const dates = visible.map(point => String(point.session_date || ""));
  const cumulative = values[values.length - 1];
  const realizedNumbers = realized.filter(value => value !== null);
  const best = realizedNumbers.length ? Math.max(...realizedNumbers) : null;
  const worst = realizedNumbers.length ? Math.min(...realizedNumbers) : null;
  summary.innerHTML = `<span>Visible cumulative <strong class="${pnlClass(cumulative)}">${escapeHtml(formatMoney(cumulative))}</strong></span>`
    + `<span class="summary-sep" aria-hidden="true"></span>`
    + `<span>Best session <strong class="${pnlClass(best)}">${escapeHtml(formatMoney(best))}</strong></span>`
    + `<span class="summary-sep" aria-hidden="true"></span>`
    + `<span>Weakest session <strong class="${pnlClass(worst)}">${escapeHtml(formatMoney(worst))}</strong></span>`;

  const width = Math.max(280, Math.round(chart.clientWidth || 680));
  const height = Math.max(190, Math.round(chart.clientHeight || 292));
  const pad = { left: 62, right: 18, top: 18, bottom: 30 };
  const plotW = Math.max(10, width - pad.left - pad.right);
  const plotH = Math.max(10, height - pad.top - pad.bottom);
  const rawMin = Math.min(0, ...values);
  const rawMax = Math.max(0, ...values);
  const rawSpan = rawMax - rawMin;
  let min;
  let max;
  if (rawSpan <= 0) {
    min = -1; max = 1;
  } else {
    min = rawMin - rawSpan * 0.1;
    max = rawMax + rawSpan * 0.1;
  }
  const domainSpan = max - min || 1;
  const step = niceStep(domainSpan, 4);
  const xFor = index => visible.length === 1
    ? pad.left + plotW / 2 : pad.left + (index * plotW) / (visible.length - 1);
  const yFor = value => pad.top + ((max - value) / domainSpan) * plotH;
  const zeroY = yFor(0);

  const stepTolerance = step * 1e-6;
  const ticks = [];
  const firstTick = Math.ceil(min / step) * step;
  for (let value = firstTick; value <= max + stepTolerance; value += step) {
    ticks.push(Math.abs(value) < stepTolerance ? 0 : Number(value.toFixed(6)));
  }
  if (min < 0 && max > 0 && !ticks.some(value => value === 0)) ticks.push(0);
  ticks.sort((a, b) => a - b);

  const first = values[0];
  const last = values[values.length - 1];
  const lineColor = last < 0 ? "#f56b7a" : last > 0 ? "#36d399" : "#4db8e8";
  const coords = values.map((value, index) => `${xFor(index).toFixed(2)},${yFor(value).toFixed(2)}`);
  const areaPath = visible.length > 1
    ? `M ${xFor(0).toFixed(2)} ${zeroY.toFixed(2)} ` + values.map((value, index) => `L ${xFor(index).toFixed(2)} ${yFor(value).toFixed(2)}`).join(" ")
      + ` L ${xFor(visible.length - 1).toFixed(2)} ${zeroY.toFixed(2)} Z`
    : "";

  const labelIndexes = [];
  if (visible.length <= 6) {
    for (let i = 0; i < visible.length; i += 1) labelIndexes.push(i);
  } else {
    for (const ratio of [0, 0.25, 0.5, 0.75, 1]) {
      const index = Math.round((visible.length - 1) * ratio);
      if (!labelIndexes.includes(index)) labelIndexes.push(index);
    }
  }
  const xLabels = labelIndexes.map(index => {
    const anchor = visible.length === 1 ? "middle" : index === 0 ? "start" : index === visible.length - 1 ? "end" : "middle";
    const x = xFor(index).toFixed(1);
    return `<text class="x-label" x="${x}" y="${(height - 9).toFixed(1)}" text-anchor="${anchor}">${escapeHtml(formatDateShort(dates[index]))}</text>`;
  }).join("");

  const gridMarkup = ticks.map(value => {
    const y = yFor(value);
    const isZero = value === 0;
    return `<line class="${isZero ? "zero-line" : "grid-line"}" x1="${pad.left}" y1="${y.toFixed(1)}" x2="${(width - pad.right).toFixed(1)}" y2="${y.toFixed(1)}"/>`
      + `<text class="axis-label" x="${(pad.left - 9).toFixed(1)}" y="${(y + 3.5).toFixed(1)}" text-anchor="end">${escapeHtml(formatAxisTick(value, step))}</text>`;
  }).join("");

  const dotsMarkup = values.map((value, index) =>
    `<circle class="chart-dot" data-chart-dot="${index}" cx="${xFor(index).toFixed(2)}" cy="${yFor(value).toFixed(2)}" r="${index === values.length - 1 ? 4.5 : 3.5}" fill="#0e1723" stroke="${lineColor}" stroke-width="2.2"/>`
  ).join("");

  const ariaLabel = `Cumulative realized P and L equity curve. ${visible.length} session${visible.length === 1 ? "" : "s"} from ${dates[0]} to ${dates[dates.length - 1]}. Latest ${formatMoney(last)}.`;

  chart.innerHTML = `<div class="chart-stage">`
    + `<svg viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" role="img" aria-label="${escapeHtml(ariaLabel)}">`
    + `<defs><linearGradient id="equityAreaFill" x1="0" y1="0" x2="0" y2="1">`
    + `<stop offset="0%" stop-color="${lineColor}" stop-opacity="0.26"/><stop offset="100%" stop-color="${lineColor}" stop-opacity="0"/>`
    + `</linearGradient></defs>`
    + gridMarkup
    + (areaPath ? `<path d="${areaPath}" fill="url(#equityAreaFill)" stroke="none"/>` : "")
    + (visible.length > 1 ? `<polyline class="chart-line" points="${coords.join(" ")}" stroke="${lineColor}"/>` : "")
    + dotsMarkup
    + xLabels
    + `<line class="chart-crosshair" id="chartCrosshair" x1="0" y1="${pad.top}" x2="0" y2="${(height - pad.bottom).toFixed(1)}" visibility="hidden"/>`
    + `<rect class="chart-hit" x="${(pad.left - 8).toFixed(1)}" y="${pad.top}" width="${(plotW + 16).toFixed(1)}" height="${plotH.toFixed(1)}" fill="transparent"/>`
    + `</svg>`
    + `<div class="chart-tooltip" id="chartTooltip" hidden></div>`
    + `</div>`;

  chartGeometry = {
    values,
    realized,
    dates,
    xs: values.map((_, index) => xFor(index)),
    ys: values.map((_, index) => yFor(values[index])),
    width,
    height
  };
}

function showChartPoint(index) {
  const geometry = chartGeometry;
  const chart = $("equityChart");
  if (!geometry || !chart) return;
  const tooltip = $("chartTooltip");
  const crosshair = $("chartCrosshair");
  const svg = chart.querySelector("svg");
  if (!tooltip || !crosshair || !svg) return;
  if (index < 0 || index >= geometry.values.length) return;
  const rect = svg.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const px = (geometry.xs[index] / geometry.width) * rect.width;
  const py = (geometry.ys[index] / geometry.height) * rect.height;

  crosshair.setAttribute("x1", geometry.xs[index].toFixed(1));
  crosshair.setAttribute("x2", geometry.xs[index].toFixed(1));
  crosshair.setAttribute("visibility", "visible");
  for (const dot of svg.querySelectorAll("[data-chart-dot]")) {
    const dotIndex = Number(dot.getAttribute("data-chart-dot"));
    dot.setAttribute("r", dotIndex === index ? "5.5" : dotIndex === geometry.values.length - 1 ? "4.5" : "3.5");
  }

  const cumulative = geometry.values[index];
  const sessionPnl = geometry.realized[index];
  tooltip.innerHTML = `<span class="tooltip-date">${escapeHtml(geometry.dates[index] || "—")}</span>`
    + `<div class="tooltip-row"><span>Session P&amp;L</span><strong class="${pnlClass(sessionPnl)}">${escapeHtml(formatMoney(sessionPnl))}</strong></div>`
    + `<div class="tooltip-row"><span>Cumulative</span><strong class="${pnlClass(cumulative)}">${escapeHtml(formatMoney(cumulative))}</strong></div>`;
  tooltip.hidden = false;
  tooltip.classList.remove("align-right", "align-below");
  if (px + 200 > geometry.width) tooltip.classList.add("align-right");
  if (py < 64 || py + 84 > geometry.height) tooltip.classList.add("align-below");
  tooltip.style.left = `${px.toFixed(1)}px`;
  tooltip.style.top = `${py.toFixed(1)}px`;
}

function hideChartPoint() {
  const chart = $("equityChart");
  if (!chart) return;
  const tooltip = $("chartTooltip");
  const crosshair = $("chartCrosshair");
  if (tooltip) tooltip.hidden = true;
  if (crosshair) crosshair.setAttribute("visibility", "hidden");
  for (const dot of chart.querySelectorAll("[data-chart-dot]")) {
    const dotIndex = Number(dot.getAttribute("data-chart-dot"));
    dot.setAttribute("r", dotIndex === (chartGeometry ? chartGeometry.values.length - 1 : -1) ? "4.5" : "3.5");
  }
}

function handleChartPointer(event) {
  const geometry = chartGeometry;
  const chart = $("equityChart");
  if (!geometry || !chart) return;
  const svg = chart.querySelector("svg");
  if (!svg) return;
  const rect = svg.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const px = ((event.clientX - rect.left) / rect.width) * geometry.width;
  let nearest = 0;
  let best = Infinity;
  geometry.xs.forEach((x, index) => {
    const distance = Math.abs(x - px);
    if (distance < best) { best = distance; nearest = index; }
  });
  showChartPoint(nearest);
}

/* ── Mapping & ORB monitors ──────────────────────────── */

function renderMappingMonitor() {
  if (!state) return;
  const monitor = state.mapping_monitor || {};
  const rows = Array.isArray(monitor.symbols) ? monitor.symbols : [];
  $("mappingMonitorPill").textContent = `${monitor.mapped_count || 0} / ${monitor.selected_count || 0} mapped`;
  $("mappingRows").innerHTML = rows.length ? rows.map(row => {
    const mapped = row.mapped === true;
    const side = String(row.direction || "").toUpperCase();
    const sideClass = side === "SHORT" ? "short" : "long";
    const candleState = String(row.opening_candle_state || "UNAVAILABLE").toUpperCase();
    const candleClass = candleState === "READY" ? "badge-ok"
      : candleState === "INVALID" ? "badge-bad" : "badge-neutral";
    const segment = row.exchange_segment || row.instrument
      ? `${row.exchange_segment || "—"} / ${row.instrument || "—"}` : "—";
    return `<tr>`
      + `<td data-label="Symbol"><span class="symbol-name">${escapeHtml(row.symbol)}</span></td>`
      + `<td data-label="Side"><span class="side-tag side-${sideClass}">${escapeHtml(side || "—")}</span></td>`
      + `<td data-label="Dhan ID"><span class="mono">${escapeHtml(row.security_id || "—")}</span></td>`
      + `<td data-label="Segment"><span class="segment-cell">${escapeHtml(segment)}</span></td>`
      + `<td data-label="Mapping"><span class="badge ${mapped ? "badge-ok" : "badge-warn"}">${mapped ? "MAPPED" : "UNMAPPED"}</span></td>`
      + `<td data-label="Opening candle"><span class="badge ${candleClass}">${escapeHtml(humanize(candleState))}</span></td>`
      + `</tr>`;
  }).join("") : '<tr class="empty-row"><td class="empty" colspan="6">Lock a session CSV to monitor mapping.</td></tr>';
}

function renderOrbMonitor() {
  if (!state) return;
  const monitor = state.orb_monitor || {};
  const rows = Array.isArray(monitor.symbols) ? monitor.symbols : [];
  const ready = rows.filter(row => row.opening_candle_ready === true).length;
  const pill = $("orbMonitorPill");
  pill.textContent = `${monitor.entry_window ? "WINDOW OPEN" : "WINDOW CLOSED"} · ${ready}/${rows.length} ready`;
  pill.className = "pill" + (monitor.entry_window ? " pill-accent" : "");
  $("orbRows").innerHTML = rows.length ? rows.map(row => {
    const side = String(row.direction || "").toUpperCase();
    const sideClass = side === "SHORT" ? "short" : "long";
    const stateName = String(row.state || "UNKNOWN").toUpperCase();
    const age = numeric(row.tick_age_seconds);
    let stateClass = "badge-neutral";
    if (stateName === "IN_POSITION") stateClass = "badge-accent";
    else if (stateName === "MONITORING_ENTRY_WINDOW") stateClass = "badge-ok";
    else if (stateName === "UNMAPPED" || stateName === "INVALID_OPENING_RANGE") stateClass = "badge-bad";
    else if (["AWAITING_OPENING_CANDLE", "AWAITING_TICK", "WAITING_FOR_MAPPING"].includes(stateName)) stateClass = "badge-warn";
    return `<tr>`
      + `<td data-label="Symbol"><span class="symbol-name">${escapeHtml(row.symbol)}</span></td>`
      + `<td data-label="Side"><span class="side-tag side-${sideClass}">${escapeHtml(side || "—")}</span></td>`
      + `<td class="num" data-label="ORB high">${escapeHtml(formatPrice(row.opening_high_exact ?? row.opening_high))}</td>`
      + `<td class="num" data-label="ORB low">${escapeHtml(formatPrice(row.opening_low_exact ?? row.opening_low))}</td>`
      + `<td class="num" data-label="Last">${escapeHtml(formatPrice(row.last_price_exact ?? row.last_price))}</td>`
      + `<td class="num" data-label="Tick age">${age === null ? "—" : `${age.toFixed(1)}s`}</td>`
      + `<td class="cell-wide" data-label="State"><span class="badge ${stateClass}">${escapeHtml(humanize(stateName))}</span></td>`
      + `</tr>`;
  }).join("") : '<tr class="empty-row"><td class="empty" colspan="7">Lock and map a session CSV to monitor ORB.</td></tr>';
}

/* ── Activity timeline ───────────────────────────────── */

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

function eventCategory(event) {
  const type = String(event.event_type || "").toUpperCase();
  if (EVENT_CATEGORY[type]) return EVENT_CATEGORY[type];
  if (type.includes("ORDER") || type.includes("FILL") || type.includes("MANUAL_CLOSE") || type.includes("INTENT")) return "orders";
  if (type.includes("POSITION") || type.includes("TRADE")) return "trades";
  return "session";
}

function eventTone(event) {
  const type = String(event.event_type || "").toUpperCase();
  const detail = event.detail && typeof event.detail === "object" ? event.detail : {};
  if (type === "ORDER_INTENT") {
    const status = String(detail.status || "").toUpperCase();
    if (BAD_ORDER_STATUSES.has(status) || status === "BLOCKED") return "danger";
    if (GOOD_ORDER_STATUSES.has(status)) return "ok";
    return "warn";
  }
  if (type === "MANUAL_CLOSE_BLOCKED" || type === "MANUAL_CLOSE_REJECTED" || type === "MANUAL_CLOSE_UNKNOWN") return "danger";
  if (type === "MANUAL_CLOSE_REQUESTED" || type === "MANUAL_CLOSE_DISPATCHED") return "warn";
  if (type === "POSITION_OPENED") return "accent";
  if (type === "POSITION_CLOSED" || type === "POSITION_PARTIAL_EXIT") {
    const pnl = numeric(detail.realized_pnl);
    return pnl !== null && pnl < 0 ? "danger" : "ok";
  }
  if (type === "CSV_LOCKED" || type === "MAPPING_REFRESHED") return "accent";
  if (type === "LIVE_SWITCH") return detail.enabled ? "accent" : "neutral";
  if (type === "SELECTION_RESET_SKIPPED" || type.includes("FAILED") || type.includes("ERROR")) return "warn";
  return "neutral";
}

function renderEvents() {
  if (!state) return;
  const events = Array.isArray(state.events) ? state.events : [];
  const serverTime = String(state.server_time || "").slice(11, 19);
  $("updatedAt").textContent = serverTime ? `Updated ${serverTime} IST` : "Updated —";
  for (const button of document.querySelectorAll("[data-activity-filter]")) {
    const active = button.getAttribute("data-activity-filter") === activityFilter;
    button.classList.toggle("is-active", active);
    button.setAttribute("aria-pressed", String(active));
  }
  if (!events.length) {
    $("events").innerHTML = '<li class="event-empty">No events recorded for this session.</li>';
    return;
  }
  const filtered = events.filter(event => activityFilter === "all" || eventCategory(event) === activityFilter);
  if (!filtered.length) {
    const label = activityFilter === "all" ? "" : `${activityFilter} `;
    $("events").innerHTML = `<li class="event-empty">No ${escapeHtml(label)}events in this session yet.</li>`;
    return;
  }
  $("events").innerHTML = filtered.map(event => {
    const tone = eventTone(event);
    const toneClass = tone === "neutral" ? "" : ` tone-${tone}`;
    return `<li class="event-item${toneClass}">`
      + `<span class="event-dot" aria-hidden="true"></span>`
      + `<div class="event-body">`
      + `<div class="event-meta"><span class="event-type">${escapeHtml(humanize(event.event_type || "EVENT"))}</span>`
      + `<span class="event-time">${escapeHtml(formatEventTime(event.created_at))}</span></div>`
      + `<p class="event-desc">${escapeHtml(describeEvent(event))}</p>`
      + `</div></li>`;
  }).join("");
}

/* ── Status summaries ────────────────────────────────── */

function renderStatusMessages() {
  if (!state) return;
  const liveOn = Boolean(state.live_switch);
  const selection = state.selection || {};
  const rows = selectedRows();
  const csvStatus = $("csvStatus");
  if (liveOn) {
    csvStatus.textContent = "LIVE ON — turn LIVE OFF before changing the stock list.";
    applyHelperTone(csvStatus, "helper", "warning");
  } else if (notices.csv) {
    csvStatus.textContent = notices.csv.text;
    applyHelperTone(csvStatus, "helper", notices.csv.tone);
  } else if (selection.locked) {
    csvStatus.textContent = `Session list locked · ${rows.length} symbol${rows.length === 1 ? "" : "s"} · mapping refreshes keep history.`;
    csvStatus.className = "helper";
  } else {
    csvStatus.textContent = "Up to 500 symbols; any mix of LONG and SHORT.";
    csvStatus.className = "helper";
  }
  renderPositionNote();
}

function renderAll() {
  if (!state) return;
  for (const render of [renderTopbar, renderReadiness, renderLiveControl,
    renderPreparationControls, renderSelectionGroups, renderSettings,
    renderMetrics, renderPositions, renderBlotter, renderHistory,
    renderEquityChart, renderMappingMonitor, renderOrbMonitor,
    renderEvents, renderStatusMessages]) {
    try {
      render();
    } catch (error) {
      console.error(`Dashboard panel ${render.name} failed`, error);
    }
  }
}

/* ── Refresh & polling ───────────────────────────────── */

function setRefreshSpinning(spinning) {
  const button = $("refreshState");
  if (button) button.classList.toggle("is-spinning", spinning);
  const retry = $("connectionRetry");
  if (retry) retry.disabled = spinning;
}

async function refresh({ manual = false } = {}) {
  if (refreshInFlight) {
    if (manual) refreshQueued = true;
    return false;
  }
  refreshInFlight = true;
  if (manual) setRefreshSpinning(true);
  const wasDisconnected = !connected;
  try {
    const payload = await api("/api/state");
    state = payload;
    lastSuccessAt = Date.now();
    renderConnectionState(true);
    renderAll();
    if (manual && !wasDisconnected) {
      toast("Dashboard state refreshed.", "success", { duration: 2200 });
    }
    return true;
  } catch (error) {
    if (error && error.status === 401) return false;
    renderConnectionState(false, error);
    if (!state) {
      $("readinessTitle").textContent = "Service unavailable";
      $("readinessText").textContent = error && error.message
        ? error.message : "Unable to reach the desk service.";
      const card = $("readinessCard");
      if (card) {
        card.className = "readiness-card is-blocked";
        $("readinessIcon").innerHTML = READINESS_ICONS.blocked;
      }
    }
    if (manual) {
      toast(`Refresh failed: ${error && error.message ? error.message : "service unavailable"}`, "error");
    }
    return false;
  } finally {
    refreshInFlight = false;
    if (manual) setRefreshSpinning(false);
    if (refreshQueued) {
      refreshQueued = false;
      refresh();
    }
  }
}

/* ── Modal helpers ───────────────────────────────────── */

function showDialog(dialog) {
  if (!dialog) return;
  if (typeof dialog.showModal === "function") {
    if (!dialog.open) dialog.showModal();
  } else {
    dialog.setAttribute("open", "");
  }
}

function closeDialog(dialog) {
  if (!dialog) return;
  if (typeof dialog.close === "function") {
    if (dialog.open) dialog.close();
  } else {
    dialog.removeAttribute("open");
  }
}

function openConfirm(options) {
  const dialog = $("confirmDialog");
  if (!dialog || typeof dialog.showModal !== "function") {
    if (window.confirm(`${options.title || "Confirm action"}\n\n${options.text || ""}`)) {
      Promise.resolve().then(() => options.onConfirm())
        .catch(error => toast(error && error.message ? error.message : "Action failed", "error"));
    }
    return;
  }
  confirmRequest = options;
  confirmSubmitting = false;
  const tone = options.tone || "primary";
  $("confirmDialogCard").className = "modal-card"
    + (tone === "warning" ? " variant-warning" : tone === "danger" ? " variant-danger" : "");
  $("confirmDialogKicker").textContent = options.kicker || "Confirm action";
  $("confirmDialogTitle").textContent = options.title || "Confirm action";
  $("confirmDialogText").textContent = options.text || "";
  const errorBox = $("confirmDialogError");
  errorBox.textContent = "";
  errorBox.classList.add("hidden");
  const confirmButton = $("confirmDialogConfirm");
  confirmButton.className = "btn " + (tone === "warning" ? "btn-warning"
    : tone === "danger" ? "btn-danger" : "btn-primary");
  confirmButton.textContent = options.confirmLabel || "Confirm";
  confirmButton.disabled = false;
  const cancelButton = $("confirmDialogCancel");
  cancelButton.textContent = options.cancelLabel || "Cancel";
  cancelButton.disabled = false;
  showDialog(dialog);
}

function dismissConfirm() {
  if (confirmSubmitting) return;
  confirmRequest = null;
  closeDialog($("confirmDialog"));
}

async function runConfirmAction() {
  if (!confirmRequest || confirmSubmitting) return;
  const request = confirmRequest;
  confirmSubmitting = true;
  const confirmButton = $("confirmDialogConfirm");
  const cancelButton = $("confirmDialogCancel");
  const errorBox = $("confirmDialogError");
  const idleLabel = request.confirmLabel || "Confirm";
  confirmButton.disabled = true;
  cancelButton.disabled = true;
  confirmButton.textContent = request.busyLabel || "Working…";
  errorBox.textContent = "";
  errorBox.classList.add("hidden");
  try {
    await request.onConfirm();
    confirmSubmitting = false;
    confirmButton.disabled = false;
    cancelButton.disabled = false;
    confirmButton.textContent = idleLabel;
    confirmRequest = null;
    closeDialog($("confirmDialog"));
  } catch (error) {
    const message = error && error.message ? error.message : "Action failed";
    errorBox.textContent = message;
    errorBox.classList.remove("hidden");
    if (request.errorNotice && notices[request.errorNotice] !== undefined) {
      setNotice(request.errorNotice, message, "error");
      renderStatusMessages();
    }
    toast(message, "error");
    confirmSubmitting = false;
    confirmButton.disabled = false;
    cancelButton.disabled = false;
    confirmButton.textContent = idleLabel;
  }
}

/* ── LIVE switch ─────────────────────────────────────── */

async function applyLiveChange(enabled) {
  if (!state || liveBusy) return;
  liveBusy = true;
  renderLiveControl();
  try {
    await api("/api/live/control", {
      method: "PUT", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled })
    });
    if (enabled) {
      notices.csv = null;
      notices.settings = null;
    }
    toast(enabled
      ? "LIVE ON — execution armed. Readiness gates remain enforced on every order."
      : "LIVE OFF — execution disarmed.", enabled ? "warning" : "success");
    await refresh();
  } catch (error) {
    toast(`Live switch failed: ${error.message}`, "error");
    throw error;
  } finally {
    liveBusy = false;
    if (state) renderLiveControl();
  }
}

async function setLive() {
  if (!state || liveBusy) return;
  if (state.live_switch) {
    try { await applyLiveChange(false); } catch (_) { /* toast already shown */ }
    return;
  }
  const readiness = state.readiness || {};
  const missing = REQUIRED_ENTRY_GATES.filter(key => readiness[key] !== true)
    .map(key => GATE_LABELS[key] || key)
    .filter(label => label !== GATE_LABELS.live_switch);
  let text = "Arming LIVE lets Dhan Live Desk submit real orders to your broker account. "
    + "Every entry still requires all readiness gates; manual exits are broker-routed and reconciled.";
  if (missing.length) text += ` Currently waiting on: ${missing.join(", ")}.`;
  openConfirm({
    kicker: "Execution control",
    title: "Turn LIVE trading ON?",
    text,
    confirmLabel: "Turn LIVE ON",
    busyLabel: "Arming…",
    tone: "warning",
    onConfirm: () => applyLiveChange(true)
  });
}

/* ── Manual exit (broker routed) ─────────────────────── */

function ticketCell(label, value, mono = false) {
  return `<div class="ticket-cell"><span>${escapeHtml(label)}</span>`
    + `<strong${mono ? ' class="mono"' : ""}>${escapeHtml(value)}</strong></div>`;
}

function openCloseDialog(position) {
  pendingClose = position;
  const exit = position.exit_intent || null;
  const exitNote = exit
    ? ` Previous exit status: ${humanize(String(exit.status || "UNKNOWN"))}.` : "";
  $("closeDialogText").textContent = `Submit a real market exit for ${position.symbol}`
    + ` (${position.direction}, qty ${position.quantity}) to Dhan. The local position stays open`
    + ` until Dhan confirms a terminal fill and reconciliation archives it.${exitNote}`;
  const pnlValue = position.unrealized_pnl === null || position.unrealized_pnl === undefined
    ? "—" : formatMoney(position.unrealized_pnl);
  $("closeDialogSummary").innerHTML =
    ticketCell("Symbol", position.symbol)
    + ticketCell("Side", position.direction || "—")
    + ticketCell("Quantity", position.quantity ?? "—")
    + ticketCell("Avg fill", formatPrice(position.average_fill_exact ?? position.average_fill), true)
    + ticketCell("Mark", formatPrice(position.mark_price_exact ?? position.mark_price), true)
    + ticketCell("Unrealized P&L", pnlValue, true);
  const errorBox = $("closeDialogError");
  errorBox.textContent = "";
  errorBox.classList.add("hidden");
  const confirmButton = $("closeConfirm");
  const failedBefore = exit && FAILED_EXIT_STATUSES.has(String(exit.status || "").toUpperCase());
  confirmButton.disabled = false;
  confirmButton.textContent = failedBefore ? "Retry exit order" : "Submit exit order";
  $("closeCancel").disabled = false;
  const dialog = $("closeDialog");
  if (typeof dialog.showModal === "function") {
    if (!dialog.open) dialog.showModal();
  } else if (window.confirm($("closeDialogText").textContent)) {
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
  const cancelButton = $("closeCancel");
  const errorBox = $("closeDialogError");
  confirmButton.disabled = true;
  cancelButton.disabled = true;
  confirmButton.textContent = "Submitting…";
  errorBox.textContent = "";
  errorBox.classList.add("hidden");
  let succeeded = false;
  try {
    const result = await api(`/api/positions/${encodeURIComponent(position.position_id)}/close`, { method: "POST" });
    const status = String(result.status || "SUBMITTED").toUpperCase();
    const message = result.message || `Exit ${humanize(status)} — awaiting broker confirmation`;
    const needsReconciliation = result.requires_reconciliation === true;
    setNotice("positions", `${position.symbol}: ${message}`, needsReconciliation ? "warning" : "success");
    if (needsReconciliation) {
      toast(`${position.symbol}: exit outcome unknown — reconciliation required; position stays open.`, "warning", { duration: 7200 });
    } else {
      toast(`${position.symbol}: exit ${humanize(status).toLowerCase()} — position stays open until broker reconciliation.`, "success");
    }
    succeeded = true;
  } catch (error) {
    const message = error && error.message ? error.message : "Manual exit failed";
    errorBox.textContent = message;
    errorBox.classList.remove("hidden");
    setNotice("positions", `${position.symbol}: ${message}`, "error");
    toast(`${position.symbol}: ${message}`, "error");
  } finally {
    closeSubmitting = false;
    confirmButton.disabled = false;
    confirmButton.textContent = "Submit exit order";
    cancelButton.disabled = false;
    if (succeeded) {
      pendingClose = null;
      closeDialog($("closeDialog"));
    }
    renderStatusMessages();
  }
  await refresh();
}

/* ── CSV file loading & actions ──────────────────────── */

async function readCsvFile(file) {
  if (!file) return;
  try {
    const text = await file.text();
    $("csvInput").value = text;
    csvDirty = true;
    const info = validateCsvText(text);
    if (info.status === "valid") {
      setNotice("csv", `Loaded ${file.name} · ${info.counts.rows} row${info.counts.rows === 1 ? "" : "s"} ready to review and lock.`, "success");
    } else {
      setNotice("csv", `Loaded ${file.name} · ${info.message}`, "error");
    }
    if (state) {
      renderPreparationControls();
      renderStatusMessages();
    }
    toast(info.status === "valid" ? `Loaded ${file.name}` : `Loaded ${file.name} — check CSV validation`,
      info.status === "valid" ? "success" : "error");
  } catch (error) {
    setNotice("csv", `Could not read ${file.name}: ${error.message}`, "error");
    if (state) renderStatusMessages();
    toast(`Could not read ${file.name}`, "error");
  }
}

/* ── Event bindings ──────────────────────────────────── */

$("csvFile").addEventListener("change", async event => {
  const file = event.target.files && event.target.files[0];
  if (!file) return;
  await readCsvFile(file);
  event.target.value = "";
});

const csvEditor = $("csvEditor");
let csvDragDepth = 0;
function csvEditingLocked() {
  return !state || Boolean(state.live_switch) || Boolean((state.selection || {}).locked);
}
csvEditor.addEventListener("dragenter", event => {
  if (csvEditingLocked()) return;
  event.preventDefault();
  csvDragDepth += 1;
  csvEditor.classList.add("is-dragging");
});
csvEditor.addEventListener("dragover", event => {
  if (csvEditingLocked()) return;
  event.preventDefault();
  if (event.dataTransfer) event.dataTransfer.dropEffect = "copy";
});
csvEditor.addEventListener("dragleave", () => {
  csvDragDepth = Math.max(0, csvDragDepth - 1);
  if (!csvDragDepth) csvEditor.classList.remove("is-dragging");
});
csvEditor.addEventListener("drop", event => {
  csvDragDepth = 0;
  csvEditor.classList.remove("is-dragging");
  if (csvEditingLocked()) return;
  event.preventDefault();
  const file = event.dataTransfer && event.dataTransfer.files && event.dataTransfer.files[0];
  if (file) readCsvFile(file);
});

$("csvInput").addEventListener("input", () => {
  csvDirty = true;
  notices.csv = null;
  if (state) {
    renderPreparationControls();
    renderStatusMessages();
  }
});

$("lockList").addEventListener("click", async () => {
  if (!state || csvBusy || (state.selection || {}).locked) return;
  const raw = $("csvInput").value;
  const info = validateCsvText(raw);
  if (info.status !== "valid") {
    setNotice("csv", info.message, "error");
    renderPreparationControls();
    renderStatusMessages();
    toast(info.message, "error");
    return;
  }
  csvBusy = true;
  renderPreparationControls();
  try {
    const result = await api("/api/csv/lock", {
      method: "POST", headers: { "Content-Type": "text/csv" }, body: raw
    });
    csvDirty = false;
    const lockedRows = Array.isArray(result.selection) ? result.selection.length : info.counts.rows;
    setNotice("csv", `List locked · ${lockedRows} symbols · SHA-256 ${String(result.sha256 || "").slice(0, 16)}… · mapping ${result.mapping_ready ? "ready" : "partial"}`, result.mapping_ready ? "success" : "warning");
    toast(`Stock list locked · ${lockedRows} symbols`, "success");
    await refresh();
  } catch (error) {
    setNotice("csv", error.message, "error");
    toast(`Lock failed: ${error.message}`, "error");
    renderStatusMessages();
  } finally {
    csvBusy = false;
    if (state) renderPreparationControls();
  }
});

$("unlockList").addEventListener("click", () => {
  if (!state || csvBusy || !(state.selection || {}).locked) return;
  const rows = selectedRows().length;
  openConfirm({
    kicker: "Session selection",
    title: "Unlock today’s stock list?",
    text: `Editing the CSV stops the Dhan quote feed for the ${rows} locked symbol${rows === 1 ? "" : "s"} until the replacement list is locked and mapped. Order history and closed trades are retained.`,
    confirmLabel: "Unlock list",
    busyLabel: "Unlocking…",
    errorNotice: "csv",
    onConfirm: async () => {
      await api("/api/csv/unlock", { method: "POST" });
      csvDirty = false;
      setNotice("csv", "List unlocked. Edit the CSV, then lock it again.", "success");
      toast("Stock list unlocked — edit the CSV, then lock it again.", "success");
      await refresh();
    }
  });
});

$("resetList").addEventListener("click", () => {
  if (!state || csvBusy || !selectedRows().length) return;
  const rows = selectedRows().length;
  openConfirm({
    kicker: "Session selection",
    title: "Reset today’s stock list?",
    text: `This clears the ${rows} selected symbol${rows === 1 ? "" : "s"} and their Dhan mapping for today’s session. Trading history, closed trades and the durable ledger are retained.`,
    confirmLabel: "Reset list",
    busyLabel: "Resetting…",
    tone: "danger",
    errorNotice: "csv",
    onConfirm: async () => {
      await api("/api/csv/reset", { method: "POST" });
      $("csvInput").value = "";
      csvDirty = false;
      setNotice("csv", "Today’s list reset.", "success");
      toast("Today’s stock list reset.", "success");
      await refresh();
    }
  });
});

$("refreshMapping").addEventListener("click", async () => {
  if (!state || csvBusy || !(state.selection || {}).locked) return;
  csvBusy = true;
  renderPreparationControls();
  try {
    const result = await api("/api/mapping/refresh", { method: "POST" });
    const mapping = result.mapping && typeof result.mapping === "object" ? result.mapping : {};
    const mapped = Object.keys(mapping).length;
    setNotice("csv", `${mapped} exact Dhan mapping${mapped === 1 ? "" : "s"} refreshed · feed ${humanize(result.feed_state || "updated").toLowerCase()}`, result.mapping_ready ? "success" : "warning");
    toast("Dhan mapping refreshed.", "success");
    await refresh();
  } catch (error) {
    setNotice("csv", error.message, "error");
    toast(`Mapping refresh failed: ${error.message}`, "error");
    renderStatusMessages();
  } finally {
    csvBusy = false;
    if (state) renderPreparationControls();
  }
});

/* Settings form */
$("settingsForm").addEventListener("input", () => {
  if (!state || state.live_switch) return;
  settingsDirty = true;
  notices.settings = null;
  syncSettingControls();
});
$("settingsForm").addEventListener("change", () => {
  if (!state || state.live_switch) return;
  settingsDirty = true;
  notices.settings = null;
  syncSettingControls();
});

$("settingsReset").addEventListener("click", () => {
  if (!state || state.live_switch || settingsSaving) return;
  hydrateSettingsForm(state.settings || {});
  settingsDirty = false;
  notices.settings = null;
  syncSettingControls();
  toast("Unsaved setting changes discarded.", "info", { duration: 2600 });
});

$("settingsForm").addEventListener("submit", async event => {
  event.preventDefault();
  if (!state || state.live_switch || settingsSaving) return;
  const validation = validateSettingsValues(readSettingsForm());
  if (!validation.ok) {
    setNotice("settings", validation.message, "error");
    updateSettingsActionState();
    toast(validation.message, "error");
    return;
  }
  settingsSaving = true;
  syncSettingControls();
  try {
    const result = await api("/api/settings", {
      method: "PUT", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(validation.payload)
    });
    settingsDirty = false;
    if (result.settings) lastSettingsKey = settingsKey(result.settings);
    if (result.saved) {
      setNotice("settings", "Settings saved and active for the next evaluation.", "success");
      toast("Strategy & risk settings saved.", "success");
    } else {
      setNotice("settings", "Settings not saved.", "error");
      toast("Settings not saved.", "error");
    }
    await refresh();
  } catch (error) {
    setNotice("settings", error.message, "error");
    toast(`Settings not saved: ${error.message}`, "error");
  } finally {
    settingsSaving = false;
    if (state) syncSettingControls();
  }
});

const SETTINGS_COLLAPSE_KEY = "dhanDesk.settingsCollapsed";
function setSettingsCollapsed(collapsed, { persist = true } = {}) {
  $("settingsBody").classList.toggle("hidden", collapsed);
  const toggle = $("settingsToggle");
  toggle.setAttribute("aria-expanded", String(!collapsed));
  $("settingsToggleLabel").textContent = collapsed ? "Show" : "Hide";
  if (persist) {
    try { localStorage.setItem(SETTINGS_COLLAPSE_KEY, collapsed ? "1" : "0"); } catch (_) { /* storage unavailable */ }
  }
}
$("settingsToggle").addEventListener("click", () => {
  const expanded = $("settingsToggle").getAttribute("aria-expanded") === "true";
  setSettingsCollapsed(expanded);
});

/* Positions & blotter & activity */
$("positionsRows").addEventListener("click", event => {
  const button = event.target.closest("button[data-close-id]");
  if (!button || button.disabled || !state) return;
  const positionId = button.getAttribute("data-close-id");
  const position = (Array.isArray(state.positions) ? state.positions : [])
    .find(row => String(row.position_id) === positionId);
  if (position) openCloseDialog(position);
});

$("tabOrders").addEventListener("click", () => { blotterTab = "orders"; if (state) renderBlotter(); });
$("tabFills").addEventListener("click", () => { blotterTab = "fills"; if (state) renderBlotter(); });
$("blotterSearch").addEventListener("input", event => {
  blotterSearch = event.target.value || "";
  if (state) renderBlotter();
});

for (const button of document.querySelectorAll("[data-activity-filter]")) {
  button.addEventListener("click", () => {
    activityFilter = button.getAttribute("data-activity-filter") || "all";
    if (state) renderEvents();
  });
}

for (const button of document.querySelectorAll("[data-equity-range]")) {
  button.addEventListener("click", () => {
    equityRange = button.getAttribute("data-equity-range") || "all";
    renderEquityChart();
  });
}

const equityChartElement = $("equityChart");
equityChartElement.addEventListener("pointermove", handleChartPointer);
equityChartElement.addEventListener("pointerdown", handleChartPointer);
equityChartElement.addEventListener("pointerleave", hideChartPoint);
equityChartElement.addEventListener("pointercancel", hideChartPoint);

/* Dialogs */
$("liveGate").addEventListener("click", setLive);

$("closeCancel").addEventListener("click", () => {
  if (closeSubmitting) return;
  pendingClose = null;
  closeDialog($("closeDialog"));
});
$("closeConfirm").addEventListener("click", confirmClose);
$("closeDialog").addEventListener("click", event => {
  if (event.target === $("closeDialog") && !closeSubmitting) {
    pendingClose = null;
    closeDialog($("closeDialog"));
  }
});
$("closeDialog").addEventListener("cancel", event => {
  if (closeSubmitting) event.preventDefault();
});
$("closeDialog").addEventListener("close", () => {
  if (!closeSubmitting) pendingClose = null;
});

$("confirmDialogCancel").addEventListener("click", dismissConfirm);
$("confirmDialogConfirm").addEventListener("click", runConfirmAction);
$("confirmDialog").addEventListener("click", event => {
  if (event.target === $("confirmDialog") && !confirmSubmitting) dismissConfirm();
});
$("confirmDialog").addEventListener("cancel", event => {
  if (confirmSubmitting) event.preventDefault();
});
$("confirmDialog").addEventListener("close", () => {
  if (!confirmSubmitting) confirmRequest = null;
});

/* Top bar actions */
$("refreshState").addEventListener("click", () => refresh({ manual: true }));
$("connectionRetry").addEventListener("click", () => refresh({ manual: true }));
$("logout").addEventListener("click", async () => {
  try { await api("/api/auth/logout", { method: "POST" }); }
  catch (_) { /* redirect regardless of network outcome */ }
  finally { location.assign("/login"); }
});

/* ── Navigation scrollspy ────────────────────────────── */

let navFrame = null;
function updateActiveNav() {
  navFrame = null;
  let active = NAV_SECTIONS[0];
  for (const id of NAV_SECTIONS) {
    const section = $(id);
    if (!section) continue;
    if (section.getBoundingClientRect().top <= 150) active = id;
  }
  const doc = document.documentElement;
  if (window.innerHeight + window.scrollY >= doc.scrollHeight - 8) {
    active = NAV_SECTIONS[NAV_SECTIONS.length - 1];
  }
  for (const link of document.querySelectorAll("[data-nav]")) {
    const isActive = link.getAttribute("href") === `#${active}`;
    link.classList.toggle("is-active", isActive);
    if (isActive) link.setAttribute("aria-current", "true");
    else link.removeAttribute("aria-current");
  }
}
function scheduleNavUpdate() {
  if (navFrame !== null) return;
  navFrame = requestAnimationFrame(updateActiveNav);
}
window.addEventListener("scroll", scheduleNavUpdate, { passive: true });
window.addEventListener("resize", scheduleNavUpdate);

/* ── Boot ────────────────────────────────────────────── */

let chartResizeFrame = null;
function init() {
  try {
    if (localStorage.getItem(SETTINGS_COLLAPSE_KEY) === "1") {
      setSettingsCollapsed(true, { persist: false });
    }
  } catch (_) { /* storage unavailable */ }
  updateActiveNav();
  if (typeof ResizeObserver === "function") {
    const observer = new ResizeObserver(() => {
      if (chartResizeFrame !== null) return;
      chartResizeFrame = requestAnimationFrame(() => {
        chartResizeFrame = null;
        if (state) renderEquityChart();
      });
    });
    observer.observe($("equityChart"));
  }
  refresh();
  setInterval(() => {
    if (!document.hidden) refresh();
  }, POLL_INTERVAL_MS);
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden) refresh();
  });
}

init();
