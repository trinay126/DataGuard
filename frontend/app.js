/* DataGuard frontend — vanilla ES6, no build step.
 * Views: global Overview / History / Add dataset, plus a per-dataset
 * workspace with Overview (monitor), History, Inspector, Copilot, and Rules & Settings.
 */
"use strict";

const API_BASE = "/api/v1";
const TOKEN_KEY = "dataguard.token";
const USER_KEY = "dataguard.user";
const SYSTEM_ID_KEY = "dataguard.systemId";
const THEME_KEY = "dataguard.theme";
const DEFAULT_THEME = "midnight";
const THEMES = {
  midnight: { label: "Midnight", color: "#070b14" },
  daylight: { label: "Daylight", color: "#f3f6fb" },
  ember: { label: "Ember", color: "#130e0b" },
};

// Persistent per-device identity for demo workspaces: generated once and
// kept in localStorage (survives sign-out), so the same browser returns to
// the same saved demo workspace. The server hashes it — it never sees a
// raw device identifier tied to a real account.
function systemId() {
  try {
    let id = localStorage.getItem(SYSTEM_ID_KEY);
    if (!id) {
      id = (crypto.randomUUID && crypto.randomUUID()) || `sys-${Date.now()}-${Math.random().toString(36).slice(2, 12)}`;
      localStorage.setItem(SYSTEM_ID_KEY, id);
    }
    return id;
  } catch {
    return "";
  }
}

function normalizeTheme(value) {
  return Object.prototype.hasOwnProperty.call(THEMES, value) ? value : DEFAULT_THEME;
}

function applyTheme(name, persist = false) {
  const theme = normalizeTheme(name);
  const config = THEMES[theme];
  document.documentElement.setAttribute("data-theme", theme);
  const meta = document.querySelector('meta[name="theme-color"]');
  if (meta) meta.setAttribute("content", config.color);
  $$("[data-theme-picker]").forEach((picker) => {
    const label = picker.querySelector("[data-theme-label]");
    if (label) label.textContent = config.label;
    const toggle = picker.querySelector("[data-theme-toggle]");
    if (toggle) toggle.setAttribute("aria-label", `Color theme: ${config.label}`);
    picker.querySelectorAll("[data-theme-set]").forEach((option) => {
      option.setAttribute("aria-checked", option.dataset.themeSet === theme ? "true" : "false");
    });
  });
  if (persist) {
    try {
      localStorage.setItem(THEME_KEY, theme);
    } catch {
      // Theme still applies for this session when storage is unavailable.
    }
  }
  return theme;
}

function initTheme() {
  let stored = null;
  try {
    stored = localStorage.getItem(THEME_KEY);
  } catch {
    stored = null;
  }
  const initial = stored || document.documentElement.getAttribute("data-theme") || DEFAULT_THEME;
  applyTheme(initial);
}

const DATASET_TABS = ["overview", "quality", "history", "inspector", "copilot", "settings"];
const STATUS_OPTIONS = ["PASSED", "WARNED", "BLOCKED"];
const FORMAT_OPTIONS = [
  ["auto", "Auto-detect"],
  ["csv", "CSV"],
  ["parquet", "Parquet"],
  ["json", "JSON → CSV"],
];

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

function emptyDraftRules() {
  return { required: "", nonNull: "", unique: "", regex: [], ranges: [] };
}

function newWizard(source = "upload", step = 1) {
  return {
    step,
    source,
    name: "",
    sla: 60,
    endpoint_url: "",
    format: "auto",
    auth_header: "",
    auth_token: "",
    auto_pull_enabled: true,
    auto_pull_minutes: 15,
    stream_enabled: true,
    file: null,
    fileName: "",
    preview: null,
    bucket: "",
    prefix: "",
    region: "",
    rulePrompt: "",
    ruleNote: "",
    rules: emptyDraftRules(),
    error: "",
  };
}

function readJson(key) {
  try {
    return JSON.parse(localStorage.getItem(key) || "null");
  } catch {
    return null;
  }
}

const state = {
  token: localStorage.getItem(TOKEN_KEY) || "",
  user: readJson(USER_KEY),
  view: "overview",
  datasetId: null,
  datasetTab: "overview",
  datasets: [],
  sla: null,
  overview: { alerts: [], runs: [] },
  history: { items: [], total: 0, limit: 25, datasetId: "", status: "" },
  detail: null,
  live: null,
  stream: null,
  loadError: null,
  byokStatus: null,
  byokProviders: [],
  streamTimer: null,
  datasetRuns: { items: [], total: 0, limit: 25, status: "" },
  inspector: { items: [], total: 0, limit: 25, runId: "", runs: [] },
  wizard: newWizard(),
  settingsRules: emptyDraftRules(),
  chats: { global: [], byDataset: {} },
  chatPending: false,
  runCache: new Map(),
  modalOpen: false,
  authMode: "login",
  autoTimer: null,
  sidebarOpen: false,
  busy: false,

  uploading: false,
  uploadError: "",
  pullError: "",
  pickingFile: false,
};

class ApiError extends Error {
  constructor(message, status = 0, data = null) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.data = data;
  }
}

/* ------------------------------------------------------------ formatting */
function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => (
    { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]
  ));
}

function parseTs(value) {
  if (!value) return null;
  const text = String(value);
  const normalized = /[zZ]$|[+-]\d\d:?\d\d$/.test(text) ? text : `${text}Z`;
  const date = new Date(normalized);
  return Number.isNaN(date.getTime()) ? null : date;
}

function fmtDateTime(value) {
  const date = parseTs(value);
  if (!date) return "—";
  return date.toLocaleString(undefined, {
    month: "short", day: "numeric", hour: "2-digit", minute: "2-digit",
  });
}

function fmtFullDateTime(value) {
  const date = parseTs(value);
  if (!date) return "—";
  return date.toLocaleString(undefined, {
    year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit",
  });
}

function relTime(value) {
  const date = parseTs(value);
  if (!date) return "never";
  const diff = Date.now() - date.getTime();
  if (diff < 0) return "just now";
  const sec = Math.floor(diff / 1000);
  if (sec < 45) return "just now";
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m ago`;
  const hr = Math.floor(min / 60);
  if (hr < 24) return `${hr}h ago`;
  const days = Math.floor(hr / 24);
  if (days < 30) return `${days}d ago`;
  return date.toLocaleDateString(undefined, { month: "short", day: "numeric", year: "numeric" });
}

function fmtNumber(value) {
  const num = Number(value);
  return Number.isFinite(num) ? num.toLocaleString() : "0";
}

function fmtDuration(ms) {
  const value = Number(ms);
  if (!Number.isFinite(value)) return "—";
  if (value < 1) return "<1 ms";
  if (value < 1000) return `${value.toFixed(value < 10 ? 1 : 0)} ms`;
  return `${(value / 1000).toFixed(2)} s`;
}

function fmtInterval(minutes) {
  const m = Number(minutes) || 0;
  if (m < 60) return `${m} min`;
  if (m % 1440 === 0) return `${m / 1440} day${m === 1440 ? "" : "s"}`;
  if (m % 60 === 0) return `${m / 60} hour${m === 60 ? "" : "s"}`;
  return `${m} min`;
}

function statusClass(status) {
  return status ? String(status).toLowerCase() : "none";
}

function statusLabel(status) {
  if (status === "PASSED") return "Passed";
  if (status === "WARNED") return "Warned";
  if (status === "BLOCKED") return "Blocked";
  return "No runs";
}

function sourceLabel(type) {
  if (type === "api") return "Live data API";
  if (type === "s3") return "S3 trigger";
  return "Manual upload";
}

function sourceShort(type) {
  if (type === "api") return "API";
  if (type === "s3") return "S3";
  return "Upload";
}

function statusBadge(status) {
  return `<span class="badge status ${statusClass(status)}"><span class="dot"></span>${statusLabel(status)}</span>`;
}

function sourceBadge(type) {
  const cls = ["upload", "api", "s3"].includes(type) ? type : "upload";
  return `<span class="badge source ${cls}">${escapeHtml(sourceLabel(type))}</span>`;
}

function checkByKey(checks, key) {
  return (checks || []).find((item) => item.key === key) || null;
}

function checkPillsHTML(checks) {
  if (!checks || !checks.length) return `<span class="muted">—</span>`;
  const defs = [["strict", "Strict"], ["balanced", "Balanced"], ["baseline", "Baseline"]];
  return `<span class="check-pills">${defs.map(([key, label]) => {
    const check = checkByKey(checks, key);
    const status = check ? check.status : null;
    return `<span class="cpill ${statusClass(status)}" title="${escapeHtml(label)}: ${escapeHtml(statusLabel(status))}">${label}</span>`;
  }).join("")}</span>`;
}

function failureSummaryHTML(summary, emptyText = "No rule failures.") {
  const entries = Object.entries(summary || {});
  if (!entries.length) return `<span class="muted">${escapeHtml(emptyText)}</span>`;
  return `<span class="reason-tags">${entries.map(([tag, count]) => (
    `<span class="tag">${escapeHtml(tag)}${count ? ` ×${fmtNumber(count)}` : ""}</span>`
  )).join("")}</span>`;
}

function ruleCount(ruleConfig) {
  if (!ruleConfig) return 0;
  return (
    (ruleConfig.required_columns || []).length +
    (ruleConfig.non_null_columns || []).length +
    (ruleConfig.unique_columns || []).length +
    Object.keys(ruleConfig.regex_rules || {}).length +
    Object.keys(ruleConfig.numeric_ranges || {}).length
  );
}

function cacheRuns(items) {
  for (const run of items || []) state.runCache.set(run.id, run);
}

function iconSvg(name, size = 18) {
  const paths = {
    upload: '<path d="M12 16V4"/><path d="M7 9l5-5 5 5"/><path d="M4 17v2a1 1 0 0 0 1 1h14a1 1 0 0 0 1-1v-2"/>',
    api: '<path d="M4 8h13"/><path d="M13 4l4 4-4 4"/><path d="M20 16H7"/><path d="M11 12l-4 4 4 4"/>',
    cloud: '<path d="M7 18a4 4 0 0 1-.6-7.95A5.5 5.5 0 0 1 17.2 8.6 4.2 4.2 0 0 1 17 18H7z"/><path d="M12 12v5"/><path d="M9.5 14.5L12 12l2.5 2.5"/>',
    check: '<path d="M20 6L9 17l-5-5"/>',
    alert: '<path d="M12 9v4"/><path d="M12 17h.01"/><path d="M10.3 3.9L2.4 17.5A2 2 0 0 0 4.1 20.5h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z"/>',
    trash: '<path d="M3 6h18"/><path d="M8 6V4h8v2"/><path d="M19 6l-1 14H6L5 6"/><path d="M10 11v5M14 11v5"/>',
    pencil: '<path d="M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z"/>',
    copy: '<rect x="9" y="9" width="11" height="11" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/>',
    refresh: '<path d="M21 12a9 9 0 1 1-2.6-6.4"/><path d="M21 3v6h-6"/>',
    play: '<path d="M7 4.5v15l13-7.5z"/>',
    stop: '<rect x="6" y="6" width="12" height="12" rx="2"/>',
    arrow: '<path d="M5 12h14"/><path d="M13 6l6 6-6 6"/>',
    shield: '<path d="M12 3l8 3.6V11c0 5-3.4 8.8-8 10.5C7.4 19.8 4 16 4 11V6.6L12 3z"/><path d="M8.5 12.2l2.4 2.4 4.6-4.8"/>',
  };
  return `<svg viewBox="0 0 24 24" width="${size}" height="${size}" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths[name] || ""}</svg>`;
}

/* ------------------------------------------------------------------ toasts */
function showToast(message, type = "info", timeout = 5000) {
  const root = $("#toasts");
  if (!root) return;
  while (root.children.length >= 5) root.firstElementChild.remove();
  const el = document.createElement("div");
  el.className = `toast ${type}`;
  el.setAttribute("role", type === "error" ? "alert" : "status");
  const glyph = { success: "✓", error: "✕", warning: "!", info: "i" }[type] || "i";
  el.innerHTML = `
    <span class="toast-icon" aria-hidden="true">${glyph}</span>
    <span class="toast-msg">${escapeHtml(message)}</span>
    <button type="button" class="toast-close" aria-label="Dismiss notification">✕</button>`;
  const remove = () => {
    if (!el.isConnected) return;
    el.classList.add("leaving");
    setTimeout(() => el.remove(), 220);
  };
  el.querySelector(".toast-close").addEventListener("click", remove);
  root.appendChild(el);
  if (timeout > 0) setTimeout(remove, timeout);
}

/* --------------------------------------------------------------- API client */
function errorMessageFrom(data, status) {
  if (data && typeof data === "object") {
    if (typeof data.detail === "string" && data.detail) return data.detail;
    if (Array.isArray(data.detail) && data.detail.length) {
      const first = data.detail[0];
      const loc = (first.loc || []).filter((p) => !["body", "query", "path"].includes(p)).join(".");
      return `${loc ? `${loc}: ` : ""}${first.msg || "Invalid value"}`;
    }
    if (typeof data.message === "string") return data.message;
  }
  if (typeof data === "string" && data && data.length < 300) return data;
  if (status === 401) return "Your session has expired. Please sign in again.";
  if (status === 409) return "That change conflicts with existing data.";
  if (status === 422) return "Some of the submitted values are invalid.";
  if (status === 429) return "Rate limit exceeded. Please wait a moment and try again.";
  return `Request failed (HTTP ${status}).`;
}

async function api(path, options = {}) {
  const {
    method = "GET", body, formData, headers = {}, auth = true, silent = false,
  } = options;
  const finalHeaders = { ...headers };
  if (auth && state.token) finalHeaders.Authorization = `Bearer ${state.token}`;
  let payload;
  if (formData) {
    payload = formData;
  } else if (body !== undefined) {
    finalHeaders["Content-Type"] = "application/json";
    payload = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(`${API_BASE}${path}`, {
      method, headers: finalHeaders, body: payload,
      // Bound GETs so a hung request can never strand a page on "Loading…".
      signal: method === "GET" && typeof AbortSignal !== "undefined" && AbortSignal.timeout
        ? AbortSignal.timeout(15000)
        : undefined,
    });
  } catch (_err) {
    const message = "Network error — could not reach the DataGuard API.";
    if (!silent) showToast(message, "error");
    throw new ApiError(message, 0);
  }
  if (response.status === 401 && auth) {
    handleUnauthorized();
    throw new ApiError("Your session has expired. Please sign in again.", 401);
  }
  if (response.status === 204) return null;
  const text = await response.text();
  let data = null;
  if (text) {
    try { data = JSON.parse(text); } catch { data = text; }
  }
  if (!response.ok) {
    const message = errorMessageFrom(data, response.status);
    if (!silent) showToast(message, response.status === 429 ? "warning" : "error", 6000);
    throw new ApiError(message, response.status, data);
  }
  return data;
}

/* ------------------------------------------------------------------- modal */
let modalReturnFocusEl = null;

function openModal(title, html) {
  // Remember the opener so keyboard users land back where they started.
  modalReturnFocusEl = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  $("#modalTitle").textContent = title;
  $("#modalBody").innerHTML = html;
  const root = $("#modalRoot");
  root.classList.remove("hidden");
  state.modalOpen = true;
  document.body.classList.add("modal-open");
  const closeBtn = root.querySelector(".modal-head .icon-btn");
  if (closeBtn) closeBtn.focus();
}

function closeModal() {
  const root = $("#modalRoot");
  if (root.classList.contains("hidden")) return;
  root.classList.add("hidden");
  $("#modalBody").innerHTML = "";
  state.modalOpen = false;
  document.body.classList.remove("modal-open");
  if (modalReturnFocusEl && document.contains(modalReturnFocusEl)) {
    modalReturnFocusEl.focus({ preventScroll: true });
  }
  modalReturnFocusEl = null;
}

async function copyText(text) {
  let copied = false;
  if (navigator.clipboard && window.isSecureContext) {
    try {
      await navigator.clipboard.writeText(text);
      copied = true;
    } catch {
      copied = false;
    }
  }
  if (!copied) {
    const area = document.createElement("textarea");
    area.value = text;
    area.style.position = "fixed";
    area.style.opacity = "0";
    document.body.appendChild(area);
    area.select();
    try {
      copied = document.execCommand("copy");
    } catch {
      copied = false;
    }
    area.remove();
  }
  if (copied) showToast("Copied to clipboard.", "success", 2200);
  else showToast("Could not copy automatically — select and copy the text manually.", "warning");
}

/* -------------------------------------------------------------------- auth */
function showAuthScreen() {
  document.title = DEFAULT_TITLE;
  closeModal();
  closeSidebar();
  const main = $("#main");
  if (main) main.innerHTML = "";
  const sideList = $("#sideDatasets");
  if (sideList) sideList.innerHTML = "";
  const sideCount = $("#sideDatasetCount");
  if (sideCount) sideCount.textContent = "0";
  $("#app").classList.add("hidden");
  $("#authScreen").classList.remove("hidden");
}

function clearSession() {
  state.token = "";
  state.user = null;
  localStorage.removeItem(TOKEN_KEY);
  localStorage.removeItem(USER_KEY);
  stopAutoRefresh();
}

function resetWorkspaceState() {
  stopAutoRefresh();
  stopStreamPoll();
  state.view = "overview";
  state.datasetId = null;
  state.datasetTab = "overview";
  state.datasets = [];
  state.sla = null;
  state.overview = { alerts: [], runs: [] };
  state.history = { items: [], total: 0, limit: 25, datasetId: "", status: "" };
  state.detail = null;
  state.live = null;
  state.stream = null;
  state.datasetRuns = { items: [], total: 0, limit: 25, status: "" };
  state.inspector = { items: [], total: 0, limit: 25, runId: "", runs: [] };
  state.wizard = newWizard();
  state.settingsRules = emptyDraftRules();
  state.settingsFor = null;
  state.settingsRulePrompt = "";
  state.settingsError = "";
  state.dsAlerts = [];
  state.dsRecentRuns = [];
  state.pendingInspectorRun = null;
  state.scrollToSource = false;
  state.chats = { global: [], byDataset: {} };
  state.chatPending = false;
  state.runCache = new Map();
  state.uploading = false;
  state.uploadError = "";
  state.pullError = "";
  state.pickingFile = false;
  state.busy = false;
}

function resetLocation() {
  if (location.hash) {
    history.replaceState(null, "", `${location.pathname}${location.search}`);
  }
}

function handleUnauthorized() {
  const wasSignedIn = Boolean(state.token);
  clearSession();
  resetWorkspaceState();
  resetLocation();
  showAuthScreen();
  setAuthMode("login");
  if (wasSignedIn) showToast("Your session expired. Please sign in again.", "warning");
}

function setAuthMode(mode) {
  state.authMode = mode === "register" ? "register" : "login";
  const isRegister = state.authMode === "register";
  $$(".auth-tab").forEach((tab) => {
    const active = tab.dataset.authMode === state.authMode;
    tab.classList.toggle("active", active);
    tab.setAttribute("aria-selected", active ? "true" : "false");
  });
  $("#authTitle").textContent = isRegister ? "Create your workspace" : "Sign in to DataGuard";
  $("#authSubtitle").textContent = isRegister
    ? "Start with an empty workspace and add your first dataset."
    : "Use your email and password to open your workspace.";
  $("#authSubmit").textContent = isRegister ? "Create account" : "Sign in";
  $("#authPassword").setAttribute("autocomplete", isRegister ? "new-password" : "current-password");
  const msg = $("#authMsg");
  msg.textContent = "";
  msg.className = "msg";
}

function completeAuth(result, message) {
  state.token = result.access_token;
  state.user = result.user;
  localStorage.setItem(TOKEN_KEY, state.token);
  localStorage.setItem(USER_KEY, JSON.stringify(state.user));
  $("#authPassword").value = "";
  $("#authPassword").type = "password";
  const passwordToggle = $("#passwordToggle");
  if (passwordToggle) {
    passwordToggle.textContent = "Show";
    passwordToggle.title = "Show password";
    passwordToggle.setAttribute("aria-pressed", "false");
  }
  $("#authForm").reset();
  resetWorkspaceState();
  enterApp();
  if (message) showToast(message, "success", 4200);
}

async function handleAuthSubmit(event) {
  event.preventDefault();
  const submit = $("#authSubmit");
  if (submit.disabled) return;
  const email = $("#authEmail").value.trim();
  const password = $("#authPassword").value;
  const msg = $("#authMsg");
  msg.textContent = "";
  msg.className = "msg";
  const isRegister = state.authMode === "register";
  if (!email || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) {
    msg.textContent = "Enter a valid email address.";
    msg.classList.add("error");
    return;
  }
  if (!password) {
    msg.textContent = "Enter your password.";
    msg.classList.add("error");
    return;
  }
  if (isRegister && password.length < 8) {
    msg.textContent = "Password must be at least 8 characters.";
    msg.classList.add("error");
    return;
  }
  if (new TextEncoder().encode(password).length > 72) {
    msg.textContent = "Password must be at most 72 bytes.";
    msg.classList.add("error");
    return;
  }
  submit.disabled = true;
  submit.textContent = isRegister ? "Creating account…" : "Signing in…";
  try {
    const result = await api(`/auth/${state.authMode}`, {
      method: "POST", body: { email, password }, auth: false, silent: true,
    });
    completeAuth(
      result,
      isRegister
        ? "Workspace created. Add your first dataset to get started."
        : "Welcome back.",
    );
  } catch (err) {
    msg.textContent = err.message;
    msg.classList.add("error");
  } finally {
    submit.disabled = false;
    submit.textContent = state.authMode === "register" ? "Create account" : "Sign in";
  }
}

async function handleDemoLogin() {
  const button = $("#demoLoginBtn");
  const label = $("#demoLoginLabel");
  if (!button || button.disabled) return;
  const original = label.textContent;
  button.disabled = true;
  label.textContent = "Creating demo workspace…";
  try {
    const result = await api("/auth/demo", {
      method: "POST", body: { system_id: systemId() }, auth: false, silent: true,
    });
    completeAuth(
      result,
      "Demo workspace ready — datasets you add here are saved and waiting when you return on this device.",
    );
  } catch (err) {
    showToast(err.message, "error");
  } finally {
    button.disabled = false;
    label.textContent = original;
  }
}

function signOut() {
  clearSession();
  resetWorkspaceState();
  resetLocation();
  $("#main").innerHTML = "";
  showAuthScreen();
  setAuthMode("login");
  showToast("Signed out.", "info", 2500);
}

/* ---------------------------------------------------------------- sidebar */
function closeSidebar() {
  state.sidebarOpen = false;
  $("#app").classList.remove("sidebar-open");
  $("#sidebarBackdrop").classList.remove("visible");
  const menuBtn = $("#menuBtn");
  if (menuBtn) {
    menuBtn.setAttribute("aria-expanded", "false");
    menuBtn.setAttribute("aria-label", "Open navigation");
  }
}

function openSidebar() {
  state.sidebarOpen = true;
  $("#app").classList.add("sidebar-open");
  $("#sidebarBackdrop").classList.add("visible");
  const menuBtn = $("#menuBtn");
  if (menuBtn) {
    menuBtn.setAttribute("aria-expanded", "true");
    menuBtn.setAttribute("aria-label", "Close navigation");
  }
}

function renderUserBox() {
  const email = state.user?.email || "";
  const isDemo = Boolean(state.user?.is_demo);
  $("#userEmail").textContent = email;
  $("#userEmail").title = isDemo ? `${email} (temporary demo workspace)` : email;
  $("#userAvatar").textContent = (email[0] || "U").toUpperCase();
  $("#demoBadge")?.classList.toggle("hidden", !isDemo);
}

let openDatasetMenuEl = null;
let openThemePickerEl = null;
let openChartMetricMenuEl = null;

function closeChartMetricMenu(restoreFocus = false) {
  if (!openChartMetricMenuEl) return;
  const picker = openChartMetricMenuEl;
  openChartMetricMenuEl = null;
  picker.classList.remove("open");
  const menu = picker.querySelector("[data-chart-metric-menu]");
  if (menu) menu.hidden = true;
  const toggle = picker.querySelector("[data-chart-metric-toggle]");
  if (toggle) {
    toggle.setAttribute("aria-expanded", "false");
    if (restoreFocus && toggle.isConnected) toggle.focus({ preventScroll: true });
  }
}

function openChartMetricMenu(picker, focusOption = false) {
  if (!picker) return;
  if (openChartMetricMenuEl === picker) {
    if (focusOption) {
      const active = picker.querySelector('[data-chart-metric-option][aria-checked="true"]') || picker.querySelector("[data-chart-metric-option]");
      if (active) active.focus({ preventScroll: true });
    }
    return;
  }
  closeChartMetricMenu();
  closeThemePicker();
  closeDatasetMenu();
  const menu = picker.querySelector("[data-chart-metric-menu]");
  const toggle = picker.querySelector("[data-chart-metric-toggle]");
  if (!menu || !toggle) return;
  picker.classList.add("open");
  menu.hidden = false;
  toggle.setAttribute("aria-expanded", "true");
  openChartMetricMenuEl = picker;
  if (focusOption) {
    const active = menu.querySelector('[data-chart-metric-option][aria-checked="true"]') || menu.querySelector("[data-chart-metric-option]");
    if (active) active.focus({ preventScroll: true });
  }
}

function chartMetricMenuOpen() {
  if (!openChartMetricMenuEl) return false;
  if (!openChartMetricMenuEl.isConnected) {
    openChartMetricMenuEl = null;
    return false;
  }
  return true;
}

function closeThemePicker(restoreFocus = false) {
  if (!openThemePickerEl) return;
  const picker = openThemePickerEl;
  openThemePickerEl = null;
  picker.classList.remove("open");
  const menu = picker.querySelector("[data-theme-menu]");
  if (menu) menu.hidden = true;
  const toggle = picker.querySelector("[data-theme-toggle]");
  if (toggle) {
    toggle.setAttribute("aria-expanded", "false");
    if (restoreFocus) toggle.focus();
  }
}

function openThemePicker(picker, focusOption = false) {
  if (!picker) return;
  if (openThemePickerEl === picker) {
    if (focusOption) {
      const active = picker.querySelector('[data-theme-set][aria-checked="true"]') || picker.querySelector("[data-theme-set]");
      if (active) active.focus();
    }
    return;
  }
  closeThemePicker();
  closeDatasetMenu();
  const menu = picker.querySelector("[data-theme-menu]");
  const toggle = picker.querySelector("[data-theme-toggle]");
  if (!menu || !toggle) return;
  picker.classList.add("open");
  menu.hidden = false;
  toggle.setAttribute("aria-expanded", "true");
  openThemePickerEl = picker;
  if (focusOption) {
    const active = menu.querySelector('[data-theme-set][aria-checked="true"]') || menu.querySelector("[data-theme-set]");
    if (active) active.focus();
  }
}

function closeDatasetMenu() {
  if (!openDatasetMenuEl) return;
  openDatasetMenuEl.remove();
  openDatasetMenuEl = null;
  $$("[data-dataset-menu]").forEach((btn) => btn.setAttribute("aria-expanded", "false"));
}

function openDatasetMenu(btn) {
  const id = btn.dataset.datasetMenu;
  closeDatasetMenu();
  const menu = document.createElement("div");
  menu.className = "dataset-menu";
  menu.setAttribute("role", "menu");
  menu.innerHTML = `
    <button type="button" role="menuitem" data-menu-action="rename" data-menu-id="${escapeHtml(id)}">${iconSvg("pencil", 14)} Rename</button>
    <button type="button" role="menuitem" class="danger" data-menu-action="delete" data-menu-id="${escapeHtml(id)}">${iconSvg("trash", 14)} Delete</button>`;
  document.body.appendChild(menu);
  const rect = btn.getBoundingClientRect();
  const menuWidth = menu.offsetWidth;
  const menuHeight = menu.offsetHeight;
  let top = rect.bottom + 4;
  if (top + menuHeight > window.innerHeight - 8) top = Math.max(8, rect.top - menuHeight - 4);
  let left = rect.right - menuWidth;
  if (left < 8) left = 8;
  menu.style.top = `${top}px`;
  menu.style.left = `${left}px`;
  btn.setAttribute("aria-expanded", "true");
  openDatasetMenuEl = menu;
}

function renderSidebar() {
  renderUserBox();
  const countEl = $("#sideDatasetCount");
  if (countEl) countEl.textContent = String(state.datasets.length);
  const list = $("#sideDatasets");
  if (!list) return;
  if (!state.datasets.length) {
    list.innerHTML = `<p class="side-empty">No datasets yet.<br>Add one to start monitoring.</p>`;
  } else {
    list.innerHTML = state.datasets.map((ds) => {
      const active = state.view === "dataset" && state.datasetId === ds.id;
      const status = ds.latest_run_status;
      const breach = ds.is_sla_breached
        ? `<span class="side-breach" title="Freshness SLA breached">!</span>` : "";
      return `
        <div class="side-dataset-row">
          <button type="button" class="side-dataset ${active ? "active" : ""}" data-open-dataset="${escapeHtml(ds.id)}" title="${escapeHtml(ds.name)}">
            <span class="status-dot ${statusClass(status)}" aria-hidden="true"></span>
            <span class="side-dataset-body">
              <span class="side-dataset-name">${escapeHtml(ds.name)}</span>
              <span class="side-dataset-meta">${escapeHtml(sourceShort(ds.source_type))} · ${escapeHtml(statusLabel(status))}</span>
            </span>
            ${breach}
          </button>
          <button type="button" class="side-dataset-more" data-dataset-menu="${escapeHtml(ds.id)}" aria-haspopup="menu" aria-expanded="false" aria-label="Options for ${escapeHtml(ds.name)}" title="More options">⋮</button>
        </div>`;
    }).join("");
  }
  updateSidebarActive();
}

function updateSidebarActive() {
  $$(".side-nav [data-nav]").forEach((btn) => {
    const active = state.view === btn.dataset.nav;
    btn.classList.toggle("active", active);
    if (active) btn.setAttribute("aria-current", "page");
    else btn.removeAttribute("aria-current");
  });
  $$("#sideDatasets [data-open-dataset]").forEach((btn) => {
    const active = state.view === "dataset" && state.datasetId === btn.dataset.openDataset;
    btn.classList.toggle("active", active);
  });
}

async function loadSidebar() {
  if (!state.token) return;
  try {
    const [datasets, sla] = await Promise.all([
      api("/datasets", { silent: true }),
      api("/sla/status", { silent: true }),
    ]);
    state.datasets = datasets || [];
    state.sla = sla;
    renderSidebar();
  } catch (err) {
    if (err instanceof ApiError && err.status === 401) return;
  }
}

const DEFAULT_TITLE = "DataGuard — Data Quality & SLA Monitoring";

function setTopbar(title, meta = "") {
  const titleEl = $("#topbarTitle");
  if (titleEl) titleEl.textContent = title;
  const metaEl = $("#topbarMeta");
  if (metaEl) metaEl.innerHTML = meta;
  // Keep the browser tab useful when several DataGuard tabs are open.
  document.title = title ? `${title} · DataGuard` : DEFAULT_TITLE;
}

/* ------------------------------------------------------------------ router */
function parseHash() {
  const raw = (location.hash || "#/overview").replace(/^#\/?/, "");
  const parts = raw.split("/").filter(Boolean).map((part) => {
    try { return decodeURIComponent(part); } catch { return part; }
  });
  if (parts[0] === "dataset" && parts[1]) {
    const tab = DATASET_TABS.includes(parts[2]) ? parts[2] : "overview";
    return { view: "dataset", datasetId: parts[1], datasetTab: tab };
  }
  if (["overview", "history", "new"].includes(parts[0])) return { view: parts[0] };
  return { view: "overview" };
}

function go(hash) {
  if (location.hash === hash) {
    handleRoute();
  } else {
    location.hash = hash;
  }
}

function scrollToSourcePanel() {
  const panel = $("#sourcePanel");
  if (panel) panel.scrollIntoView({ behavior: "smooth", block: "start" });
}

function armUploadPicker(input) {
  if (!input) return;
  state.pickingFile = true;
  const clear = () => { state.pickingFile = false; };
  // Failsafe: never strand the picker guard if change/cancel/focus never fire
  // (e.g. a browser quirk) — the Upload button must always work again.
  setTimeout(clear, 60000);
  input.addEventListener("change", clear, { once: true });
  input.addEventListener("cancel", clear, { once: true });
  window.addEventListener("focus", () => setTimeout(clear, 400), { once: true });
  input.click();
}

function openUploadPicker() {
  if (!state.detail) return;
  if (state.busy) {
    showToast("Another action is in progress — try again in a moment.", "warning", 3000);
    return;
  }
  const existing = $("#uploadInput");
  if (existing) {
    armUploadPicker(existing);
    return;
  }
  // The dropzone (and its file input) only exists on the Overview tab. From
  // other dataset tabs, use a transient input so "Upload file" still works.
  $$("input[data-transient-upload]").forEach((el) => el.remove());
  const input = document.createElement("input");
  input.type = "file";
  input.accept = ".csv,.parquet,.json";
  input.className = "file-input-hidden";
  input.dataset.transientUpload = "1";
  input.addEventListener("change", () => {
    state.pickingFile = false;
    const file = input.files && input.files[0];
    input.remove();
    if (file) uploadFile(file, { trigger: false });
  }, { once: true });
  document.body.appendChild(input);
  armUploadPicker(input);
}

function setUploadButtonBusy(busy) {
  const btn = $(".dataset-head-actions [data-action='pick-upload']");
  if (!btn) return;
  btn.disabled = Boolean(busy);
  btn.innerHTML = `${iconSvg("upload", 15)} ${busy ? "Uploading…" : "Upload file"}`;
}

function openNewDataset(presetSource = null) {
  state.wizard = newWizard(presetSource || "upload", presetSource ? 2 : 1);
  closeSidebar();
  go("#/new");
}

function resetDatasetState() {
  state.detail = null;
  state.live = null;
  state.stream = null;
  state.loadError = null;
  state.uploadError = "";
  state.pullError = "";
  state.datasetRuns = { items: [], total: 0, limit: 25, status: "" };
  state.inspector = { items: [], total: 0, limit: 25, runId: "", runs: [] };
  state.settingsRules = emptyDraftRules();
  state.settingsFor = null;
  state.settingsRulePrompt = "";
  state.settingsError = "";
  state.dsAlerts = [];
  state.dsRecentRuns = [];
}

function handleRoute() {
  if (!state.token) {
    showAuthScreen();
    return;
  }
  const route = parseHash();
  if (route.view !== "dataset" || route.datasetTab !== "overview") {
    state.scrollToSource = false;
  }
  closeSidebar();
  window.scrollTo(0, 0);
  if (route.view === "dataset") {
    const changed = state.datasetId !== route.datasetId;
    const tabChanged = state.datasetTab !== route.datasetTab;
    state.view = "dataset";
    state.datasetId = route.datasetId;
    state.datasetTab = route.datasetTab;
    if (changed) {
      resetDatasetState();
      setTopbar("Dataset", "");
      renderDatasetView();
    }
    if (tabChanged && route.datasetTab === "settings") state.settingsFor = null;
    updateSidebarActive();
    loadSidebar();
    loadDatasetView({ initial: changed || tabChanged });
    return;
  }
  state.view = route.view;
  state.datasetId = null;
  state.detail = null;
  updateSidebarActive();
  if (route.view === "overview") {
    loadOverviewView();
  } else if (route.view === "history") {
    loadHistoryView({ reset: true });
  } else if (route.view === "new") {
    if (!state.wizard) state.wizard = newWizard();
    renderWizard();
    loadSidebar();
  }
}

function enterApp() {
  $("#authScreen").classList.add("hidden");
  $("#app").classList.remove("hidden");
  renderUserBox();
  startAutoRefresh();
  startStreamPoll();
  refreshByokStatus();
  handleRoute();
}

function startAutoRefresh() {
  stopAutoRefresh();
  // The whole dashboard refreshes every second. autoRefresh skips a tick
  // while the user is interacting (typing, modal/menu open, pointer resting
  // on a control) so the page never rebuilds under an in-progress click;
  // the next 1s tick picks the refresh up.
  state.autoTimer = setInterval(autoRefresh, 1000);
}

function stopAutoRefresh() {
  if (state.autoTimer) {
    clearInterval(state.autoTimer);
    state.autoTimer = null;
  }
}

function startStreamPoll() {
  stopStreamPoll();
  updateLiveClock();
  pollCacheStats();
  state.streamTimer = setInterval(() => {
    updateLiveClock();
    pollStream();
    pollInspector();
    pollCacheStats();
  }, 1000);
}

function fmtCacheLatency(ms) {
  return `${ms < 1 ? ms.toFixed(2) : ms.toFixed(1)} ms`;
}

async function pollCacheStats() {
  const el = $("#cacheStat");
  if (!el || !state.token) return;
  try {
    const res = await fetch("/health");
    if (!res.ok) return;
    const data = await res.json();
    const hits = Number(data.cache_hits || 0);
    const misses = Number(data.cache_misses || 0);
    const avg = Number(data.cache_avg_hit_latency_ms || 0);
    const last = Number(data.cache_last_hit_latency_ms || 0);
    const rate = Number(data.cache_hit_rate_pct || 0);
    if (!hits) {
      el.textContent = "Cache hit latency —";
      el.title = "No cache hits yet — average cache hit latency and hit rate";
      return;
    }
    el.textContent = `Cache hit latency ${fmtCacheLatency(avg)} · ${rate.toFixed(1)}% hits`;
    el.title = `Average hit ${fmtCacheLatency(avg)} · last hit ${fmtCacheLatency(last)} · ${fmtNumber(hits)} hits / ${fmtNumber(misses)} misses`;
  } catch (_err) {
    // Keep the last shown cache stat; the next 1s tick retries.
  }
}

function updateLiveClock() {
  const el = $("#liveClock");
  if (el) el.textContent = new Date().toLocaleTimeString("en-GB", { hour12: false });
}

function stopStreamPoll() {
  if (state.streamTimer) {
    clearInterval(state.streamTimer);
    state.streamTimer = null;
  }
}

async function pollStream() {
  if (
    state.view !== "dataset" ||
    state.datasetTab !== "overview" ||
    !state.detail ||
    state.detail.source_type !== "api" ||
    !state.token ||
    state.busy ||
    document.hidden
  ) return;
  if (!$("#streamPanelBody")) return;
  const id = state.detail.id;
  const [data, liveData, fresh] = await Promise.all([
    api(`/datasets/${id}/live/stream`, { silent: true }).catch(() => null),
    api(`/datasets/${id}/live`, { silent: true }).catch(() => null),
    api(`/datasets/${id}`, { silent: true }).catch(() => null),
  ]);
  if (!state.detail || state.detail.id !== id) return;
  // An action (Start/Stop pull, upload, …) began while this poll was in
  // flight: everything fetched here predates its commit, so applying it
  // would resurrect the pre-click stream_enabled/detail. Drop the batch;
  // the next 1s poll (busy clear again) refetches fresh state.
  if (state.busy) return;
  if (data && data.dataset_id === id) {
    state.stream = data;
    const el = $("#streamPanelBody");
    if (el) el.innerHTML = streamBodyHTML(data, state.detail);
  }
  if (liveData && liveData.dataset_id === id) {
    const fingerprint = JSON.stringify(liveData);
    if (fingerprint !== state._liveFp) {
      // Streaming updates can arrive every second. Swapping the whole panel
      // while the metric dropdown is focused or hovered destroys the select
      // and closes its native menu mid-interaction, so defer the swap.
      const active = document.activeElement;
      const metricBusy = chartMetricMenuOpen() || Boolean(active && active.closest && active.closest("[data-chart-metric-picker]"));
      const chartControlsHovered = Boolean(document.querySelector("#livePanel .live-chart-head:hover, #livePanel [data-chart-metric-picker]:hover"));
      if (!metricBusy && !chartControlsHovered) {
        state._liveFp = fingerprint;
        state.live = liveData;
        const holder = document.createElement("div");
        holder.innerHTML = liveTrackingHTML(state.detail);
        const freshPanel = holder.firstElementChild;
        const oldPanel = $("#livePanel");
        if (oldPanel && freshPanel) oldPanel.replaceWith(freshPanel);
      }
    }
  }
  if (fresh && fresh.id === id) {
    const detailFp = JSON.stringify([
      fresh.latest_run ? fresh.latest_run.id : null,
      fresh.run_count, fresh.passed_runs, fresh.warned_runs, fresh.blocked_runs,
      fresh.quarantine_count, fresh.open_alert_count, fresh.is_sla_breached,
      fresh.last_ingested_at, fresh.source_config?.stream_enabled,
    ]);
    if (detailFp !== state._detailFp) {
      state._detailFp = detailFp;
      state.detail = fresh;
      const setKpi = (key, val) => {
        const el = document.querySelector(`[data-kpi="${key}"] .kpi-value`);
        if (el) el.textContent = fmtNumber(val);
      };
      setKpi("total", fresh.run_count);
      setKpi("passed", fresh.passed_runs);
      setKpi("warned", fresh.warned_runs);
      setKpi("blocked", fresh.blocked_runs);
      setKpi("quarantine", fresh.quarantine_count);
      setKpi("alerts", fresh.open_alert_count);
      const badges = document.querySelector("#datasetBadges");
      if (badges) badges.innerHTML = datasetBadgesHTML(fresh);
      const sub = document.querySelector("#datasetSubline");
      if (sub) sub.textContent = datasetSublineText(fresh);
      const setTabCount = (tab, val) => {
        const btn = document.querySelector(`[data-dataset-tab="${tab}"]`);
        if (!btn) return;
        const pill = btn.querySelector(".tab-count");
        if (pill) pill.textContent = val ? String(val) : "";
        else if (val > 0) btn.insertAdjacentHTML("beforeend", `<span class="tab-count">${val}</span>`);
      };
      setTabCount("history", fresh.run_count);
      setTabCount("inspector", fresh.quarantine_count);
      setTopbar(fresh.name, `${sourceShort(fresh.source_type)} · ${statusLabel(fresh.latest_run_status)}`);
    }
  }
}

// Bumped on every real user scroll gesture (wheel/touch). The auto-refresh
// scroll restore compares it before/after refreshing: if the user scrolled
// while the refresh was in flight, restoring the pre-refresh position would
// yank them back — the every-second "scroll fights me" glitch.
let userScrollSeq = 0;

async function autoRefresh() {
  if (document.hidden || state.modalOpen || !state.token || state.busy || state.pickingFile || state._refreshing) return;
  if (chartMetricMenuOpen()) return;
  const active = document.activeElement;
  if (active && (["INPUT", "TEXTAREA", "SELECT"].includes(active.tagName)
    || (active.closest && active.closest("[data-chart-metric-picker]")))) return;
  if (state.view === "new") return;
  if (openDatasetMenuEl) return;
  if (document.querySelector("button:hover, a:hover, select:hover, input:hover, textarea:hover")) return;
  if (state.view === "dataset" && ["settings", "copilot"].includes(state.datasetTab)) {
    loadSidebar();
    return;
  }
  state._refreshing = true;
  try {
    // Every-second refresh must not yank the page back to the top — but if
    // the user scrolled during the refresh, leave their new position alone.
    const scrollY = window.scrollY;
    const scrollSeq = userScrollSeq;
    const view = state.view;
    const datasetId = state.datasetId;
    const datasetTab = state.datasetTab;
    await refreshCurrentView(true);
    if (state.view === view && state.datasetId === datasetId && state.datasetTab === datasetTab
      && userScrollSeq === scrollSeq) {
      window.scrollTo({ top: scrollY, left: 0, behavior: "instant" });
    }
  } finally {
    state._refreshing = false;
  }
}

async function refreshCurrentView(silent = false) {
  if (!state.token) return;
  try {
    if (state.view === "overview") {
      await loadOverviewView({ silent });
    } else if (state.view === "history") {
      await loadSidebar();
      await loadHistoryView({ reset: true, silent });
    } else if (state.view === "new") {
      await loadSidebar();
    } else if (state.view === "dataset") {
      await loadSidebar();
      if (state.datasetTab === "settings") {
        // Keep the in-progress settings form intact on manual refresh.
      } else {
        await loadDatasetView({ silent });
      }
    }
    if (!silent) showToast("Refreshed.", "info", 1800);
  } catch (err) {
    if (!(err instanceof ApiError)) throw err;
  }
}
/* ---------------------------------------------------- shared run/check HTML */
function checkCardHTML(check) {
  if (!check) return "";
  const cls = statusClass(check.status);
  const isBaseline = check.key === "baseline";
  const stats = isBaseline
    ? `<div class="check-stats two">
        <div><span class="cs-num">${fmtNumber(check.total_rows)}</span><span class="cs-label">rows scanned</span></div>
        <div><span class="cs-num">${fmtNumber(check.invalid_rows)}</span><span class="cs-label">invalid rows</span></div>
      </div>`
    : `<div class="check-stats">
        <div><span class="cs-num">${fmtNumber(check.valid_rows)}</span><span class="cs-label">valid rows</span></div>
        <div><span class="cs-num">${fmtNumber(check.invalid_rows)}</span><span class="cs-label">invalid rows</span></div>
        <div><span class="cs-num">${fmtNumber(check.hard_failures)}</span><span class="cs-label">hard failures</span></div>
        <div><span class="cs-num">${fmtNumber(check.soft_failures)}</span><span class="cs-label">soft failures</span></div>
      </div>`;
  return `
    <div class="check-card ${cls}">
      <div class="check-head">
        <div class="check-title">
          <span class="check-name">${escapeHtml(check.name)}</span>
          <span class="check-desc">${escapeHtml(check.description || "")}</span>
        </div>
        ${statusBadge(check.status)}
      </div>
      ${stats}
      <div class="check-failures">
        <span class="mini-label">Failure breakdown</span>
        ${failureSummaryHTML(check.failure_summary)}
      </div>
    </div>`;
}

function checkCardsHTML(checks) {
  const list = checks || [];
  if (!list.length) return `<div class="empty-inline">No check results recorded for this run.</div>`;
  const order = ["strict", "balanced", "baseline"];
  const ordered = [...list].sort((a, b) => order.indexOf(a.key) - order.indexOf(b.key));
  return `<div class="check-grid">${ordered.map(checkCardHTML).join("")}</div>`;
}

function runsTableHTML(items, { showDataset = true, compact = false } = {}) {
  if (!items.length) return `<div class="empty-inline">No ingestion runs yet.</div>`;
  if (compact) {
    return `
    <div class="table-wrap">
      <table class="data-table compact">
        <thead>
          <tr>
            <th>Time</th>
            ${showDataset ? "<th>Dataset</th>" : ""}
            <th>Source</th>
            <th>Status</th>
            <th>Checks</th>
            <th class="num">Rows</th>
          </tr>
        </thead>
        <tbody>
          ${items.map((run) => `
            <tr class="clickable" data-open-run="${escapeHtml(run.id)}">
              <td class="nowrap" title="${escapeHtml(fmtFullDateTime(run.created_at))}">${escapeHtml(fmtDateTime(run.created_at))}</td>
              ${showDataset ? `<td><span class="ds-cell ds-cell-clip">${escapeHtml(run.dataset_name)}</span></td>` : ""}
              <td>${sourceBadge(run.source_type)}</td>
              <td>${statusBadge(run.status)}</td>
              <td>${checkPillsHTML(run.checks)}</td>
              <td class="num nowrap">${fmtNumber(run.valid_rows)} / ${fmtNumber(run.total_rows)}</td>
            </tr>`).join("")}
        </tbody>
      </table>
    </div>`;
  }
  return `
    <div class="table-wrap">
      <table class="data-table">
        <thead>
          <tr>
            <th>Time</th>
            ${showDataset ? "<th>Dataset</th>" : ""}
            <th>Source</th>
            <th>Status</th>
            <th>Checks</th>
            <th class="num" title="Valid rows / total rows">Valid / total</th>
            <th class="num">Invalid</th>
            <th class="num">Quarantined</th>
            <th class="num">Duration</th>
            <th></th>
          </tr>
        </thead>
        <tbody>
          ${items.map((run) => `
            <tr class="clickable" data-open-run="${escapeHtml(run.id)}">
              <td class="nowrap" title="${escapeHtml(fmtFullDateTime(run.created_at))}">${escapeHtml(fmtDateTime(run.created_at))}</td>
              ${showDataset ? `<td><span class="ds-cell">${escapeHtml(run.dataset_name)}</span></td>` : ""}
              <td>${sourceBadge(run.source_type)}</td>
              <td>${statusBadge(run.status)}</td>
              <td>${checkPillsHTML(run.checks)}</td>
              <td class="num">${fmtNumber(run.valid_rows)} / ${fmtNumber(run.total_rows)}</td>
              <td class="num ${run.invalid_rows ? "bad" : ""}">${fmtNumber(run.invalid_rows)}</td>
              <td class="num">${fmtNumber(run.quarantined_rows)}${run.quarantine_truncated ? "+" : ""}</td>
              <td class="num nowrap">${fmtDuration(run.execution_ms)}</td>
              <td class="num"><button type="button" class="btn ghost tiny" data-open-run="${escapeHtml(run.id)}">Details</button></td>
            </tr>`).join("")}
        </tbody>
      </table>
    </div>`;
}

function alertItemHTML(alert, { showDataset = true } = {}) {
  const cls = alert.resolved ? "resolved" : (alert.alert_type === "FRESHNESS_BREACH" ? "breach" : "quality");
  const typeLabel = alert.alert_type === "FRESHNESS_BREACH" ? "Freshness SLA" : "Quality run";
  return `
    <div class="alert-item ${cls}">
      <div class="alert-main">
        <div class="alert-top">
          <span class="badge alert-type">${typeLabel}</span>
          ${showDataset && alert.dataset_name ? `<button type="button" class="link-btn" data-open-dataset="${escapeHtml(alert.dataset_id)}">${escapeHtml(alert.dataset_name)}</button>` : ""}
          <span class="muted small">${escapeHtml(relTime(alert.created_at))}</span>
        </div>
        <p class="alert-msg">${escapeHtml(alert.message)}</p>
      </div>
      ${alert.resolved
        ? `<span class="badge neutral">Resolved</span>`
        : `<button type="button" class="btn ghost small" data-resolve-alert="${escapeHtml(alert.id)}">Resolve</button>`}
    </div>`;
}

function checkMetricsHTML(metrics) {
  const defs = [
    ["strict", "Every row must pass; any failing row blocks this check."],
    ["balanced", "Hard failures block; up to 2% soft failures warn instead."],
    ["baseline", "Required columns exist and the file has at least one row."],
  ];
  return defs.map(([key, desc]) => {
    const metric = (metrics && metrics[key]) || { name: key, passed: 0, warned: 0, blocked: 0, no_runs: 0 };
    const evaluated = metric.passed + metric.warned + metric.blocked;
    const pct = (n) => (evaluated ? Math.round((n / evaluated) * 100) : 0);
    const name = metric.name || (key[0].toUpperCase() + key.slice(1));
    return `
      <div class="metric-card ${key}">
        <div class="metric-head">
          <strong>${escapeHtml(name)}</strong>
          <span class="metric-total">${fmtNumber(evaluated)} latest run${evaluated === 1 ? "" : "s"}</span>
        </div>
        <p class="metric-desc">${desc}</p>
        <div class="metric-bar" aria-hidden="true">
          <span class="seg passed" style="width:${pct(metric.passed)}%"></span>
          <span class="seg warned" style="width:${pct(metric.warned)}%"></span>
          <span class="seg blocked" style="width:${pct(metric.blocked)}%"></span>
        </div>
        <div class="metric-legend">
          <span><i class="ld passed"></i>${fmtNumber(metric.passed)} passed</span>
          <span><i class="ld warned"></i>${fmtNumber(metric.warned)} warned</span>
          <span><i class="ld blocked"></i>${fmtNumber(metric.blocked)} blocked</span>
          ${metric.no_runs ? `<span><i class="ld none"></i>${fmtNumber(metric.no_runs)} no runs</span>` : ""}
        </div>
      </div>`;
  }).join("");
}

/* ----------------------------------------------------------- global overview */
function overviewEmptyHTML() {
  const options = [
    ["upload", "Manual upload", "Upload CSV, Parquet, or JSON files from your browser whenever you have new data.", "upload"],
    ["api", "Live data API", "Point DataGuard at an HTTP(S) endpoint that returns CSV, Parquet, or JSON (converted to CSV) and pull on demand.", "api"],
    ["s3", "S3 trigger", "Get a per-dataset trigger token and POST files from your S3 event pipeline.", "cloud"],
  ];
  return `
    <div class="empty-hero card">
      <div class="empty-hero-icon">${iconSvg("shield", 30)}</div>
      <p class="eyebrow">Workspace ready</p>
      <h2>Your workspace is empty — add your first dataset</h2>
      <p class="page-sub narrow">Choose how data arrives. Rules are optional and can be added now or later. Every ingestion evaluates Strict, Balanced, and Baseline checks and stores the full details.</p>
      <div class="source-options">
        ${options.map(([type, title, desc, icon]) => `
          <button type="button" class="source-option" data-quick-add="${type}">
            <span class="source-icon ${type}">${iconSvg(icon, 22)}</span>
            <span class="source-body">
              <strong>${title}</strong>
              <span>${desc}</span>
            </span>
            <span class="source-arrow">${iconSvg("arrow", 16)}</span>
          </button>`).join("")}
      </div>
      <div class="steps-strip">
        <div class="step-item"><span class="step-num">1</span><div><strong>Add a dataset</strong><span>Pick a source and set its SLA interval.</span></div></div>
        <div class="step-item"><span class="step-num">2</span><div><strong>Send data</strong><span>Upload, pull from the API, or trigger from S3.</span></div></div>
        <div class="step-item"><span class="step-num">3</span><div><strong>Review all three checks</strong><span>Inspect quarantined rows, history, and Copilot answers.</span></div></div>
      </div>
    </div>`;
}

function renderOverviewView() {
  const sla = state.sla;
  const datasets = state.datasets;
  setTopbar("Overview", `${datasets.length} dataset${datasets.length === 1 ? "" : "s"}`);
  const main = $("#main");
  if (!datasets.length) {
    main.innerHTML = `
      <div class="page-head">
        <div>
          <p class="eyebrow">Workspace monitor</p>
          <h1>Overview</h1>
          <p class="page-sub">Freshness SLAs, quality checks, and alerts across every dataset.</p>
        </div>
        <div class="page-actions">
          <button type="button" class="btn primary" data-nav="new">+ Add dataset</button>
        </div>
      </div>
      ${overviewEmptyHTML()}`;
    return;
  }

  const openAlerts = state.overview.alerts.filter((alert) => !alert.resolved);
  const datasetRows = datasets.map((ds) => {
    const lastRun = ds.last_run_at || ds.last_ingested_at;
    return `
      <tr class="clickable" data-open-dataset="${escapeHtml(ds.id)}">
        <td>
          <div class="ds-name-cell">
            <span class="status-dot ${statusClass(ds.latest_run_status)}"></span>
            <div>
              <strong>${escapeHtml(ds.name)}</strong>
              <span class="muted small">${ruleCount(ds.rule_config)} rule${ruleCount(ds.rule_config) === 1 ? "" : "s"} · SLA every ${escapeHtml(fmtInterval(ds.sla_interval_minutes))}</span>
            </div>
          </div>
        </td>
        <td>${sourceBadge(ds.source_type)}</td>
        <td>${statusBadge(ds.latest_run_status)}</td>
        <td>${checkPillsHTML(ds.latest_checks)}</td>
        <td class="nowrap">${escapeHtml(relTime(lastRun))}</td>
        <td>${ds.is_sla_breached ? `<span class="badge danger">SLA breached</span>` : `<span class="badge neutral">Fresh</span>`}</td>
        <td class="num"><button type="button" class="btn ghost tiny" data-open-dataset="${escapeHtml(ds.id)}">Open →</button></td>
      </tr>`;
  }).join("");

  main.innerHTML = `
    <div class="page-head">
      <div>
        <p class="eyebrow">Workspace monitor</p>
        <h1>Overview</h1>
        <p class="page-sub">Freshness SLAs, quality checks, and alerts across every dataset.</p>
      </div>
      <div class="page-actions">
        <button type="button" class="btn ghost" data-nav="history">Run history</button>
        <button type="button" class="btn primary" data-nav="new">+ Add dataset</button>
      </div>
    </div>

    <div class="kpi-grid">
      <div class="kpi accent-teal">
        <span class="kpi-label">SLA compliance</span>
        <span class="kpi-value">${escapeHtml(String(sla ? sla.compliance_pct : 100))}%</span>
        <span class="kpi-sub">${sla ? `${sla.compliant_datasets} of ${sla.total_datasets}` : "—"} dataset${sla && sla.total_datasets === 1 ? "" : "s"} compliant</span>
      </div>
      <div class="kpi">
        <span class="kpi-label">Datasets</span>
        <span class="kpi-value">${fmtNumber(datasets.length)}</span>
        <span class="kpi-sub">Monitored in this workspace</span>
      </div>
      <div class="kpi ${sla && sla.active_breaches ? "accent-danger" : ""}">
        <span class="kpi-label">Active breaches</span>
        <span class="kpi-value">${fmtNumber(sla ? sla.active_breaches : 0)}</span>
        <span class="kpi-sub">Freshness or blocked latest run</span>
      </div>
      <div class="kpi ${sla && sla.unresolved_alerts ? "accent-warn" : ""}">
        <span class="kpi-label">Unresolved alerts</span>
        <span class="kpi-value">${fmtNumber(sla ? sla.unresolved_alerts : 0)}</span>
        <span class="kpi-sub">Quality and freshness alerts</span>
      </div>
      <div class="kpi">
        <span class="kpi-label">Total runs</span>
        <span class="kpi-value">${fmtNumber(sla ? sla.total_runs : 0)}</span>
        <span class="kpi-sub">${fmtNumber(sla ? sla.blocked_runs : 0)} blocked overall</span>
      </div>
    </div>

    <section class="card">
      <div class="card-head">
        <div>
          <h2>Check performance</h2>
          <p class="card-sub">Every run evaluates all three checks. Overall status follows the Balanced gate; Strict and Baseline results are reported alongside.</p>
        </div>
      </div>
      <div class="metric-grid">${checkMetricsHTML(sla && sla.check_metrics)}</div>
    </section>

    <section class="card">
      <div class="card-head">
        <div>
          <h2>Datasets</h2>
          <p class="card-sub">Click a dataset to open its monitor, history, inspector, copilot, and settings.</p>
        </div>
        <button type="button" class="btn ghost small" data-nav="new">+ Add dataset</button>
      </div>
      <div class="table-wrap">
        <table class="data-table">
          <thead>
            <tr><th>Dataset</th><th>Source</th><th>Latest run</th><th>Checks</th><th>Last activity</th><th>SLA</th><th></th></tr>
          </thead>
          <tbody>${datasetRows}</tbody>
        </table>
      </div>
    </section>

    <div class="overview-columns runs-wide">
      <section class="card">
        <div class="card-head">
          <div>
            <h2>Recent runs</h2>
            <p class="card-sub">Latest ingestions across every source. Click a row for full check details.</p>
          </div>
          <button type="button" class="btn ghost small" data-nav="history">View all history →</button>
        </div>
        ${runsTableHTML(state.overview.runs, { showDataset: true, compact: true })}
      </section>

      <section class="card">
        <div class="card-head">
          <div>
            <h2>Open alerts</h2>
            <p class="card-sub">${openAlerts.length} unresolved</p>
          </div>
        </div>
        <div class="alert-list">
          ${openAlerts.length
            ? openAlerts.map((alert) => alertItemHTML(alert, { showDataset: true })).join("")
            : `<div class="empty-inline">No open alerts. Clean runs and fresh SLAs all around.</div>`}
        </div>
      </section>
    </div>`;
}

async function loadOverviewView({ silent = false } = {}) {
  try {
    const [datasets, sla, alerts, runs] = await Promise.all([
      api("/datasets", { silent }),
      api("/sla/status", { silent }),
      api("/alerts?resolved=false&limit=25", { silent }),
      api("/runs?limit=8", { silent }),
    ]);
    state.datasets = datasets || [];
    state.sla = sla;
    state.overview = { alerts: alerts || [], runs: (runs && runs.items) || [] };
    cacheRuns(state.overview.runs);
    renderSidebar();
    renderOverviewView();
  } catch (err) {
    if (err instanceof ApiError) return;
    throw err;
  }
}

/* ------------------------------------------------------------ global history */
function historyFilterBarHTML() {
  const h = state.history;
  return `
    <div class="filters-bar card">
      <label class="filter-field">
        <span>Dataset</span>
        <select id="historyDatasetFilter">
          <option value="">All datasets</option>
          ${state.datasets.map((ds) => `<option value="${escapeHtml(ds.id)}" ${h.datasetId === ds.id ? "selected" : ""}>${escapeHtml(ds.name)}</option>`).join("")}
        </select>
      </label>
      <label class="filter-field">
        <span>Status</span>
        <select id="historyStatusFilter">
          <option value="">All statuses</option>
          ${STATUS_OPTIONS.map((s) => `<option value="${s}" ${h.status === s ? "selected" : ""}>${statusLabel(s)}</option>`).join("")}
        </select>
      </label>
      <div class="filters-summary">
        <span class="muted small">${fmtNumber(h.items.length)} of ${fmtNumber(h.total)} run${h.total === 1 ? "" : "s"}</span>
        ${(h.datasetId || h.status) ? `<button type="button" class="btn ghost small" data-clear-history-filters>Clear filters</button>` : ""}
      </div>
    </div>`;
}

function renderHistoryView() {
  const h = state.history;
  setTopbar("History", `${fmtNumber(h.total)} run${h.total === 1 ? "" : "s"}`);
  const main = $("#main");
  const filtered = Boolean(h.datasetId || h.status);
  const body = h.items.length
    ? `${runsTableHTML(h.items, { showDataset: true })}
       <div class="load-more-row">
         ${h.items.length < h.total
           ? `<button type="button" class="btn ghost" data-load-more-runs>Load more runs (${fmtNumber(h.items.length)} of ${fmtNumber(h.total)})</button>`
           : `<span class="muted small">All ${fmtNumber(h.total)} run${h.total === 1 ? "" : "s"} loaded.</span>`}
       </div>`
    : `<div class="empty-inline tall">
         ${filtered
           ? `No runs match these filters. <button type="button" class="link-btn" data-clear-history-filters>Clear filters</button>`
           : `No ingestion runs yet. Add a dataset, then upload a file, pull from its API, or send an S3 trigger event.`}
       </div>`;

  main.innerHTML = `
    <div class="page-head">
      <div>
        <p class="eyebrow">Ingestion log</p>
        <h1>History</h1>
        <p class="page-sub">Every upload, Live data API pull, and S3 trigger run with all three check results.</p>
      </div>
      <div class="page-actions">
        <button type="button" class="btn primary" data-nav="new">+ Add dataset</button>
      </div>
    </div>
    ${historyFilterBarHTML()}
    <section class="card">
      <div class="card-head">
        <div>
          <h2>Ingestion runs</h2>
          <p class="card-sub">Newest first. Click any row for check details, failure breakdown, and quarantine links.</p>
        </div>
      </div>
      ${body}
    </section>`;
}

async function loadHistoryView({ reset = false, silent = false } = {}) {
  const h = state.history;
  if (!state.datasets.length) await loadSidebar();
  if (reset) {
    h.items = [];
    h.total = 0;
  }
  const params = new URLSearchParams();
  params.set("limit", String(h.limit));
  params.set("offset", String(reset ? 0 : h.items.length));
  if (h.datasetId) params.set("dataset_id", h.datasetId);
  if (h.status) params.set("status", h.status);
  try {
    const page = await api(`/runs?${params.toString()}`, { silent });
    const items = (page && page.items) || [];
    cacheRuns(items);
    h.items = reset ? items : [...h.items, ...items];
    h.total = page ? page.total : h.items.length;
    renderSidebar();
    if (state.view === "history") renderHistoryView();
  } catch (err) {
    if (err instanceof ApiError) return;
    throw err;
  }
}

/* --------------------------------------------------------------- run details */
function runModalHTML(run) {
  const checks = run.checks || [];
  const checkStatuses = checks.map((check) => `${check.name} ${check.status}`).join(" · ");
  return `
    <div class="run-modal-top">
      <div>
        <div class="run-modal-title">
          <strong>${escapeHtml(run.dataset_name)}</strong>
          ${statusBadge(run.status)}
          ${sourceBadge(run.source_type)}
        </div>
        <p class="muted small">Started ${escapeHtml(fmtFullDateTime(run.created_at))}</p>
      </div>
      <div class="run-modal-actions">
        ${run.quarantined_rows > 0 ? `<button type="button" class="btn ghost small" data-open-inspector-run="${escapeHtml(run.id)}" data-dataset-id="${escapeHtml(run.dataset_id)}">Open in Inspector</button>` : ""}
        <button type="button" class="btn primary small" data-open-dataset="${escapeHtml(run.dataset_id)}">Open dataset</button>
      </div>
    </div>

    <div class="detail-grid">
      <div><span class="detail-label">Run ID</span><code class="detail-value">${escapeHtml(run.id)}</code></div>
      <div><span class="detail-label">Duration</span><span class="detail-value">${escapeHtml(fmtDuration(run.execution_ms))}</span></div>
      <div><span class="detail-label">Total rows</span><span class="detail-value">${fmtNumber(run.total_rows)}</span></div>
      <div><span class="detail-label">Valid rows</span><span class="detail-value ok">${fmtNumber(run.valid_rows)}</span></div>
      <div><span class="detail-label">Invalid rows</span><span class="detail-value ${run.invalid_rows ? "bad" : ""}">${fmtNumber(run.invalid_rows)}</span></div>
      <div><span class="detail-label">Quarantined rows</span><span class="detail-value">${fmtNumber(run.quarantined_rows)}${run.quarantine_truncated ? " (truncated)" : ""}</span></div>
    </div>

    ${checkStatuses ? `<p class="check-summary-line">${escapeHtml(checkStatuses)}</p>` : ""}
    <h3 class="modal-section-title">Data in this run</h3>
    <div id="runDataSection"><div class="empty-inline">Loading run data…</div></div>
    <h3 class="modal-section-title">All three checks</h3>
    ${checkCardsHTML(checks)}
    <h3 class="modal-section-title">Failure summary</h3>
    <div class="failure-box">${failureSummaryHTML(run.failure_summary, "No failures recorded.")}</div>`;
}

function runDataHTML(data) {
  if (!data || data.source === "unavailable" || !(data.rows || []).length) {
    return `<div class="empty-inline">No stored rows for this run — its data has rolled out of the retention window.</div>`;
  }
  const cols = (data.columns || []).slice(0, 8);
  const rows = (data.rows || []).slice(0, 10);
  const profileRows = (data.profile || []).map((entry) => {
    const numeric = entry.inferred_type === "integer" || entry.inferred_type === "number";
    const range = numeric && entry.min_value !== null && entry.min_value !== undefined
      ? `${escapeHtml(fmtChartNumber(entry.min_value))} – ${escapeHtml(fmtChartNumber(entry.max_value))}`
      : entry.max_length !== null && entry.max_length !== undefined
        ? `max ${fmtNumber(entry.max_length)} chars`
        : "—";
    return `<tr><td>${escapeHtml(entry.name)}</td><td>${escapeHtml(entry.inferred_type || "string")}</td><td>${fmtNumber(entry.null_count)} (${escapeHtml(fmtPct(entry.null_pct))})</td><td>${fmtNumber(entry.distinct_count)}</td><td>${range}</td></tr>`;
  }).join("");
  return `
    <div class="table-wrap run-data-wrap">
      <table class="data-table compact run-data-table">
        <thead><tr>${cols.map((column) => `<th>${escapeHtml(column)}</th>`).join("")}</tr></thead>
        <tbody>${rows.map((row) => `<tr>${cols.map((column) => `<td title="${escapeHtml(row[column] ?? "")}">${escapeHtml(row[column] ?? "")}</td>`).join("")}</tr>`).join("")}</tbody>
      </table>
    </div>
    <p class="live-table-note">Captured ${escapeHtml(fmtFullDateTime(data.captured_at))} · ${data.source === "stream" ? "stream points" : "run snapshot"} · showing ${fmtNumber(rows.length)} of ${fmtNumber((data.rows || []).length)} row(s)${(data.columns || []).length > cols.length ? ` · ${fmtNumber((data.columns || []).length - cols.length)} more column(s) hidden` : ""}</p>
    ${profileRows ? `<h3 class="modal-section-title">Column profile</h3><div class="table-wrap"><table class="data-table compact"><thead><tr><th>Column</th><th>Type</th><th>Nulls</th><th>Distinct</th><th>Range</th></tr></thead><tbody>${profileRows}</tbody></table></div>` : ""}`;
}

async function loadRunData(run) {
  try {
    const data = await api(`/runs/${run.id}/data`, { silent: true });
    const el = $("#runDataSection");
    if (el) el.innerHTML = runDataHTML(data);
  } catch (_err) {
    const el = $("#runDataSection");
    if (el) el.innerHTML = `<div class="empty-inline">Run data could not be loaded.</div>`;
  }
}

function openRunModal(runId) {
  const run = state.runCache.get(runId);
  if (!run) {
    showToast("Run details are not loaded yet. Wait a moment for the next refresh and try again.", "warning");
    return;
  }
  openModal("Run details", runModalHTML(run));
  loadRunData(run);
}
/* ----------------------------------------------------------- rules builder */
function ruleConfigToDraft(ruleConfig) {
  const rc = ruleConfig || {};
  const regex = Object.entries(rc.regex_rules || {}).map(([column, pattern]) => ({
    column, pattern,
  }));
  const ranges = Object.entries(rc.numeric_ranges || {}).map(([column, bounds]) => ({
    column,
    min: bounds && bounds.min !== null && bounds.min !== undefined ? String(bounds.min) : "",
    max: bounds && bounds.max !== null && bounds.max !== undefined ? String(bounds.max) : "",
  }));
  return {
    required: (rc.required_columns || []).join(", "),
    nonNull: (rc.non_null_columns || []).join(", "),
    unique: (rc.unique_columns || []).join(", "),
    regex,
    ranges,
  };
}

function parseColumnList(value) {
  const seen = [];
  for (const raw of String(value || "").split(",")) {
    const item = raw.trim();
    if (item && !seen.includes(item)) seen.push(item);
  }
  return seen;
}

function draftToRuleConfig(draft) {
  const regex_rules = {};
  for (const row of draft.regex || []) {
    const column = (row.column || "").trim();
    const pattern = (row.pattern || "").trim();
    if (!column && !pattern) continue;
    if (!column) throw new Error("Each regex rule needs a column name.");
    if (!pattern) throw new Error(`Regex rule for "${column}" needs a pattern.`);
    regex_rules[column] = pattern;
  }
  const numeric_ranges = {};
  for (const row of draft.ranges || []) {
    const column = (row.column || "").trim();
    const minRaw = String(row.min ?? "").trim();
    const maxRaw = String(row.max ?? "").trim();
    if (!column && minRaw === "" && maxRaw === "") continue;
    if (!column) throw new Error("Each numeric range rule needs a column name.");
    if (minRaw === "" && maxRaw === "") continue;
    const min = minRaw === "" ? null : Number(minRaw);
    const max = maxRaw === "" ? null : Number(maxRaw);
    if ((min !== null && !Number.isFinite(min)) || (max !== null && !Number.isFinite(max))) {
      throw new Error(`Numeric range for "${column}" needs valid numbers.`);
    }
    if (min !== null && max !== null && min > max) {
      throw new Error(`Numeric range for "${column}" has min greater than max.`);
    }
    numeric_ranges[column] = { min, max };
  }
  return {
    required_columns: parseColumnList(draft.required),
    non_null_columns: parseColumnList(draft.nonNull),
    unique_columns: parseColumnList(draft.unique),
    regex_rules,
    numeric_ranges,
  };
}

function draftForScope(scope) {
  if (scope === "wizard") return state.wizard.rules;
  if (scope === "settings") return state.settingsRules;
  return null;
}

function ruleBuilderInnerHTML(scope, draft) {
  const regexRows = (draft.regex || []).map((row, index) => `
    <div class="rule-row regex">
      <input type="text" data-rule-scope="${scope}" data-rule-field="regex.column" data-rule-index="${index}" value="${escapeHtml(row.column)}" placeholder="Column name (e.g. email)" aria-label="Regex column">
      <input type="text" class="mono" data-rule-scope="${scope}" data-rule-field="regex.pattern" data-rule-index="${index}" value="${escapeHtml(row.pattern)}" placeholder="Pattern (e.g. ^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$)" aria-label="Regex pattern">
      <button type="button" class="icon-btn danger" data-rule-remove="regex" data-rule-scope="${scope}" data-rule-index="${index}" aria-label="Remove regex rule">✕</button>
    </div>`).join("");
  const rangeRows = (draft.ranges || []).map((row, index) => `
    <div class="rule-row range">
      <input type="text" data-rule-scope="${scope}" data-rule-field="range.column" data-rule-index="${index}" value="${escapeHtml(row.column)}" placeholder="Column name (e.g. age)" aria-label="Range column">
      <input type="number" step="any" data-rule-scope="${scope}" data-rule-field="range.min" data-rule-index="${index}" value="${escapeHtml(row.min)}" placeholder="Min" aria-label="Minimum">
      <input type="number" step="any" data-rule-scope="${scope}" data-rule-field="range.max" data-rule-index="${index}" value="${escapeHtml(row.max)}" placeholder="Max" aria-label="Maximum">
      <button type="button" class="icon-btn danger" data-rule-remove="ranges" data-rule-scope="${scope}" data-rule-index="${index}" aria-label="Remove numeric range">✕</button>
    </div>`).join("");
  return `
    <div class="rule-group">
      <div class="rule-group-head">
        <div>
          <strong>Column rules</strong>
          <span class="muted small">Comma-separated column names. Columns used in any rule are automatically required.</span>
        </div>
      </div>
      <div class="form-grid three">
        <label class="field">
          <span>Required columns</span>
          <input type="text" data-rule-scope="${scope}" data-rule-field="required" value="${escapeHtml(draft.required)}" placeholder="id, email, age">
        </label>
        <label class="field">
          <span>Not-null columns <em class="soft">soft failure</em></span>
          <input type="text" data-rule-scope="${scope}" data-rule-field="nonNull" value="${escapeHtml(draft.nonNull)}" placeholder="email">
        </label>
        <label class="field">
          <span>Unique columns <em class="hard">hard failure</em></span>
          <input type="text" data-rule-scope="${scope}" data-rule-field="unique" value="${escapeHtml(draft.unique)}" placeholder="id">
        </label>
      </div>
    </div>

    <div class="rule-group">
      <div class="rule-group-head">
        <div>
          <strong>Regex rules <em class="hard">hard failure</em></strong>
          <span class="muted small">Non-empty values must match the pattern. Lookarounds and backreferences are not supported.</span>
        </div>
        <button type="button" class="btn ghost small" data-rule-add="regex" data-rule-scope="${scope}">+ Add regex</button>
      </div>
      <div class="rule-rows">
        ${regexRows || `<p class="rule-empty">No regex rules. Add one to validate formats like emails, IDs, or status codes.</p>`}
      </div>
    </div>

    <div class="rule-group">
      <div class="rule-group-head">
        <div>
          <strong>Numeric ranges <em class="soft">soft failure</em></strong>
          <span class="muted small">Non-empty values must be numeric and within the min/max bounds. Leave a bound blank for one-sided limits.</span>
        </div>
        <button type="button" class="btn ghost small" data-rule-add="ranges" data-rule-scope="${scope}">+ Add range</button>
      </div>
      <div class="rule-rows">
        ${rangeRows || `<p class="rule-empty">No numeric ranges. Add one to catch out-of-range values like negative prices or impossible ages.</p>`}
      </div>
    </div>`;
}

function draftRuleCount(draft) {
  if (!draft) return 0;
  const regex = (draft.regex || []).filter(
    (row) => (row.column || "").trim() && (row.pattern || "").trim()
  ).length;
  const ranges = (draft.ranges || []).filter((row) => {
    const hasBound = String(row.min ?? "").trim() !== "" || String(row.max ?? "").trim() !== "";
    return (row.column || "").trim() && hasBound;
  }).length;
  return (
    parseColumnList(draft.required).length +
    parseColumnList(draft.nonNull).length +
    parseColumnList(draft.unique).length +
    regex + ranges
  );
}

function updateWizardRuleCount() {
  const el = $("#wizardRuleCount");
  if (!el) return;
  const count = draftRuleCount(state.wizard.rules);
  el.textContent = `${count} rule${count === 1 ? "" : "s"} configured`;
}

function renderRuleBuilder(scope) {
  const container = $(`#ruleBuilder-${scope}`);
  const draft = draftForScope(scope);
  if (!container || !draft) return;
  container.innerHTML = ruleBuilderInnerHTML(scope, draft);
  if (scope === "wizard") updateWizardRuleCount();
}

function onRuleFieldInput(target) {
  const scope = target.dataset.ruleScope;
  const field = target.dataset.ruleField;
  if (!scope || !field) return false;
  const draft = draftForScope(scope);
  if (!draft) return false;
  if (field === "required" || field === "nonNull" || field === "unique") {
    draft[field] = target.value;
  } else {
    const index = Number(target.dataset.ruleIndex);
    if (field === "regex.column" && draft.regex[index]) draft.regex[index].column = target.value;
    else if (field === "regex.pattern" && draft.regex[index]) draft.regex[index].pattern = target.value;
    else if (field === "range.column" && draft.ranges[index]) draft.ranges[index].column = target.value;
    else if (field === "range.min" && draft.ranges[index]) draft.ranges[index].min = target.value;
    else if (field === "range.max" && draft.ranges[index]) draft.ranges[index].max = target.value;
    else return false;
  }
  if (scope === "wizard") updateWizardRuleCount();
  return true;
}

function onRuleBuilderClick(btn) {
  const scope = btn.dataset.ruleScope;
  const draft = draftForScope(scope);
  if (!draft) return false;
  if (btn.dataset.ruleAdd === "regex") {
    draft.regex.push({ column: "", pattern: "" });
    renderRuleBuilder(scope);
    const inputs = $$(`#ruleBuilder-${scope} [data-rule-field="regex.column"]`);
    if (inputs.length) inputs[inputs.length - 1].focus();
    return true;
  }
  if (btn.dataset.ruleAdd === "ranges") {
    draft.ranges.push({ column: "", min: "", max: "" });
    renderRuleBuilder(scope);
    const inputs = $$(`#ruleBuilder-${scope} [data-rule-field="range.column"]`);
    if (inputs.length) inputs[inputs.length - 1].focus();
    return true;
  }
  if (btn.dataset.ruleRemove) {
    const index = Number(btn.dataset.ruleIndex);
    const key = btn.dataset.ruleRemove === "regex" ? "regex" : "ranges";
    draft[key].splice(index, 1);
    renderRuleBuilder(scope);
    return true;
  }
  return false;
}

async function generateRulesFromPrompt(scope) {
  const textarea = scope === "wizard" ? $("#rulePrompt") : $("#settingsRulePrompt");
  const note = $(`#ruleNote-${scope}`);
  const button = $(`button[data-action="generate-rules"][data-rule-scope="${scope}"]`);
  const description = textarea ? textarea.value.trim() : "";
  if (description.length < 5) {
    showToast("Describe your rules in a sentence first.", "warning");
    if (textarea) textarea.focus();
    return;
  }
  const draft = draftForScope(scope);
  if (!draft) return;
  if (scope === "wizard") state.wizard.rulePrompt = description;
  else state.settingsRulePrompt = description;
  const original = button ? button.textContent : "";
  if (button) {
    button.disabled = true;
    button.textContent = "Generating…";
  }
  if (note) {
    note.textContent = "";
    note.className = "rule-note";
  }
  if (scope === "wizard") state.wizard.ruleNote = "";
  try {
    const response = await api("/ai/generate-contract", {
      method: "POST", body: { description }, silent: true,
    });
    const generated = ruleConfigToDraft(response.rule_config);
    draft.required = generated.required;
    draft.nonNull = generated.nonNull;
    draft.unique = generated.unique;
    draft.regex = generated.regex;
    draft.ranges = generated.ranges;
    renderRuleBuilder(scope);
    const explanation = response.explanation || "Rules generated.";
    if (scope === "wizard") state.wizard.ruleNote = explanation;
    if (note) {
      note.textContent = explanation;
      note.className = "rule-note ok";
    }
    showToast("Rules generated. Review and edit them before saving.", "success");
  } catch (err) {
    if (note) {
      note.textContent = err.message;
      note.className = "rule-note error";
    }
    showToast(err.message, "error", 6000);
  } finally {
    if (button) {
      button.disabled = false;
      button.textContent = original || "Generate rules";
    }
  }
}

/* ----------------------------------------------------------------- wizard */
function wizardStepsHTML() {
  const step = state.wizard.step;
  const steps = [
    [1, "Source"],
    [2, "Details & source config"],
    [3, "Rules (optional)"],
  ];
  return `
    <ol class="wizard-steps" aria-label="Add dataset steps">
      ${steps.map(([num, label]) => {
        const cls = num === step ? "active" : (num < step ? "done" : "");
        const clickable = num < step;
        return `<li class="wizard-step ${cls}">
          <button type="button" class="wizard-step-btn" ${clickable ? `data-wizard-goto="${num}"` : "disabled"} aria-current="${num === step ? "step" : "false"}">
            <span class="wizard-step-num">${num < step ? "✓" : num}</span>
            <span class="wizard-step-label">${label}</span>
          </button>
        </li>`;
      }).join("")}
    </ol>`;
}

function wizardSourceStepHTML() {
  const selected = state.wizard.source;
  const options = [
    ["upload", "Manual upload", "Upload CSV, Parquet, or JSON files from your browser whenever you need to validate a batch.", "upload"],
    ["api", "Live data API", "Point DataGuard at an HTTP(S) endpoint that returns CSV, Parquet, or JSON (converted to CSV) and pull on demand.", "api"],
    ["s3", "S3 trigger", "Get a per-dataset trigger token and POST files from your S3 event pipeline.", "cloud"],
  ];
  return `
    <div class="wizard-panel card">
      <div class="card-head">
        <div>
          <h2>How does data arrive?</h2>
          <p class="card-sub">Pick one source type for this dataset. The source type is fixed after creation, but its settings can be edited later.</p>
        </div>
      </div>
      <div class="source-options">
        ${options.map(([type, title, desc, icon]) => `
          <button type="button" class="source-option ${selected === type ? "selected" : ""}" data-wizard-source="${type}">
            <span class="source-icon ${type}">${iconSvg(icon, 22)}</span>
            <span class="source-body">
              <strong>${title}</strong>
              <span>${desc}</span>
            </span>
            <span class="source-arrow">${iconSvg("arrow", 16)}</span>
          </button>`).join("")}
      </div>
      <p class="muted small wizard-hint">Every dataset gets its own monitor, history, quarantine inspector, scoped Copilot, and rules &amp; settings.</p>
    </div>`;
}

function previewCell(value) {
  if (value === null || value === undefined) return "";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function flattenPreview(value, prefix, out) {
  for (const [key, item] of Object.entries(value || {})) {
    const name = prefix ? `${prefix}.${key}` : key;
    if (item && typeof item === "object" && !Array.isArray(item)) {
      if (Object.keys(item).length) flattenPreview(item, name, out);
      else out[name] = "";
    } else {
      out[name] = previewCell(item);
    }
  }
  return out;
}

function isScalarListPreview(value) {
  return Array.isArray(value) && value.every((item) => item === null || typeof item !== "object");
}

function parseCsvPreview(text) {
  const clean = text.charCodeAt(0) === 0xfeff ? text.slice(1) : text;
  const rows = [];
  let row = [];
  let field = "";
  let inQuotes = false;
  for (let i = 0; i < clean.length; i += 1) {
    const ch = clean[i];
    if (inQuotes) {
      if (ch === '"') {
        if (clean[i + 1] === '"') { field += '"'; i += 1; } else inQuotes = false;
      } else field += ch;
    } else if (ch === '"') inQuotes = true;
    else if (ch === ",") { row.push(field); field = ""; }
    else if (ch === "\n") { row.push(field); rows.push(row); row = []; field = ""; }
    else if (ch !== "\r") field += ch;
  }
  if (field.length || row.length) { row.push(field); rows.push(row); }
  const nonempty = rows.filter((r) => !(r.length === 1 && r[0] === ""));
  if (!nonempty.length) return null;
  const headers = nonempty[0];
  const dataRows = nonempty.slice(1);
  return {
    columns: headers,
    rows: dataRows.slice(0, 10).map((r) => Object.fromEntries(headers.map((h, idx) => [h, r[idx] ?? ""]))),
    totalRows: dataRows.length,
  };
}

function jsonPreviewData(data) {
  const finish = (rows) => ({
    columns: [...new Set(rows.flatMap((r) => Object.keys(r)))],
    rows: rows.slice(0, 10),
    totalRows: rows.length,
  });
  if (Array.isArray(data)) {
    if (data.length && data.every((item) => item && typeof item === "object" && !Array.isArray(item))) {
      return finish(data.map((item) => flattenPreview(item, "", {})));
    }
    if (data.length && data.every((item) => Array.isArray(item))) {
      const first = data[0];
      const isHeader = data.length >= 2 && first.length
        && first.every((c) => typeof c === "string" && c.trim())
        && new Set(first).size === first.length
        && !first.some((c) => {
          const t = c.trim();
          return Number.isFinite(Number(t)) || /^\d{4}-\d{2}-\d{2}/.test(t);
        });
      const headers = isHeader ? first.map(String) : first.map((_, idx) => `column_${idx + 1}`);
      const width = Math.max(...data.map((r) => r.length));
      while (headers.length < width) headers.push(`column_${headers.length + 1}`);
      const body = isHeader ? data.slice(1) : data;
      return finish(body.map((r) => Object.fromEntries(headers.map((h, idx) => [h, previewCell(r[idx])]))));
    }
    return finish(data.map((item) => ({ value: previewCell(item) })));
  }
  if (data && typeof data === "object") {
    const values = Object.values(data);
    if (values.length && values.every(isScalarListPreview) && values.some((a) => a.length)) {
      const height = Math.max(...values.map((a) => a.length));
      const rows = Array.from({ length: height }, (_, idx) =>
        Object.fromEntries(Object.entries(data).map(([k, series]) => [k, previewCell(series[idx])])));
      return finish(rows);
    }
    const blocks = Object.entries(data).filter(([, v]) =>
      v && typeof v === "object" && !Array.isArray(v)
      && Object.values(v).length > 0
      && Object.values(v).every(isScalarListPreview)
      && Object.values(v).some((a) => a.length));
    if (blocks.length) {
      const blockKeys = new Set(blocks.map(([k]) => k));
      const siblings = flattenPreview(
        Object.fromEntries(Object.entries(data).filter(([k]) => !blockKeys.has(k))), "", {});
      const colsArr = blocks.flatMap(([name, block]) =>
        Object.entries(block).map(([col, series]) => [`${name}.${col}`, series]));
      const height = Math.max(...colsArr.map(([, s]) => s.length));
      const rows = Array.from({ length: height }, (_, idx) => {
        const row = {};
        for (const [h, s] of colsArr) row[h] = previewCell(s[idx]);
        for (const [k, v] of Object.entries(siblings)) if (!(k in row)) row[k] = v;
        return row;
      });
      return finish(rows);
    }
    const primary = Object.entries(data).find(([, v]) =>
      Array.isArray(v) && v.length && v.every((item) => item && typeof item === "object" && !Array.isArray(item)));
    if (primary) {
      const [primaryKey, items] = primary;
      const siblings = flattenPreview(
        Object.fromEntries(Object.entries(data).filter(([k]) => k !== primaryKey)), "", {});
      return finish(items.map((item) => {
        const flat = flattenPreview(item, "", {});
        for (const [k, v] of Object.entries(siblings)) if (!(k in flat)) flat[k] = v;
        return flat;
      }));
    }
    return finish([flattenPreview(data, "", {})]);
  }
  return finish([{ value: previewCell(data) }]);
}

function wizardPreviewHTML(preview) {
  if (!preview || !(preview.rows || []).length) return "";
  const cols = (preview.columns || []).slice(0, 8);
  const rows = preview.rows.slice(0, 10);
  return `
    <div class="table-wrap run-data-wrap wizard-preview-table">
      <table class="data-table compact run-data-table">
        <thead><tr>${cols.map((c) => `<th>${escapeHtml(c)}</th>`).join("")}</tr></thead>
        <tbody>${rows.map((row) => `<tr>${cols.map((c) => `<td title="${escapeHtml(row[c] ?? "")}">${escapeHtml(row[c] ?? "")}</td>`).join("")}</tr>`).join("")}</tbody>
      </table>
    </div>
    <p class="live-table-note">Previewing first ${fmtNumber(rows.length)} of ${fmtNumber(preview.totalRows)} row(s) from your file — the server validates the full file on upload.</p>`;
}

async function loadWizardPreview(file, lowerName) {
  const box = $("#wizardPreview");
  if (lowerName.endsWith(".parquet")) {
    state.wizard.preview = null;
    if (box) box.innerHTML = `<p class="muted small">Parquet preview is available after upload on the dataset page.</p>`;
    return;
  }
  try {
    const text = await file.text();
    const preview = lowerName.endsWith(".json") ? jsonPreviewData(JSON.parse(text)) : parseCsvPreview(text);
    state.wizard.preview = preview;
    if (box) box.innerHTML = preview
      ? wizardPreviewHTML(preview)
      : `<p class="muted small">Could not preview this file — it will still be validated on upload.</p>`;
  } catch (_err) {
    state.wizard.preview = null;
    if (box) box.innerHTML = `<p class="muted small">Could not preview this file — it will still be validated on upload.</p>`;
  }
}

function wizardDetailsStepHTML() {
  const w = state.wizard;
  const presets = [[15, "15 min"], [60, "1 hour"], [360, "6 hours"], [1440, "24 hours"]];
  const slaValue = Number(w.sla) || 60;
  let sourceFields = "";
  if (w.source === "upload") {
    sourceFields = `
      <div class="callout">
        ${iconSvg("upload", 18)}
        <div>
          <strong>Manual upload</strong>
          <p>Choose a CSV, Parquet, or JSON file now — it uploads automatically as soon as the dataset is created. You can also drop files into the workspace later. JSON is converted to CSV automatically; each file is validated against all three checks.</p>
          <div class="wizard-file-row">
            <input type="file" id="wizardUploadInput" class="file-input-hidden" accept=".csv,.parquet,.json">
            <button type="button" class="btn ghost small" data-action="wizard-pick-file">${iconSvg("upload", 15)} <span id="wizardFileLabel">Choose file</span></button>
            <span id="wizardFileName" class="muted small">${w.fileName ? escapeHtml(w.fileName) : "No file chosen yet"}</span>
          </div>
          <div id="wizardPreview">${w.preview ? wizardPreviewHTML(w.preview) : ""}</div>
        </div>
      </div>`;
  } else if (w.source === "api") {
    sourceFields = `
      <div class="form-grid">
        <label class="field span-2">
          <span>Endpoint URL <em class="req">required</em></span>
          <input type="url" data-wizard-field="endpoint_url" value="${escapeHtml(w.endpoint_url)}" placeholder="https://api.example.com/exports/orders.csv" autocomplete="off">
          <small class="field-hint">DataGuard fetches this URL server-side when you click "Start pull". CSV, Parquet, and JSON are supported — JSON is converted to CSV automatically. Only http:// and https:// are allowed.</small>
        </label>
        <label class="field">
          <span>Format</span>
          <select data-wizard-field="format">
            ${FORMAT_OPTIONS.map(([val, label]) => `<option value="${val}" ${w.format === val ? "selected" : ""}>${label}</option>`).join("")}
          </select>
        </label>
        <label class="field">
          <span>Auth header <em class="soft">optional</em></span>
          <input type="text" data-wizard-field="auth_header" value="${escapeHtml(w.auth_header)}" placeholder="Authorization or X-API-Key" autocomplete="off">
        </label>
        <label class="field span-2">
          <span>Auth token <em class="soft">optional</em></span>
          <input type="password" data-wizard-field="auth_token" value="${escapeHtml(w.auth_token)}" placeholder="Sent as the header value; never returned by the API" autocomplete="new-password">
          <small class="field-hint">Stored server-side and masked in API responses. Leave blank if the endpoint is public.</small>
        </label>
        <label class="check-field span-2">
          <input type="checkbox" data-wizard-field="stream_enabled" ${w.stream_enabled ? "checked" : ""}>
          <span>Start pulling automatically when created — streams every second into a rolling Last 15 min window (pause/resume anytime with the Start pull / Stop pull button)</span>
        </label>
      </div>`;
  } else {
    sourceFields = `
      <div class="form-grid">
        <label class="field">
          <span>Bucket <em class="req">required</em></span>
          <input type="text" data-wizard-field="bucket" value="${escapeHtml(w.bucket)}" placeholder="acme-raw-data" autocomplete="off">
        </label>
        <label class="field">
          <span>Region <em class="soft">optional</em></span>
          <input type="text" data-wizard-field="region" value="${escapeHtml(w.region)}" placeholder="us-east-1" autocomplete="off">
        </label>
        <label class="field span-2">
          <span>Prefix <em class="soft">optional</em></span>
          <input type="text" data-wizard-field="prefix" value="${escapeHtml(w.prefix)}" placeholder="orders/incoming/" autocomplete="off">
          <small class="field-hint">After creation you'll receive a per-dataset trigger token and a ready-to-copy curl command for your S3 event pipeline.</small>
        </label>
      </div>`;
  }
  return `
    <div class="wizard-panel card">
      <div class="card-head">
        <div>
          <h2>${escapeHtml(sourceLabel(w.source))} dataset</h2>
          <p class="card-sub">${w.source === "upload" ? "Name the dataset and optionally choose your first file to upload." : "Name the dataset, choose how often it should refresh, and configure its source."}</p>
        </div>
        ${sourceBadge(w.source)}
      </div>
      <div class="form-grid">
        <label class="field span-2">
          <span>Dataset name <em class="req">required</em></span>
          <input type="text" data-wizard-field="name" value="${escapeHtml(w.name)}" placeholder="e.g. orders_feed" maxlength="120" autocomplete="off">
        </label>
        ${w.source === "upload" ? "" : `
        <div class="field span-2">
          <span>SLA interval</span>
          <div class="preset-row">
            ${presets.map(([val, label]) => `<button type="button" class="preset-chip ${slaValue === val ? "active" : ""}" data-sla-preset="${val}">${label}</button>`).join("")}
            <input type="number" class="sla-input" data-wizard-field="sla" value="${escapeHtml(String(w.sla))}" min="1" max="525600" step="1" aria-label="SLA interval in minutes">
            <span class="muted small">minutes</span>
          </div>
          <small class="field-hint">If no ingestion arrives within this window, DataGuard marks the dataset as breached and opens a freshness alert.</small>
        </div>`}
      </div>
      <div class="wizard-source-fields">${sourceFields}</div>
      <p id="wizardMsg" class="msg ${w.error ? "error" : ""}" role="alert">${escapeHtml(w.error || "")}</p>
      <div class="wizard-actions">
        <div class="wizard-actions-left">
          <button type="button" class="btn ghost" data-wizard-back>← Back</button>
          <button type="button" class="btn ghost" data-nav="overview">Cancel</button>
        </div>
        <button type="button" class="btn primary" data-wizard-next>Next: rules (optional) →</button>
      </div>
    </div>`;
}

function wizardRulesStepHTML() {
  const w = state.wizard;
  return `
    <div class="wizard-panel card">
      <div class="card-head">
        <div>
          <h2>Quality rules <span class="badge neutral">optional</span></h2>
          <p class="card-sub">Rules are optional. Without rules, every non-empty file passes all three checks. You can always edit rules later in Rules &amp; Settings.</p>
        </div>
        ${sourceBadge(w.source)}
      </div>

      <div class="generator-box">
        <div class="generator-head">
          <div>
            <strong>Describe rules in plain English</strong>
            <span class="muted small">The rule generator turns your description into a contract you can review and edit below.</span>
          </div>
        </div>
        <textarea id="rulePrompt" rows="3" maxlength="2000" placeholder="e.g. Required columns id, email, age. Email must be valid and not null. Age between 0 and 120. id must be unique.">${escapeHtml(w.rulePrompt)}</textarea>
        <div class="generator-actions">
          <button type="button" class="btn primary small" data-action="generate-rules" data-rule-scope="wizard">Generate rules</button>
          <span id="ruleNote-wizard" class="rule-note ${w.ruleNote ? "ok" : ""}">${escapeHtml(w.ruleNote || "")}</span>
        </div>
      </div>

      <div id="ruleBuilder-wizard" class="rule-builder">${ruleBuilderInnerHTML("wizard", w.rules)}</div>

      <p id="wizardMsg" class="msg ${w.error ? "error" : ""}" role="alert">${escapeHtml(w.error || "")}</p>
      <div class="wizard-actions">
        <div class="wizard-actions-left">
          <button type="button" class="btn ghost" data-wizard-back>← Back</button>
          <button type="button" class="btn ghost" data-nav="overview">Cancel</button>
        </div>
        <div class="wizard-actions-right">
          <span id="wizardRuleCount" class="muted small">${draftRuleCount(w.rules)} rule${draftRuleCount(w.rules) === 1 ? "" : "s"} configured</span>
          <button type="button" class="btn primary" data-wizard-create>${w.file ? "Create dataset & upload file" : "Create dataset"}</button>
        </div>
      </div>
    </div>`;
}

function renderWizard() {
  const w = state.wizard;
  setTopbar("Add dataset", `Step ${w.step} of 3`);
  let body = "";
  if (w.step === 1) body = wizardSourceStepHTML();
  else if (w.step === 2) body = wizardDetailsStepHTML();
  else body = wizardRulesStepHTML();
  $("#main").innerHTML = `
    <div class="page-head">
      <div>
        <p class="eyebrow">New dataset</p>
        <h1>Add a dataset</h1>
        <p class="page-sub">Choose a source, set its freshness SLA, and optionally add quality rules. Every ingestion runs Strict, Balanced, and Baseline checks.</p>
      </div>
      <div class="page-actions">
        <button type="button" class="btn ghost" data-nav="overview">Cancel</button>
      </div>
    </div>
    ${wizardStepsHTML()}
    ${body}`;
  window.scrollTo({ top: 0, left: 0, behavior: "instant" });
}

function setWizardError(message) {
  state.wizard.error = message || "";
  const el = $("#wizardMsg");
  if (el) {
    el.textContent = state.wizard.error;
    el.className = `msg ${state.wizard.error ? "error" : ""}`;
    if (state.wizard.error) el.scrollIntoView({ block: "center", behavior: "smooth" });
  }
}

function wizardBack() {
  state.wizard.step = Math.max(1, state.wizard.step - 1);
  state.wizard.error = "";
  renderWizard();
}

function wizardGotoStep(step) {
  if (step >= 1 && step < state.wizard.step) {
    state.wizard.step = step;
    state.wizard.error = "";
    renderWizard();
  }
}

function wizardNext() {
  const w = state.wizard;
  const name = String(w.name || "").trim();
  if (!name) { setWizardError("Give the dataset a name."); const el = $('[data-wizard-field="name"]'); if (el) el.focus(); return; }
  const sla = Number(w.sla);
  if (w.source !== "upload" && (!Number.isInteger(sla) || sla < 1 || sla > 525600)) {
    setWizardError("SLA interval must be a whole number of minutes between 1 and 525600.");
    return;
  }
  if (w.source === "api") {
    const url = String(w.endpoint_url || "").trim();
    if (!url) { setWizardError("Endpoint URL is required for a Live data API dataset."); return; }
    if (!/^https?:\/\/\S+$/i.test(url)) { setWizardError("Endpoint URL must start with http:// or https://."); return; }
    if (w.auth_token && !String(w.auth_header || "").trim()) {
      setWizardError("Add an auth header name for the token (for example Authorization or X-API-Key).");
      return;
    }
  }
  if (w.source === "s3" && !String(w.bucket || "").trim()) {
    setWizardError("Bucket is required for an S3 trigger dataset.");
    return;
  }
  w.step = 3;
  w.error = "";
  renderWizard();
  const prompt = $("#rulePrompt");
  if (prompt) prompt.focus();
}

async function createDatasetFromWizard() {
  const w = state.wizard;
  if (state.busy) return;
  let ruleConfig;
  try {
    ruleConfig = draftToRuleConfig(w.rules);
  } catch (err) {
    setWizardError(err.message);
    return;
  }
  const payload = {
    name: String(w.name).trim(),
    source_type: w.source,
    // Manual uploads happen whenever the user sends a file: no freshness interval.
    sla_interval_minutes: w.source === "upload" ? 525600 : Number(w.sla),
    rule_config: ruleConfig,
  };
  if (w.source === "api") {
    payload.source_config = {
      endpoint_url: String(w.endpoint_url).trim(),
      format: w.format || "auto",
      auth_header: String(w.auth_header || "").trim() || null,
      auth_token: w.auth_token ? w.auth_token : null,
      stream_enabled: Boolean(w.stream_enabled),
      auto_pull_enabled: false,
    };
  } else if (w.source === "s3") {
    payload.source_config = {
      bucket: String(w.bucket).trim(),
      prefix: String(w.prefix || "").trim(),
      region: String(w.region || "").trim(),
    };
  } else {
    payload.source_config = {};
  }
  const button = $("[data-wizard-create]");
  state.busy = true;
  if (button) { button.disabled = true; button.textContent = "Creating…"; }
  try {
    const created = await api("/datasets/register", { method: "POST", body: payload });
    const pendingFile = w.file;
    state.wizard = newWizard();
    if (pendingFile) {
      try {
        const form = new FormData();
        form.append("file", pendingFile);
        const run = await api(`/ingest/${created.id}`, { method: "POST", formData: form, silent: true });
        cacheRuns([run]);
        showToast(
          `Upload run ${statusLabel(run.status).toLowerCase()} — ${fmtNumber(run.invalid_rows)} of ${fmtNumber(run.total_rows)} rows invalid, ${fmtNumber(run.quarantined_rows)} quarantined.`,
          run.status === "PASSED" ? "success" : "warning",
          6000,
        );
      } catch (uploadErr) {
        showToast(
          `Dataset created, but the file upload failed: ${(uploadErr && uploadErr.message) || "please try again from the dataset page"}`,
          "error",
          8000,
        );
      }
    }
    showToast(
      created.source_type === "s3"
        ? "Dataset created. Copy its trigger token from the S3 panel to start sending events."
        : "Dataset created. Send your first file to see all three checks.",
      "success",
      6000,
    );
    closeSidebar();
    go(`#/dataset/${created.id}/overview`);
  } catch (err) {
    setWizardError(err.message);
  } finally {
    state.busy = false;
    const current = $("[data-wizard-create]");
    if (current) { current.disabled = false; current.textContent = "Create dataset"; }
  }
}
/* -------------------------------------------------------- dataset workspace */
function s3CurlSnippet(detail) {
  const origin = window.location.origin;
  const token = detail.trigger_token || "<trigger-token>";
  return `curl -X POST "${origin}/api/v1/triggers/s3/${detail.id}" \\\n  -H "X-Trigger-Token: ${token}" \\\n  -F "file=@data.csv"`;
}

function initSettingsDraft(detail) {
  state.settingsFor = detail.id;
  state.settingsRules = ruleConfigToDraft(detail.rule_config);
  state.settingsRulePrompt = "";
  state.settingsError = "";
}

async function loadDatasetView({ initial = false, silent = false } = {}) {
  const id = state.datasetId;
  if (!id) return;
  let detail;
  try {
    detail = await api(`/datasets/${id}`, { silent });
  } catch (err) {
    if (state.datasetId !== id) return;
    if (err instanceof ApiError && err.status === 404 && !silent) {
      showToast("That dataset was not found.", "error");
      go("#/overview");
      return;
    }
    // Never strand the page on "Loading…": surface an error + Retry state.
    state.loadError = (err && err.message) || "Could not load this dataset.";
    if (!silent) showToast(state.loadError, "error");
    renderDatasetView();
    return;
  }
  if (state.datasetId !== id) return;
  state.detail = detail;
  state.loadError = null;
  if (detail.latest_run) cacheRuns([detail.latest_run]);
  const tab = state.datasetTab;

  if (tab === "overview") {
    try {
      const livePromise = api(`/datasets/${id}/live`, { silent }).catch((err) => {
        if (!(err instanceof ApiError)) throw err;
        return null;
      });
      const streamPromise = detail.source_type === "api"
        ? api(`/datasets/${id}/live/stream`, { silent }).catch((err) => {
            if (!(err instanceof ApiError)) throw err;
            return null;
          })
        : Promise.resolve(null);
      const [alerts, runsPage, live, stream] = await Promise.all([
        api(`/alerts?dataset_id=${id}&resolved=false&limit=50`, { silent }),
        api(`/runs?dataset_id=${id}&limit=6`, { silent }),
        livePromise,
        streamPromise,
      ]);
      if (state.datasetId !== id) return;
      state.dsAlerts = alerts || [];
      state.dsRecentRuns = (runsPage && runsPage.items) || [];
      state.live = live;
      state.stream = stream;
      cacheRuns(state.dsRecentRuns);
    } catch (err) {
      if (state.datasetId !== id) return;
      state.loadError = (err && err.message) || "Could not load dataset data.";
      if (!silent) showToast(state.loadError, "error");
    }
    if (state.datasetId !== id) return;
    renderDatasetView();
  } else if (tab === "quality") {
    const live = await api(`/datasets/${id}/live`, { silent }).catch((err) => {
      state.loadError = (err && err.message) || "Could not load live data.";
      return null;
    });
    if (state.datasetId !== id) return;
    state.live = live;
    renderDatasetView();
  } else if (tab === "history") {
    await loadDatasetRuns({ reset: initial || silent, silent });
  } else if (tab === "inspector") {
    if (initial) {
      state.inspector = { items: [], total: 0, limit: 25, runId: "", runs: [] };
      if (state.pendingInspectorRun) {
        state.inspector.runId = state.pendingInspectorRun;
        state.pendingInspectorRun = null;
      }
    }
    try {
      const runsPage = await api(`/runs?dataset_id=${id}&limit=50`, { silent });
      if (state.datasetId !== id) return;
      state.inspector.runs = (runsPage && runsPage.items) || [];
      cacheRuns(state.inspector.runs);
    } catch (err) {
      if (!(err instanceof ApiError)) throw err;
    }
    await loadInspector({ reset: true, silent });
  } else if (tab === "copilot") {
    renderDatasetView();
  } else if (tab === "settings") {
    if (state.settingsFor !== id) initSettingsDraft(detail);
    renderDatasetView();
  }
  if (initial) loadSidebar();
}

function datasetBadgesHTML(detail) {
  const health = detail.breached
    ? `<span class="badge danger">${detail.is_sla_breached ? "SLA breached" : "Latest run blocked"}</span>`
    : `<span class="badge success">Healthy</span>`;
  const stream = detail.source_type === "api"
    ? (isFetchStopped(detail)
      ? `<span class="badge danger"><span class="dot"></span>Data fetch stopped</span>`
      : isStreaming(detail)
        ? `<span class="badge success"><span class="dot"></span>Streaming · Last 15 min</span>`
        : `<span class="badge neutral">Streaming off</span>`)
    : "";
  return `${statusBadge(detail.latest_run_status)}${health}${stream}`;
}

function datasetSublineText(detail) {
  let sourceSummary = "Manual upload";
  if (detail.source_type === "api") {
    sourceSummary = `Live data API · ${detail.source_config.endpoint_url || ""}`;
  } else if (detail.source_type === "s3") {
    const prefix = detail.source_config.prefix ? `/${detail.source_config.prefix}` : "";
    sourceSummary = `S3 · ${detail.source_config.bucket || ""}${prefix}`;
  }
  const rules = ruleCount(detail.rule_config);
  return `${sourceSummary} · SLA every ${fmtInterval(detail.sla_interval_minutes)} · Last ingestion ${relTime(detail.last_ingested_at)} · ${rules} rule${rules === 1 ? "" : "s"}`;
}

function datasetErrorCardHTML(message) {
  return `<div class="card"><div class="empty-inline tall" role="alert"><strong>Could not load this dataset.</strong><br>${escapeHtml(message || "Unexpected error")}<br><br><button type="button" class="btn primary small" data-action="refresh-dataset">Retry</button></div></div>`;
}

function renderDatasetView() {
  try {
    renderDatasetViewInner();
  } catch (err) {
    // A render failure must never strand the page on the Loading card.
    const main = $("#main");
    if (main) main.innerHTML = datasetErrorCardHTML(err && err.message);
  }
}

function renderDatasetViewInner() {
  closeChartMetricMenu();
  const detail = state.detail;
  const main = $("#main");
  if (!detail) {
    main.innerHTML = state.loadError
      ? datasetErrorCardHTML(state.loadError)
      : `<div class="card"><div class="empty-inline tall">Loading dataset…</div></div>`;
    return;
  }
  setTopbar(detail.name, `${sourceShort(detail.source_type)} · ${statusLabel(detail.latest_run_status)}`);
  const liveSnapshot = state.live && state.live.dataset_id === detail.id ? state.live.latest : null;
  const profileColumnCount = liveSnapshot
    ? ((liveSnapshot.column_profile || []).length || (liveSnapshot.columns || []).length)
    : 0;
  const tabs = [
    ["overview", "Overview", ""],
    ["quality", "Data Quality", profileColumnCount ? String(profileColumnCount) : ""],
    ["history", "History", detail.run_count ? String(detail.run_count) : ""],
    ["inspector", "Inspector", detail.quarantine_count ? String(detail.quarantine_count) : ""],
    ["copilot", "Copilot", ""],
    ["settings", "Rules & Settings", ""],
  ];
  let mainAction = "";
  if (detail.source_type === "api") {
    mainAction = pullToggleHTML(detail);
  } else if (detail.source_type === "s3") {
    mainAction = `<button type="button" class="btn primary small" data-action="scroll-source">${iconSvg("cloud", 15)} Trigger setup</button>`;
  }
  main.innerHTML = `
    ${state.datasetTab === "copilot" ? "" : `
    <div class="dataset-head-slim">
      <div class="dataset-head-main">
        <div class="dataset-title-row slim">
          <h1>${escapeHtml(detail.name)}</h1>
          ${sourceBadge(detail.source_type)}
          <span class="dataset-badges" id="datasetBadges">${datasetBadgesHTML(detail)}</span>
        </div>
        <p class="dataset-sub" id="datasetSubline">${escapeHtml(datasetSublineText(detail))}</p>
      </div>
      <div class="dataset-head-actions">
        ${mainAction}
      </div>
    </div>`}
    <div class="subnav" role="tablist" aria-label="Dataset workspace sections">
      ${tabs.map(([key, label, count]) => `
        <button type="button" role="tab" aria-selected="${state.datasetTab === key}" class="subnav-btn ${state.datasetTab === key ? "active" : ""}" data-dataset-tab="${key}">
          ${label}${count ? `<span class="tab-count">${escapeHtml(count)}</span>` : ""}
        </button>`).join("")}
    </div>
    <div id="datasetTabContent" class="dataset-tab-content">${datasetTabHTML()}</div>`;

  if (state.datasetTab === "copilot") renderChatPane(detail.id);
  if (state.datasetTab === "overview" && state.scrollToSource) {
    state.scrollToSource = false;
    requestAnimationFrame(scrollToSourcePanel);
  }
}

function datasetTabHTML() {
  switch (state.datasetTab) {
    case "quality": return qualityHTML(state.detail);
    case "history": return datasetHistoryHTML();
    case "inspector": return inspectorHTML();
    case "copilot": return chatShellHTML(state.datasetId);
    case "settings": return settingsHTML();
    default: return datasetOverviewHTML();
  }
}

/* ------------------------------------------------- dataset overview (monitor) */
function uploadDropzoneHTML() {
  return `
    <div class="dropzone" id="dropzone" tabindex="0" role="button" aria-label="Upload a CSV, Parquet, or JSON file">
      <input type="file" id="uploadInput" class="file-input-hidden" accept=".csv,.parquet,.json">
      <div class="dropzone-icon">${iconSvg("upload", 26)}</div>
      <div class="dropzone-body">
        <strong>${state.uploading ? "Uploading and validating…" : "Drop a CSV, Parquet, or JSON file here"}</strong>
        <span>or <button type="button" class="link-btn" data-action="pick-upload">browse files</button> · JSON is converted to CSV automatically · every upload evaluates Strict, Balanced, and Baseline checks</span>
      </div>
    </div>
    ${state.uploadError ? `<p class="msg error upload-error" role="alert">${escapeHtml(state.uploadError)}</p>` : ""}`;
}

function s3DropzoneHTML() {
  return `
    <div class="dropzone compact" id="s3Dropzone" tabindex="0" role="button" aria-label="Send a test S3 trigger event">
      <input type="file" id="s3TestInput" class="file-input-hidden" accept=".csv,.parquet,.json">
      <div class="dropzone-body">
        <strong>${state.uploading ? "Sending trigger event…" : "Test the trigger with a file"}</strong>
        <span>Posts a CSV, Parquet, or JSON file to the S3 trigger endpoint using this dataset's token and records a run with source S3 trigger.</span>
      </div>
      <button type="button" class="btn ghost small" data-action="pick-s3-test">Choose file</button>
    </div>
    ${state.uploadError ? `<p class="msg error upload-error" role="alert">${escapeHtml(state.uploadError)}</p>` : ""}`;
}

function sourcePanelHTML(detail) {
  const sc = detail.source_config || {};
  if (detail.source_type === "upload") {
    return `
      <section class="card" id="sourcePanel">
        <div class="card-head">
          <div>
            <h2>Send data</h2>
            <p class="card-sub">Upload a CSV, Parquet, or JSON file to validate it against this dataset's rules. JSON is converted to CSV automatically; files are streamed to a temp file and removed after the run.</p>
          </div>
          <span class="badge source upload">Manual upload</span>
        </div>
        ${uploadDropzoneHTML()}
      </section>`;
  }
  if (detail.source_type === "api") {
    return `
      <section class="card" id="sourcePanel">
        <div class="card-head">
          <div>
            <h2>Live data API</h2>
            <p class="card-sub">Pull the configured endpoint (CSV, Parquet, or JSON — JSON is converted to CSV automatically), validate all three checks, and record a run.</p>
          </div>
          ${pullToggleHTML(detail)}
        </div>
        <div class="source-meta-grid api">
          <div class="span-2"><span class="detail-label">Endpoint URL</span><code class="detail-value wrap">${escapeHtml(sc.endpoint_url || "—")}</code></div>
          <div><span class="detail-label">Format</span><span class="detail-value">${escapeHtml(sc.format || "auto")}</span></div>
          <div><span class="detail-label">Auth</span><span class="detail-value">${sc.auth_configured ? `Configured${sc.auth_header ? ` · ${escapeHtml(sc.auth_header)}` : ""}` : "None (public endpoint)"}</span></div>
          <div><span class="detail-label">Last pull</span><span class="detail-value">${escapeHtml(relTime(detail.last_ingested_at))}</span></div>
          <div class="span-2"><span class="detail-label">Live stream</span><span class="detail-value${isFetchStopped(detail) ? " stopped" : ""}">${escapeHtml(streamText(detail))}</span></div>
          <div class="span-2"><span class="detail-label">Retention</span><span class="detail-value">${escapeHtml(retentionLabel(sc))}</span></div>
        </div>
        ${state.pullError ? `<p class="msg error pull-error" role="alert">Pull failed: ${escapeHtml(state.pullError)}</p>` : ""}
      </section>`;
  }
  const triggerUrl = `${window.location.origin}/api/v1/triggers/s3/${detail.id}`;
  return `
    <section class="card" id="sourcePanel">
      <div class="card-head">
        <div>
          <h2>S3 trigger</h2>
          <p class="card-sub">Send files from your S3 event pipeline with this dataset's token. The token is only visible to you in this workspace.</p>
        </div>
        <span class="badge source s3">S3 trigger</span>
      </div>
      <div class="source-meta-grid">
        <div><span class="detail-label">Bucket</span><span class="detail-value">${escapeHtml(sc.bucket || "—")}</span></div>
        <div><span class="detail-label">Prefix</span><span class="detail-value">${escapeHtml(sc.prefix || "—")}</span></div>
        <div><span class="detail-label">Region</span><span class="detail-value">${escapeHtml(sc.region || "—")}</span></div>
        <div><span class="detail-label">Trigger URL</span><code class="detail-value wrap">${escapeHtml(triggerUrl)}</code></div>
      </div>
      <div class="token-row">
        <span class="detail-label">X-Trigger-Token</span>
        <code class="token-value" id="triggerTokenValue">${escapeHtml(detail.trigger_token || "—")}</code>
        <button type="button" class="btn ghost tiny" data-copy-snippet="s3-token">Copy token</button>
      </div>
      <div class="snippet-box">
        <div class="snippet-head">
          <span class="detail-label">Trigger from your pipeline</span>
          <button type="button" class="btn ghost tiny" data-copy-snippet="s3-curl">Copy curl</button>
        </div>
        <pre class="code-block">${escapeHtml(s3CurlSnippet(detail))}</pre>
      </div>
      ${s3DropzoneHTML()}
    </section>`;
}

function streamInfo(detail) {
  if (!detail || detail.source_type !== "api") return null;
  const sc = detail.source_config || {};
  return {
    enabled: sc.stream_enabled !== false,
    interval: Math.min(Math.max(Number(sc.stream_interval_seconds) || 1, 1), 60),
    window: Math.min(Math.max(Number(sc.stream_window_minutes) || 15, 1), 15),
  };
}

function streamText(detail) {
  const info = streamInfo(detail);
  if (!info) return "—";
  if (isFetchStopped(detail)) return "Data fetch stopped — use Start pull to resume";
  if (!info.enabled) return "Off — use Start pull to resume";
  return `Every ${info.interval}s · Last ${info.window} min`;
}

function fmtAgoSeconds(value) {
  const date = parseTs(value);
  if (!date) return "never";
  const sec = Math.max(0, Math.floor((Date.now() - date.getTime()) / 1000));
  if (sec < 5) return "just now";
  if (sec < 60) return `${sec}s ago`;
  const min = Math.floor(sec / 60);
  return min < 60 ? `${min}m ago` : `${Math.floor(min / 60)}h ago`;
}

function fmtChartNumber(value) {
  if (!Number.isFinite(value)) return "—";
  if (Number.isInteger(value)) return value.toLocaleString();
  const abs = Math.abs(value);
  const digits = abs >= 1000 ? 2 : abs >= 1 ? 4 : 8;
  return value.toLocaleString(undefined, { maximumFractionDigits: digits });
}

function fmtClockTime(value) {
  const date = parseTs(value);
  if (!date) return "—";
  return date.toLocaleTimeString("en-GB", { hour12: false });
}

function retentionLabel(sc) {
  const bits = [];
  if (sc && sc.keep_latest_only) bits.push("Keep latest pull only");
  const minutes = Number(sc && sc.retention_minutes) || 0;
  if (minutes > 0) bits.push(`Delete after ${fmtInterval(minutes)}`);
  return bits.length ? bits.join(" · ") : "Keep all history";
}

function isIdLikeColumn(name) {
  const lower = String(name || "").toLowerCase();
  return (
    lower === "id" ||
    lower.endsWith("_id") ||
    lower.endsWith(".id") ||
    lower === "index" ||
    lower === "idx" ||
    lower === "row" ||
    lower === "row_number"
  );
}

function numericSeries(rows, columns) {
  let fallback = null;
  for (const column of columns || []) {
    const values = [];
    let nonEmpty = 0;
    for (const row of rows || []) {
      const raw = row[column];
      if (raw === null || raw === undefined || String(raw).trim() === "") continue;
      nonEmpty += 1;
      const num = Number(raw);
      if (Number.isFinite(num)) values.push(num);
    }
    if (values.length > 0 && values.length >= nonEmpty * 0.8) {
      const candidate = { column, values };
      if (!isIdLikeColumn(column)) return candidate;
      if (!fallback) fallback = candidate;
    }
  }
  return fallback;
}

function sparklineHTML(series, label = "sampled trend", times = null, metricColumns = null) {
  if (!series || !series.values.length) {
    return `<div class="empty-inline">No numeric column in the rows to chart.</div>`;
  }
  sparklineHTML._seq = (sparklineHTML._seq || 0) + 1;
  const gradientId = `liveSparkFill${sparklineHTML._seq}`;
  const values = series.values;
  const w = 560;
  const h = 150;
  const padL = 58;
  const padR = 12;
  const padT = 10;
  const padB = 24;
  const plotW = w - padL - padR;
  const plotH = h - padT - padB;
  const min = Math.min(...values);
  const max = Math.max(...values);
  const flat = max === min;
  const domainMin = flat ? min - 1 : min;
  const domainMax = flat ? max + 1 : max;
  const yOf = (value) => padT + plotH - ((value - domainMin) / (domainMax - domainMin)) * plotH;
  const xOf = (index) => padL + (values.length > 1 ? (index * plotW) / (values.length - 1) : plotW / 2);
  const points = values.map((value, index) => [xOf(index), yOf(value)]);
  const ys = points.map(([, y]) => y);
  const line = points.map(([x, y], i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
  const first = points[0];
  const lastPoint = points[points.length - 1];
  const area = `${line} L${lastPoint[0].toFixed(1)},${(padT + plotH).toFixed(1)} L${first[0].toFixed(1)},${(padT + plotH).toFixed(1)} Z`;
  const latest = values[values.length - 1];
  const delta = latest - values[0];
  const deltaText = values[0] !== 0
    ? `${delta >= 0 ? "+" : ""}${fmtChartNumber(delta)} (${delta >= 0 ? "+" : ""}${fmtChartNumber((delta / Math.abs(values[0])) * 100)}%)`
    : `${delta >= 0 ? "+" : ""}${fmtChartNumber(delta)}`;
  const levels = flat ? [min] : [min, (min + max) / 2, max];
  const gridlines = levels.map((level) => {
    const y = yOf(level);
    return `<line class="chart-gridline" x1="${padL}" y1="${y.toFixed(1)}" x2="${w - padR}" y2="${y.toFixed(1)}"/><text class="chart-axis-label" x="${padL - 6}" y="${(y + 3).toFixed(1)}" text-anchor="end">${escapeHtml(fmtChartNumber(level))}</text>`;
  }).join("");
  const hasTimes = Array.isArray(times) && times.length === values.length;
  const xLabels = `
        <text class="chart-axis-label" x="${padL}" y="${h - 6}">${hasTimes ? escapeHtml(fmtClockTime(times[0])) : "first"}</text>
        <text class="chart-axis-label" x="${w - padR}" y="${h - 6}" text-anchor="end">${hasTimes ? escapeHtml(fmtClockTime(times[times.length - 1])) : "latest"}</text>`;
  window.__chartData = window.__chartData || {};
  window.__chartData[gradientId] = { column: series.column, values, times: hasTimes ? times : null, ys, padL, padR, w, h };
  const metricPicker = Array.isArray(metricColumns) && metricColumns.length > 1
    ? `<div class="chart-metric-picker" data-chart-metric-picker>
        <button type="button" class="chart-metric-btn" data-chart-metric-toggle aria-haspopup="menu" aria-expanded="false" aria-controls="${gradientId}Menu" aria-label="Chart metric: ${escapeHtml(series.column)} — change metric" title="Change chart metric">
          <span class="chart-metric-kicker">Metric</span>
          <span class="chart-metric-value">${escapeHtml(series.column)}</span>
          <svg class="chart-metric-chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M6 9l6 6 6-6"/></svg>
        </button>
        <div class="chart-metric-menu" id="${gradientId}Menu" role="menu" aria-label="Chart metric" data-chart-metric-menu hidden>
          <div class="chart-metric-menu-head" role="presentation">Plot metric</div>
          ${metricColumns.map((m) => `<button type="button" class="chart-metric-option" role="menuitemradio" aria-checked="${m === series.column ? "true" : "false"}" data-chart-metric-option="${escapeHtml(m)}"><span class="chart-metric-option-name">${escapeHtml(m)}</span><span class="chart-metric-check" aria-hidden="true">✓</span></button>`).join("")}
        </div>
      </div>`
    : "";
  const hoverIdx = Number.isInteger(state._chartHoverIdx) && state._chartHoverIdx >= 0 && state._chartHoverIdx < values.length
    ? state._chartHoverIdx
    : null;
  const hoverX = hoverIdx !== null ? xOf(hoverIdx) : 0;
  const hoverY = hoverIdx !== null ? ys[hoverIdx] : 0;
  const hoverText = hoverIdx !== null
    ? `${series.column}: ${fmtChartNumber(values[hoverIdx])}${hasTimes ? ` · ${fmtClockTime(times[hoverIdx])}` : ""}`
    : "";
  return `
    <div class="live-chart">
      <div class="live-chart-head">
        <div class="live-chart-title">
          <span class="detail-label">${escapeHtml(series.column)} · ${escapeHtml(label)}</span>
          <span class="chart-kind">Visual representation of data movement</span>
        </div>
        ${metricPicker}
        <span class="live-chart-stats">
          <span>min ${escapeHtml(fmtChartNumber(min))}</span>
          <span>max ${escapeHtml(fmtChartNumber(max))}</span>
          <span class="chart-delta ${delta >= 0 ? "up" : "down"}">${escapeHtml(deltaText)}</span>
          <strong>latest ${escapeHtml(fmtChartNumber(latest))}</strong>
        </span>
      </div>
      <svg class="sparkline" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none" role="img" aria-label="Data movement chart — trend for ${escapeHtml(series.column)}">
        <defs>
          <linearGradient id="${gradientId}" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" class="chart-grad-start"/>
            <stop offset="100%" class="chart-grad-end"/>
          </linearGradient>
        </defs>
        ${gridlines}
        <path d="${area}" fill="url(#${gradientId})"></path>
        <path d="${line}" class="chart-line" vector-effect="non-scaling-stroke"></path>
        <circle class="chart-latest-dot" cx="${lastPoint[0].toFixed(1)}" cy="${lastPoint[1].toFixed(1)}" r="3.6"></circle>
        <line class="chart-crosshair" x1="${hoverX}" y1="${padT}" x2="${hoverX}" y2="${padT + plotH}" style="${hoverIdx !== null ? "" : "display:none"}"></line>
        <circle class="chart-hover-dot" cx="${hoverX}" cy="${hoverY}" r="4" style="${hoverIdx !== null ? "" : "display:none"}"></circle>
        <rect class="chart-hover-zone" data-chart-id="${gradientId}" x="${padL}" y="${padT}" width="${plotW}" height="${plotH}" fill="transparent" style="cursor:crosshair" onmousemove="chartHover(event, this)" onmouseleave="chartHoverEnd(this)"></rect>
        ${xLabels}
      </svg>
      <div class="chart-tooltip" ${hoverIdx !== null ? `style="left:${Math.min(94, Math.max(6, (hoverX / w) * 100))}%;top:${(hoverY / h) * 100}%"` : "hidden"}>${escapeHtml(hoverText)}</div>
    </div>`;
}

function numericSeriesFor(rows, column) {
  const values = [];
  let nonEmpty = 0;
  for (const row of rows || []) {
    const raw = row[column];
    if (raw === null || raw === undefined || String(raw).trim() === "") continue;
    nonEmpty += 1;
    const num = Number(raw);
    if (Number.isFinite(num)) values.push(num);
  }
  return values.length > 0 && values.length >= nonEmpty * 0.8 ? { column, values } : null;
}

function chartHover(event, zone) {
  const chart = zone.closest(".live-chart");
  const data = (window.__chartData || {})[zone.dataset.chartId];
  if (!chart || !data || !data.values.length) return;
  const svg = zone.closest("svg");
  const rect = svg.getBoundingClientRect();
  const plotW = data.w - data.padL - data.padR;
  const frac = (event.clientX - rect.left) / rect.width;
  const idx = Math.max(
    0,
    Math.min(data.values.length - 1, Math.round(((frac * data.w - data.padL) / plotW) * (data.values.length - 1))),
  );
  const px = data.padL + (data.values.length > 1 ? (idx * plotW) / (data.values.length - 1) : plotW / 2);
  const py = data.ys[idx];
  state._chartHoverIdx = idx;
  const crosshair = chart.querySelector(".chart-crosshair");
  const dot = chart.querySelector(".chart-hover-dot");
  const tip = chart.querySelector(".chart-tooltip");
  if (crosshair) {
    crosshair.setAttribute("x1", px);
    crosshair.setAttribute("x2", px);
    crosshair.style.display = "";
  }
  if (dot) {
    dot.setAttribute("cx", px);
    dot.setAttribute("cy", py);
    dot.style.display = "";
  }
  if (tip) {
    const timeText = data.times && data.times[idx] ? ` · ${fmtClockTime(data.times[idx])}` : "";
    tip.textContent = `${data.column}: ${fmtChartNumber(data.values[idx])}${timeText}`;
    tip.style.left = `${Math.min(94, Math.max(6, (px / data.w) * 100))}%`;
    tip.style.top = `${(py / data.h) * 100}%`;
    tip.hidden = false;
  }
}

function chartHoverEnd(zone) {
  state._chartHoverIdx = null;
  const chart = zone.closest(".live-chart");
  if (!chart) return;
  chart.querySelectorAll(".chart-crosshair, .chart-hover-dot").forEach((el) => { el.style.display = "none"; });
  const tip = chart.querySelector(".chart-tooltip");
  if (tip) tip.hidden = true;
}

function chartMetricChange(column) {
  if (!column) return;
  closeChartMetricMenu();
  state.chartColumn = column;
  state._chartHoverIdx = null;
  const wrap = document.querySelector("#liveChartWrap");
  if (!wrap || !state._chartRows) return;
  const series = numericSeriesFor(state._chartRows, column)
    || numericSeries(state._chartRows, state._chartColumns);
  const metricColumns = (state._chartColumns || []).filter((c) => numericSeriesFor(state._chartRows, c));
  wrap.innerHTML = sparklineHTML(series, state._chartLabel || "sampled trend", state._chartTimes, metricColumns);
  const nextToggle = wrap.querySelector("[data-chart-metric-toggle]");
  if (nextToggle) nextToggle.focus({ preventScroll: true });
}

function liveChartHTML(detail, snapshot) {
  const columns = snapshot.columns || [];
  const rows = snapshot.rows || [];
  const stream = state.stream && state.stream.dataset_id === detail.id ? state.stream : null;
  const streamRows = stream && Array.isArray(stream.points)
    ? stream.points.map((point) => point.row || {})
    : [];
  const useStream = streamRows.length >= 2;
  const chartRows = useStream ? streamRows : rows;
  const chartCols = useStream ? (stream.columns || columns) : columns;
  const chartTimes = useStream ? stream.points.map((point) => point.captured_at) : null;
  const stopped = isFetchStopped(detail);
  const label = stopped ? "Stopped trend" : useStream ? "Last 15 min trend" : "sampled trend";
  state._chartRows = chartRows;
  state._chartColumns = chartCols;
  state._chartTimes = chartTimes;
  state._chartLabel = label;
  const metricColumns = chartCols.filter((c) => numericSeriesFor(chartRows, c));
  const chosen = state.chartColumn && metricColumns.includes(state.chartColumn)
    ? numericSeriesFor(chartRows, state.chartColumn)
    : null;
  const series = chosen || numericSeries(chartRows, chartCols);
  return `<div class="live-chart-box${stopped ? " stopped" : ""}"><div id="liveChartWrap">${sparklineHTML(series, label, chartTimes, metricColumns)}</div></div>`;
}

function liveTrackingHTML(detail) {
  const live = state.live && state.live.dataset_id === detail.id ? state.live : null;
  const snapshot = live && live.latest;
  const pulls = (live && live.pulls) || [];
  const livePill = isFetchStopped(detail)
    ? `<span class="live-pill stopped"><span class="live-dot"></span>Data fetch stopped</span>`
    : `<span class="live-pill"><span class="live-dot"></span>Live · refreshes every 1s</span>`;
  let body = "";
  if (!snapshot) {
    body = `<div class="empty-inline tall">No data tracked yet. Click <strong>Start pull</strong> to fetch the endpoint — the latest rows, data movement chart, and pull history will appear here.</div>`;
  } else {
    const columns = snapshot.columns || [];
    const rows = snapshot.rows || [];
    const visibleColumns = columns.slice(0, 8);
    const visibleRows = rows.slice(0, 10);
    const chartHTML = liveChartHTML(detail, snapshot);
    const rowsTable = visibleColumns.length
      ? `
        <div class="table-wrap live-table-wrap">
          <table class="data-table compact live-table">
            <thead><tr>${visibleColumns.map((column) => `<th>${escapeHtml(column)}</th>`).join("")}</tr></thead>
            <tbody>
              ${visibleRows.map((row) => `<tr>${visibleColumns.map((column) => `<td title="${escapeHtml(row[column] ?? "")}">${escapeHtml(row[column] ?? "")}</td>`).join("")}</tr>`).join("")}
            </tbody>
          </table>
        </div>
        <p class="live-table-note">Showing ${fmtNumber(visibleRows.length)} of ${fmtNumber(rows.length)} sampled row${rows.length === 1 ? "" : "s"} · latest pull scanned ${fmtNumber(snapshot.total_rows)} row${snapshot.total_rows === 1 ? "" : "s"}${columns.length > visibleColumns.length ? ` · ${columns.length - visibleColumns.length} more column(s) hidden` : ""}.</p>`
      : `<div class="empty-inline">Latest pull had no columns to sample.</div>`;
    const pullList = pulls.length
      ? `<ul class="live-pull-list">${pulls.slice(0, 6).map((run) => `
          <li>
            <span class="live-pull-time">${escapeHtml(fmtDateTime(run.created_at))}</span>
            ${statusBadge(run.status)}
            <span class="live-pull-meta">${fmtNumber(run.total_rows)} rows · ${fmtNumber(run.invalid_rows)} invalid</span>
          </li>`).join("")}</ul>`
      : `<div class="empty-inline">No pulls recorded yet.</div>`;
    const retention = live
      ? retentionLabel({ keep_latest_only: live.keep_latest_only, retention_minutes: live.retention_minutes })
      : "Keep all history";
    body = `
      <div class="live-grid">
        <div class="live-main">
          <div class="live-snapshot-meta">
            ${statusBadge(snapshot.status)}
            <span>Snapshot ${escapeHtml(relTime(snapshot.created_at))} · ${escapeHtml(fmtFullDateTime(snapshot.created_at))}</span>
            <span class="muted">${fmtNumber(snapshot.total_rows)} rows · ${fmtNumber(columns.length)} columns · ${fmtNumber(snapshot.valid_rows)} valid · ${fmtNumber(snapshot.invalid_rows)} invalid</span>
          </div>
          ${chartHTML}
          ${rowsTable}
        </div>
        <aside class="live-side">
          <div class="live-side-block">
            <span class="detail-label">Recent pulls</span>
            ${pullList}
          </div>
          <div class="live-side-block">
            <span class="detail-label">Retention</span>
            <span class="live-retention">${escapeHtml(retention)}</span>
            <span class="muted small">Change in Rules &amp; Settings. Previous runs, snapshots, quarantine rows, and alerts are removed automatically after new pulls or once they age out.</span>
          </div>
        </aside>
      </div>`;
  }
  return `
    <section class="card live-card" id="livePanel">
      <div class="card-head">
        <div>
          <h2>Live data tracking</h2>
          <p class="card-sub">The chart is a <strong>visual representation of data movement</strong>: it plots the selected numeric column across the live stream window (Last 15 min, or sampled rows from the latest pull until stream points accumulate). Latest pulled rows, recent pulls, and retention are shown alongside. JSON responses are converted to CSV automatically before validation. For the continuous second-by-second feed, see Live streaming below.</p>
        </div>
        ${livePill}
      </div>
      ${body}
    </section>`;
}

/* ------------------------------------------------------ live streaming */
function streamBodyHTML(stream, detail) {
  const info = streamInfo(detail);
  if (!stream) {
    return `<div class="empty-inline tall">Waiting for the live stream…</div>`;
  }
  if (!stream.stream_enabled) {
    return `<div class="empty-inline tall">Live streaming is off for this dataset. Click <strong>Start pull</strong> above to resume pulling every second into the Last ${escapeHtml(String(info ? info.window : 15))} min window.</div>`;
  }
  const points = stream.points || [];
  if (!points.length) {
    return `<div class="empty-inline tall">Pulling every ${escapeHtml(String(stream.interval_seconds))}s — changed data will appear here and stay for the Last ${escapeHtml(String(stream.window_minutes))} min; older points are deleted automatically as new ones arrive.</div>`;
  }
  const latestAt = stream.latest_captured_at;
  const cols = (stream.columns || []).slice(0, 6);
  const latest10 = [...points].slice(-10).reverse();
  const liveTable = latest10.length ? `
        <div class="table-wrap stream-table-wrap">
          <table class="data-table compact stream-table">
            <thead><tr><th>Captured</th>${cols.map((column) => `<th>${escapeHtml(column)}</th>`).join("")}</tr></thead>
            <tbody>
              ${latest10.map((point, index) => `<tr${index === 0 ? ' class="newest-row"' : ""}><td class="stream-time">${escapeHtml(fmtClockTime(point.captured_at))}</td>${cols.map((column) => `<td title="${escapeHtml(point.row[column] ?? "")}">${escapeHtml(point.row[column] ?? "")}</td>`).join("")}</tr>`).join("")}
            </tbody>
          </table>
        </div>` : "";
  return `
    <div class="stream-meta">
      <span class="live-pill"><span class="live-dot"></span>${escapeHtml(stream.tag || "Last 15 min")}</span>
      <span class="muted">every ${escapeHtml(String(stream.interval_seconds))}s · ${fmtNumber(stream.total_points)} points in window · updated ${escapeHtml(fmtAgoSeconds(latestAt))}</span>
      ${stream.latest_quality_status ? statusBadge(stream.latest_quality_status) : ""}
    </div>
    ${liveTable}
    <p class="live-table-note">Newest first · showing latest ${fmtNumber(latest10.length)} of ${fmtNumber(stream.total_points)} points in the Last ${escapeHtml(String(stream.window_minutes))} min window${(stream.columns || []).length > cols.length ? ` · ${fmtNumber((stream.columns || []).length - cols.length)} more column(s) per point` : ""}. Older points are deleted automatically as new ones arrive.</p>`;
}

function streamPanelHTML(detail) {
  const stream = state.stream && state.stream.dataset_id === detail.id ? state.stream : null;
  const info = streamInfo(detail);
  const tag = stream ? stream.tag : `Last ${info ? info.window : 15} min`;
  return `
    <section class="card live-card" id="streamPanel">
      <div class="card-head">
        <div>
          <h2>Live streaming</h2>
          <p class="card-sub">Pulled continuously every second; only changed data is stored, in a rolling ${escapeHtml(tag)} window — older points are deleted as new ones arrive. The newest 10 rows update in place every second (no chart, no page reload).</p>
        </div>
        ${isFetchStopped(detail)
          ? `<span class="live-pill stopped"><span class="live-dot"></span>Data fetch stopped</span>`
          : `<span class="live-pill"><span class="live-dot"></span>${escapeHtml(tag)}</span>`}
      </div>
      <div id="streamPanelBody">${streamBodyHTML(stream, detail)}</div>
    </section>`;
}

/* --------------------------------------------------- data quality overview */
const PROFILE_TOP_VALUES_MAX = 20;

function fmtPct(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return "0%";
  return `${Number.isInteger(num) ? num : num.toFixed(1)}%`;
}

function isNullCell(value) {
  return (
    value === null ||
    value === undefined ||
    ["", "null", "none"].includes(String(value).trim().toLowerCase())
  );
}

function profileFromSample(snapshot) {
  const columns = snapshot.columns || [];
  const rows = snapshot.rows || [];
  return columns.map((column) => {
    const seen = [];
    const seenSet = new Set();
    let nulls = 0;
    const nums = [];
    const kinds = { boolean: 0, number: 0, date: 0, text: 0 };
    let allNumeric = true;
    let allBool = true;
    let allInt = true;
    for (const row of rows) {
      const raw = row[column];
      if (isNullCell(raw)) {
        nulls += 1;
        continue;
      }
      const text = String(raw);
      if (!seenSet.has(text)) {
        seenSet.add(text);
        seen.push(text);
      }
      const trimmed = text.trim();
      if (["true", "false"].includes(trimmed.toLowerCase())) kinds.boolean += 1;
      else if (trimmed !== "" && Number.isFinite(Number(trimmed))) kinds.number += 1;
      else if (/^\d{4}-\d{2}-\d{2}([Tt ]\d{2}:\d{2}.*)?$|^\d{1,2}\/\d{1,2}\/\d{2,4}$/.test(trimmed)) kinds.date += 1;
      else kinds.text += 1;
      if (!["true", "false"].includes(trimmed.toLowerCase())) allBool = false;
      const num = Number(trimmed);
      if (trimmed !== "" && Number.isFinite(num)) {
        nums.push(num);
        if (!Number.isInteger(num)) allInt = false;
      } else {
        allNumeric = false;
        allBool = false;
      }
    }
    const nonNull = rows.length - nulls;
    let type = "string";
    let minValue = null;
    let maxValue = null;
    if (nonNull > 0 && allBool) {
      type = "boolean";
    } else if (nonNull > 0 && allNumeric && nums.length) {
      type = allInt ? "integer" : "number";
      minValue = Math.min(...nums);
      maxValue = Math.max(...nums);
    }
    return {
      name: column,
      inferred_type: type,
      dominant_type_share_pct: nonNull > 0 ? Math.round((Math.max(...Object.values(kinds)) * 1000) / nonNull) / 10 : 0,
      null_count: nulls,
      null_pct: rows.length ? (nulls * 100) / rows.length : 0,
      distinct_count: seen.length,
      min_value: minValue,
      max_value: maxValue,
      max_length: null,
      sample_values: seen.slice(0, 4),
      top_values: [],
    };
  });
}

function effectiveProfile(detail) {
  const live = state.live && state.live.dataset_id === detail.id ? state.live : null;
  const snapshot = live && live.latest ? live.latest : null;
  if (!snapshot) return { snapshot: null, profile: null, sampled: false };
  if (Array.isArray(snapshot.column_profile) && snapshot.column_profile.length) {
    return { snapshot, profile: snapshot.column_profile, sampled: false };
  }
  return { snapshot, profile: profileFromSample(snapshot), sampled: true };
}

function columnRuleTags(detail, name) {
  const rc = detail.rule_config || {};
  const tags = [];
  if ((rc.required_columns || []).includes(name)) tags.push("Required");
  if ((rc.non_null_columns || []).includes(name)) tags.push("Non-null");
  if ((rc.unique_columns || []).includes(name)) tags.push("Unique");
  if (rc.regex_rules && Object.prototype.hasOwnProperty.call(rc.regex_rules, name)) tags.push("Regex");
  if (rc.numeric_ranges && Object.prototype.hasOwnProperty.call(rc.numeric_ranges, name)) {
    const bounds = rc.numeric_ranges[name] || {};
    const parts = [];
    if (bounds.min !== null && bounds.min !== undefined) parts.push(`min ${fmtChartNumber(bounds.min)}`);
    if (bounds.max !== null && bounds.max !== undefined) parts.push(`max ${fmtChartNumber(bounds.max)}`);
    tags.push(`Range ${parts.join(", ")}`);
  }
  return tags;
}

function schemaRowHTML(detail, entry) {
  const pct = Number(entry.null_pct) || 0;
  const tags = columnRuleTags(detail, entry.name);
  const numeric = entry.inferred_type === "integer" || entry.inferred_type === "number";
  const range = numeric
    ? entry.min_value !== null && entry.min_value !== undefined
      ? `${escapeHtml(fmtChartNumber(entry.min_value))} – ${escapeHtml(fmtChartNumber(entry.max_value))}`
      : "—"
    : entry.max_length !== null && entry.max_length !== undefined
      ? `max ${fmtNumber(entry.max_length)} chars`
      : "—";
  const values = entry.top_values && entry.top_values.length
    ? entry.top_values.map((item) => `<span class="value-chip" title="${escapeHtml(item.value)}">${escapeHtml(item.value)} <b>×${fmtNumber(item.count)}</b></span>`).join("")
    : (entry.sample_values || []).map((value) => `<span class="value-chip">${escapeHtml(value)}</span>`).join("");
  const nullCls = pct >= 10 ? "danger" : pct > 0 ? "warn" : "";
  return `
    <tr>
      <td>
        <div class="col-name">${escapeHtml(entry.name)}</div>
        ${tags.length ? `<div class="rule-tags">${tags.map((tag) => `<span class="rule-tag">${escapeHtml(tag)}</span>`).join("")}</div>` : ""}
      </td>
      <td><span class="type-tag">${escapeHtml(entry.inferred_type || "string")}</span></td>
      <td>
        <div class="null-cell">
          <span class="null-count">${fmtNumber(entry.null_count)} <span class="muted">(${fmtPct(pct)})</span></span>
          <span class="null-bar ${nullCls}"><i style="width:${Math.min(Math.max(pct, 0), 100)}%"></i></span>
        </div>
      </td>
      <td>${fmtNumber(entry.distinct_count)}</td>
      <td>${range}</td>
      <td><div class="value-chips">${values || '<span class="muted">—</span>'}</div></td>
    </tr>`;
}

function qualityRulesHTML(detail) {
  const rc = detail.rule_config || {};
  const latest = detail.latest_run;
  const failures = (latest && latest.failure_summary) || {};
  const checks = (latest && latest.checks) || [];
  const failureBadge = (label) => {
    const count = Number(failures[label]) || 0;
    return count > 0
      ? `<span class="badge danger">${fmtNumber(count)} failed</span>`
      : `<span class="badge success">0 failed</span>`;
  };
  const row = (kind, main, badge) => `
    <div class="rule-row">
      <div class="rule-row-main"><span class="rule-kind">${escapeHtml(kind)}</span> ${main}</div>
      ${badge || ""}
    </div>`;
  const rows = [];
  const required = rc.required_columns || [];
  if (required.length) {
    const baseline = checkByKey(checks, "baseline");
    rows.push(row(
      "Baseline",
      `<span>Required columns:</span> ${required.map((col) => `<code>${escapeHtml(col)}</code>`).join(" ")} <span class="muted">— must exist, file needs at least 1 row</span>`,
      baseline ? statusBadge(baseline.status) : "",
    ));
  }
  for (const col of rc.non_null_columns || []) {
    rows.push(row("Non-null", `<code>${escapeHtml(col)}</code> <span class="muted">— empty / null not allowed (soft, Balanced warns up to 2%)</span>`, failureBadge(`NOT_NULL(${col})`)));
  }
  for (const col of rc.unique_columns || []) {
    rows.push(row("Unique", `<code>${escapeHtml(col)}</code> <span class="muted">— no duplicate values (hard failure)</span>`, failureBadge(`UNIQUE(${col})`)));
  }
  for (const [col, pattern] of Object.entries(rc.regex_rules || {})) {
    rows.push(row("Regex", `<code>${escapeHtml(col)}</code> <span class="muted">— must match</span> <code class="regex-pattern">${escapeHtml(pattern)}</code> <span class="muted">(hard failure)</span>`, failureBadge(`REGEX(${col})`)));
  }
  for (const [col, bounds] of Object.entries(rc.numeric_ranges || {})) {
    const parts = [];
    if (bounds && bounds.min !== null && bounds.min !== undefined) parts.push(`min ${fmtChartNumber(bounds.min)}`);
    if (bounds && bounds.max !== null && bounds.max !== undefined) parts.push(`max ${fmtChartNumber(bounds.max)}`);
    rows.push(row("Range", `<code>${escapeHtml(col)}</code> <span class="muted">— numeric ${escapeHtml(parts.join(", "))} (soft failure)</span>`, failureBadge(`RANGE(${col})`)));
  }
  const strict = checkByKey(checks, "strict");
  const balanced = checkByKey(checks, "balanced");
  return `
    <section class="card">
      <div class="card-head">
        <div>
          <h2>Quality rules</h2>
          <p class="card-sub">The contract every ingestion is checked against. Counts show failures in the latest run.</p>
        </div>
        ${latest ? statusBadge(latest.status) : ""}
      </div>
      ${rows.length ? `<div class="rule-list">${rows.join("")}</div>` : `<div class="empty-inline">No custom rules configured — only the Baseline check applies (at least one row). Add rules in Rules &amp; Settings.</div>`}
      ${latest ? `
        <div class="quality-checks-row">
          ${strict ? `<span class="muted">Strict ${escapeHtml(statusLabel(strict.status))}</span>` : ""}
          ${balanced ? `<span class="muted">Balanced ${escapeHtml(statusLabel(balanced.status))}</span>` : ""}
        </div>
        <div class="quality-failures">${failureSummaryHTML(latest.failure_summary)}</div>` : ""}
      <div class="card-foot-actions">
        <button type="button" class="btn ghost small" data-dataset-tab="settings">Edit rules →</button>
      </div>
    </section>`;
}

function slaRulesHTML(detail) {
  const last = parseTs(detail.last_ingested_at);
  const intervalMs = (Number(detail.sla_interval_minutes) || 0) * 60000;
  let dueText = "No ingestion yet — the SLA clock starts at the first ingestion.";
  let elapsedPct = null;
  if (last && intervalMs > 0) {
    dueText = fmtFullDateTime(new Date(last.getTime() + intervalMs).toISOString());
    elapsedPct = Math.min(Math.max(((Date.now() - last.getTime()) / intervalMs) * 100, 0), 100);
  }
  const elapsedCls = elapsedPct === null ? "" : elapsedPct >= 100 ? "danger" : elapsedPct >= 75 ? "warn" : "";
  const status = detail.is_sla_breached
    ? `<span class="badge danger">SLA breached</span>`
    : last
      ? `<span class="badge success">Within SLA</span>`
      : `<span class="badge neutral">No ingestion yet</span>`;
  const live = state.live && state.live.dataset_id === detail.id ? state.live : null;
  const retention = live
    ? retentionLabel({ keep_latest_only: live.keep_latest_only, retention_minutes: live.retention_minutes })
    : retentionLabel(detail.source_config || {});
  const item = (label, value) => `
    <div class="sla-item"><span class="detail-label">${escapeHtml(label)}</span><span class="detail-value">${value}</span></div>`;
  return `
    <section class="card">
      <div class="card-head">
        <div>
          <h2>SLA rule</h2>
          <p class="card-sub">Freshness contract: data must arrive within the interval, or a breach alert opens.</p>
        </div>
        ${status}
      </div>
      <div class="sla-list">
        ${item("Interval", `Every ${escapeHtml(fmtInterval(detail.sla_interval_minutes))}`)}
        ${detail.source_type === "api" ? item("Live stream", escapeHtml(streamText(detail)) + (state.stream && state.stream.dataset_id === detail.id && state.stream.stream_enabled ? ` · ${fmtNumber(state.stream.total_points)} pts in window` : "")) : ""}
        ${item("Last ingestion", `${escapeHtml(fmtFullDateTime(detail.last_ingested_at))} <span class="muted">(${escapeHtml(relTime(detail.last_ingested_at))})</span>`)}
        ${item("Next due", escapeHtml(dueText))}
        ${item("Open alerts", fmtNumber(detail.open_alert_count))}
        ${item("Retention", escapeHtml(retention))}
      </div>
      ${elapsedPct !== null ? `
        <div class="sla-elapsed">
          <div class="sla-elapsed-head"><span class="muted">Interval elapsed since last ingestion</span><strong>${fmtPct(Math.round(elapsedPct))}</strong></div>
          <span class="null-bar ${elapsedCls}"><i style="width:${elapsedPct}%"></i></span>
        </div>` : ""}
      <div class="card-foot-actions">
        <button type="button" class="btn ghost small" data-dataset-tab="settings">Edit SLA &amp; retention →</button>
      </div>
    </section>`;
}

function dqStatus(score) {
  if (score === null || score === undefined || !Number.isFinite(score)) {
    return ["Not measured", "none", ""];
  }
  if (score >= 95) return ["Excellent", "passed", ""];
  if (score >= 80) return ["Good", "passed", ""];
  if (score >= 50) return ["Needs attention", "warned", "warn"];
  return ["Critical", "blocked", "danger"];
}

function dimensionCardHTML(name, definition, score, evidence) {
  const [label, pillCls, barCls] = dqStatus(score);
  const width = score === null || score === undefined ? 0 : Math.min(Math.max(score, 0), 100);
  return `
    <div class="dq-card">
      <div class="dq-head">
        <span class="dq-name">${escapeHtml(name)}</span>
        <span class="badge status ${pillCls}"><span class="dot"></span>${escapeHtml(label)}</span>
      </div>
      <div class="dq-score">${score === null || score === undefined ? "—" : escapeHtml(fmtPct(Math.round(score * 10) / 10))}</div>
      <p class="dq-def">${escapeHtml(definition)}</p>
      <span class="null-bar ${barCls}"><i style="width:${width}%"></i></span>
      <p class="dq-evidence">${escapeHtml(evidence)}</p>
    </div>`;
}

function qualityDimensionsHTML(detail, snapshot, profile) {
  const rc = detail.rule_config || {};
  const latest = detail.latest_run;
  const failures = (latest && latest.failure_summary) || {};
  const total = snapshot ? Number(snapshot.total_rows) || 0 : 0;
  const columns = snapshot ? snapshot.columns || [] : [];
  const entries = profile || [];
  const byName = new Map(entries.map((entry) => [entry.name, entry]));
  const totalNulls = entries.reduce((sum, entry) => sum + (Number(entry.null_count) || 0), 0);

  // Accuracy — proxy: share of rows fully conforming to the agreed contract.
  const accuracy = snapshot && total > 0 ? (Number(snapshot.valid_rows) * 100) / total : null;
  const accuracyEvidence = snapshot && total > 0
    ? `${fmtNumber(snapshot.valid_rows)} of ${fmtNumber(total)} rows fully conform to the contract (proxy — no external source of truth configured)`
    : "No ingestion yet to score";

  // Completeness — required schema present + non-null values where expected.
  let completeness = null;
  let completenessEvidence = "No ingestion yet to score";
  if (snapshot && total > 0) {
    const required = rc.required_columns || [];
    if (required.length) {
      const present = required.filter((col) => columns.includes(col));
      const presentScore = (present.length / required.length) * 100;
      const reqEntries = present.map((col) => byName.get(col)).filter(Boolean);
      const nonNullScore = reqEntries.length
        ? reqEntries.reduce((sum, entry) => sum + (100 - (Number(entry.null_pct) || 0)), 0) / reqEntries.length
        : 0;
      completeness = (presentScore + nonNullScore) / 2;
      const missing = required.filter((col) => !columns.includes(col));
      completenessEvidence = missing.length
        ? `Missing required column(s): ${missing.join(", ")}`
        : `${required.length} required column(s) present · ${fmtNumber(totalNulls)} null cells overall`;
    } else if (columns.length) {
      const cells = total * columns.length;
      completeness = cells > 0 ? Math.max(0, (1 - totalNulls / cells) * 100) : null;
      completenessEvidence = `${fmtNumber(totalNulls)} null cells across ${fmtNumber(columns.length)} columns (no required-column contract)`;
    }
  }

  // Consistency — dominant format/type share per column (weighted by values).
  let consistency = null;
  let consistencyEvidence = "No ingestion yet to score";
  if (snapshot && total > 0) {
    let weighted = 0;
    let weights = 0;
    for (const entry of entries) {
      const share = entry.dominant_type_share_pct;
      if (share === null || share === undefined) continue;
      const nonNull = Math.max(total - (Number(entry.null_count) || 0), 0);
      weighted += Number(share) * nonNull;
      weights += nonNull;
    }
    if (weights > 0) {
      consistency = weighted / weights;
      consistencyEvidence = "Share of values matching each column's dominant format (number/boolean/date/text)";
    } else {
      consistencyEvidence = "Profile predates format-consistency scoring — the next ingestion stores it";
    }
  }

  // Validity — regex/range rule failures; falls back to type conformance.
  let validity = null;
  let validityEvidence = "No ingestion yet to score";
  if (snapshot && total > 0) {
    const ruleFails = Object.entries(failures)
      .filter(([label]) => label.startsWith("REGEX(") || label.startsWith("RANGE("))
      .reduce((sum, [, count]) => sum + (Number(count) || 0), 0);
    const hasValidityRules = Object.keys(rc.regex_rules || {}).length > 0 || Object.keys(rc.numeric_ranges || {}).length > 0;
    if (hasValidityRules) {
      validity = Math.max(0, (1 - ruleFails / total) * 100);
      validityEvidence = `${fmtNumber(ruleFails)} regex/range rule failure(s) in the latest run`;
    } else {
      validity = consistency;
      validityEvidence = "No regex/range rules configured — based on dominant type conformance";
    }
  }

  // Uniqueness — duplicate rate on configured unique columns (weakest link).
  let uniqueness = null;
  let uniquenessEvidence = "No ingestion yet to score";
  const uniqueCols = rc.unique_columns || [];
  if (snapshot && total > 0) {
    if (uniqueCols.length) {
      let worstCol = null;
      let worstScore = 100;
      for (const col of uniqueCols) {
        const dup = Number(failures[`UNIQUE(${col})`]) || 0;
        const colScore = Math.max(0, (1 - dup / total) * 100);
        if (colScore < worstScore) {
          worstScore = colScore;
          worstCol = col;
        }
      }
      uniqueness = worstScore;
      uniquenessEvidence = worstCol && worstScore < 100
        ? `Weakest: ${worstCol} — ${fmtNumber(Number(failures[`UNIQUE(${worstCol})`]) || 0)} duplicate row(s) in the latest run`
        : `No duplicates on ${uniqueCols.join(", ")} in the latest run`;
    } else {
      uniquenessEvidence = "No unique columns configured — add a unique rule (Rules & Settings) to measure duplicates";
    }
  }

  // Timeliness — freshness against the SLA interval.
  let timeliness = null;
  let timelinessEvidence = "No ingestion yet";
  const last = parseTs(detail.last_ingested_at);
  const intervalMs = (Number(detail.sla_interval_minutes) || 0) * 60000;
  if (last && intervalMs > 0) {
    const elapsedPct = ((Date.now() - last.getTime()) / intervalMs) * 100;
    timeliness = Math.max(0, 100 - Math.min(elapsedPct, 100));
    const due = new Date(last.getTime() + intervalMs);
    timelinessEvidence = detail.is_sla_breached
      ? `SLA breached — last ingestion ${relTime(detail.last_ingested_at)} (was due ${fmtFullDateTime(due.toISOString())})`
      : `Last ingestion ${relTime(detail.last_ingested_at)} · next due ${fmtFullDateTime(due.toISOString())}`;
  }

  const dimensions = [
    dimensionCardHTML("Accuracy", "Matches the real world or an agreed source of truth.", accuracy, accuracyEvidence),
    dimensionCardHTML("Completeness", "Has all expected records and fields without big gaps.", completeness, completenessEvidence),
    dimensionCardHTML("Consistency", "Agrees across systems and follows uniform formats.", consistency, consistencyEvidence),
    dimensionCardHTML("Validity", "Fits business rules, types, ranges, and patterns.", validity, validityEvidence),
    dimensionCardHTML("Uniqueness", "Free of accidental duplicates.", uniqueness, uniquenessEvidence),
    dimensionCardHTML("Timeliness", "Fresh and available when decisions actually need it.", timeliness, timelinessEvidence),
  ];
  const measured = [accuracy, completeness, consistency, validity, uniqueness, timeliness]
    .filter((score) => score !== null && score !== undefined && Number.isFinite(score));
  const overall = measured.length ? measured.reduce((sum, score) => sum + score, 0) / measured.length : null;
  const [overallLabel, overallCls] = dqStatus(overall);
  return `
    <section class="card">
      <div class="card-head">
        <div>
          <h2>Core dimensions</h2>
          <p class="card-sub">How this dataset scores across the six traits teams judge data quality by, computed from the latest run's profile, checks, and SLA state. Accuracy is a contract-conformance proxy (no external source of truth configured).</p>
        </div>
        ${overall !== null ? `<span class="badge status ${overallCls}"><span class="dot"></span>Overall ${escapeHtml(fmtPct(Math.round(overall * 10) / 10))} · ${escapeHtml(overallLabel)} · ${measured.length}/6 measured</span>` : ""}
      </div>
      <div class="dq-grid">${dimensions.join("")}</div>
    </section>`;
}

function qualityHTML(detail) {
  const { snapshot, profile, sampled } = effectiveProfile(detail);
  const rc = detail.rule_config || {};
  const columns = snapshot ? snapshot.columns || [] : [];
  const missingRequired = snapshot ? (rc.required_columns || []).filter((col) => !columns.includes(col)) : [];
  const totalNulls = profile ? profile.reduce((sum, entry) => sum + (Number(entry.null_count) || 0), 0) : 0;
  const colsWithNulls = profile ? profile.filter((entry) => Number(entry.null_count) > 0).length : 0;
  const worst = profile && profile.length
    ? [...profile].sort((a, b) => (Number(b.null_pct) || 0) - (Number(a.null_pct) || 0))[0]
    : null;
  const validPct = snapshot && snapshot.total_rows ? (snapshot.valid_rows * 100) / snapshot.total_rows : null;
  const kpi = (label, value, sub, cls = "") => `
    <div class="kpi ${cls}">
      <span class="kpi-label">${escapeHtml(label)}</span>
      <span class="kpi-value">${escapeHtml(value)}</span>
      <span class="kpi-sub">${escapeHtml(sub)}</span>
    </div>`;
  return `
    <div class="kpi-grid six">
      ${kpi("Columns", snapshot ? fmtNumber(columns.length) : "0", snapshot ? `latest run schema` : "no ingestion yet")}
      ${kpi("Rows scanned", snapshot ? fmtNumber(snapshot.total_rows) : "0", snapshot ? `${fmtNumber(snapshot.valid_rows)} valid · ${fmtNumber(snapshot.invalid_rows)} invalid` : "latest run")}
      ${kpi("Null cells", fmtNumber(totalNulls), worst && totalNulls ? `worst: ${worst.name} (${fmtPct(worst.null_pct)})` : "across all columns", totalNulls ? "accent-warn" : "")}
      ${kpi("Columns with nulls", snapshot ? fmtNumber(colsWithNulls) : "0", snapshot ? `of ${fmtNumber(columns.length)} columns` : "—")}
      ${kpi("Missing required", fmtNumber(missingRequired.length), missingRequired.length ? missingRequired.join(", ") : "all required present", missingRequired.length ? "accent-danger" : "")}
      ${kpi("Valid rows", validPct === null ? "—" : fmtPct(Math.round(validPct * 10) / 10), snapshot ? escapeHtml(statusLabel(snapshot.status)) : "latest run")}
    </div>

    ${qualityDimensionsHTML(detail, snapshot, profile)}

    <section class="card">
      <div class="card-head">
        <div>
          <h2>Schema, values &amp; null counts</h2>
          <p class="card-sub">${snapshot
            ? `Latest run ${escapeHtml(fmtFullDateTime(snapshot.created_at))} · ${escapeHtml(sourceLabel(detail.source_type))} · type is inferred from values · top values shown for columns with ${PROFILE_TOP_VALUES_MAX} or fewer distinct values`
            : "Schema and column profile appear after the first ingestion."}</p>
        </div>
        ${snapshot ? statusBadge(snapshot.status) : ""}
      </div>
      ${snapshot ? `
        ${sampled ? `<p class="msg warning" role="status">This snapshot predates full-scan profiling, so the counts below are computed from its ${fmtNumber((snapshot.rows || []).length)} sampled rows. The next ingestion stores a full profile.</p>` : ""}
        <div class="table-wrap">
          <table class="data-table compact profile-table">
            <thead><tr><th>Column</th><th>Type</th><th>Nulls</th><th>Distinct</th><th>Range</th><th>Values</th></tr></thead>
            <tbody>${profile.map((entry) => schemaRowHTML(detail, entry)).join("")}</tbody>
          </table>
        </div>`
        : `<div class="empty-inline tall">No data profiled yet. ${detail.source_type === "upload" ? "Upload a file from the Overview tab" : detail.source_type === "api" ? "Click Start pull on the Overview tab" : "Send a trigger event from the Overview tab"} to see the schema, types, null counts, and values here.</div>`}
    </section>

    <div class="quality-grid">
      ${qualityRulesHTML(detail)}
      ${slaRulesHTML(detail)}
    </div>`;
}

function qualitySummaryHTML(detail) {
  const { snapshot, profile, sampled } = effectiveProfile(detail);
  if (!snapshot) {
    return `
    <section class="card quality-summary">
      <div class="card-head">
        <div>
          <h2>Data quality overview</h2>
          <p class="card-sub">Schema, types, null counts, and values from the latest run will appear here after the first ingestion.</p>
        </div>
        <button type="button" class="btn ghost small" data-dataset-tab="quality">Open Data Quality →</button>
      </div>
    </section>`;
  }
  const totalNulls = profile.reduce((sum, entry) => sum + (Number(entry.null_count) || 0), 0);
  const worst = profile.length
    ? [...profile].sort((a, b) => (Number(b.null_pct) || 0) - (Number(a.null_pct) || 0))[0]
    : null;
  const missingRequired = (detail.rule_config?.required_columns || []).filter(
    (col) => !(snapshot.columns || []).includes(col),
  );
  const stat = (value, label) => `<div class="quality-stat"><strong>${escapeHtml(value)}</strong><span>${escapeHtml(label)}</span></div>`;
  return `
    <section class="card quality-summary">
      <div class="card-head">
        <div>
          <h2>Data quality overview</h2>
          <p class="card-sub">Latest run profile${sampled ? " (from sampled rows)" : ""} — full schema, values, quality rules, and the SLA rule are on the Data Quality tab.</p>
        </div>
        <button type="button" class="btn ghost small" data-dataset-tab="quality">Open Data Quality →</button>
      </div>
      <div class="quality-stat-strip">
        ${stat(fmtNumber((snapshot.columns || []).length), "columns")}
        ${stat(fmtNumber(totalNulls), "null cells")}
        ${stat(worst ? `${worst.name} ${fmtPct(worst.null_pct)}` : "0%", "worst null column")}
        ${stat(fmtNumber(missingRequired.length), "missing required")}
        ${stat(statusLabel(snapshot.status), "latest run")}
      </div>
    </section>`;
}

function dataPreviewHTML(detail) {
  const live = state.live && state.live.dataset_id === detail.id ? state.live : null;
  const snapshot = live && live.latest;
  if (!snapshot || !(snapshot.rows || []).length) {
    return `
    <section class="card" id="dataPreviewPanel">
      <div class="card-head">
        <div>
          <h2>Data preview</h2>
          <p class="card-sub">The first 10 rows of your latest upload will preview here.</p>
        </div>
      </div>
      <div class="empty-inline tall">No data yet — upload a CSV, Parquet, or JSON file above and its first rows will preview here.</div>
    </section>`;
  }
  const cols = (snapshot.columns || []).slice(0, 8);
  const rows = (snapshot.rows || []).slice(0, 10);
  return `
    <section class="card" id="dataPreviewPanel">
      <div class="card-head">
        <div>
          <h2>Data preview</h2>
          <p class="card-sub">First 10 rows from the latest upload.</p>
        </div>
        ${statusBadge(snapshot.status)}
      </div>
      <div class="table-wrap run-data-wrap">
        <table class="data-table compact run-data-table">
          <thead><tr>${cols.map((column) => `<th>${escapeHtml(column)}</th>`).join("")}</tr></thead>
          <tbody>${rows.map((row) => `<tr>${cols.map((column) => `<td title="${escapeHtml(row[column] ?? "")}">${escapeHtml(row[column] ?? "")}</td>`).join("")}</tr>`).join("")}</tbody>
        </table>
      </div>
      <p class="live-table-note">Captured ${escapeHtml(fmtFullDateTime(snapshot.created_at))} · showing ${fmtNumber(rows.length)} of ${fmtNumber(snapshot.rows.length)} sampled row(s) · latest upload scanned ${fmtNumber(snapshot.total_rows)} row(s)${(snapshot.columns || []).length > cols.length ? ` · ${fmtNumber((snapshot.columns || []).length - cols.length)} more column(s) hidden` : ""}</p>
    </section>`;
}

function datasetOverviewHTML() {
  const detail = state.detail;
  const alerts = state.dsAlerts || [];
  const recentRuns = state.dsRecentRuns || [];
  const latest = detail.latest_run;
  const breachBanner = detail.breached ? `
    <div class="banner danger">
      ${iconSvg("alert", 18)}
      <div>
        <strong>${detail.is_sla_breached ? "Freshness SLA breached" : "Latest run was blocked"}</strong>
        <span>${detail.is_sla_breached
          ? `No ingestion has arrived within ${escapeHtml(fmtInterval(detail.sla_interval_minutes))}. Send data or pull from the source to recover.`
          : "The latest Balanced gate blocked the run. Review the three checks and quarantined rows below."}</span>
      </div>
    </div>` : "";
  return `
    ${breachBanner}
    <div class="kpi-grid six">
      <div class="kpi" data-kpi="total">
        <span class="kpi-label">Total runs</span>
        <span class="kpi-value">${fmtNumber(detail.run_count)}</span>
        <span class="kpi-sub">All sources combined</span>
      </div>
      <div class="kpi accent-teal" data-kpi="passed">
        <span class="kpi-label">Passed</span>
        <span class="kpi-value">${fmtNumber(detail.passed_runs)}</span>
        <span class="kpi-sub">Overall PASSED</span>
      </div>
      <div class="kpi ${detail.warned_runs ? "accent-warn" : ""}" data-kpi="warned">
        <span class="kpi-label">Warned</span>
        <span class="kpi-value">${fmtNumber(detail.warned_runs)}</span>
        <span class="kpi-sub">Soft failures within 2%</span>
      </div>
      <div class="kpi ${detail.blocked_runs ? "accent-danger" : ""}" data-kpi="blocked">
        <span class="kpi-label">Blocked</span>
        <span class="kpi-value">${fmtNumber(detail.blocked_runs)}</span>
        <span class="kpi-sub">Overall BLOCKED</span>
      </div>
      <div class="kpi" data-kpi="quarantine">
        <span class="kpi-label">In quarantine</span>
        <span class="kpi-value">${fmtNumber(detail.quarantine_count)}</span>
        <span class="kpi-sub">Rows captured for review</span>
      </div>
      <div class="kpi ${detail.open_alert_count ? "accent-warn" : ""}" data-kpi="alerts">
        <span class="kpi-label">Open alerts</span>
        <span class="kpi-value">${fmtNumber(detail.open_alert_count)}</span>
        <span class="kpi-sub">Unresolved for this dataset</span>
      </div>
    </div>

    ${sourcePanelHTML(detail)}

    ${detail.source_type === "upload" || (detail.latest_run && detail.latest_run.source_type === "upload") ? dataPreviewHTML(detail) : ""}

    ${detail.source_type === "api" ? streamPanelHTML(detail) : ""}
    ${detail.source_type === "api" ? liveTrackingHTML(detail) : ""}

    <section class="card">
      <div class="card-head">
        <div>
          <h2>Latest run — all three checks</h2>
          <p class="card-sub">${latest
            ? `${escapeHtml(fmtFullDateTime(latest.created_at))} · ${escapeHtml(sourceLabel(latest.source_type))} · ${fmtNumber(latest.total_rows)} rows · ${escapeHtml(fmtDuration(latest.execution_ms))}`
            : "No runs yet for this dataset."}</p>
        </div>
        ${latest ? `<button type="button" class="btn ghost small" data-open-run="${escapeHtml(latest.id)}">Full run details →</button>` : ""}
      </div>
      ${latest
        ? checkCardsHTML(latest.checks)
        : `<div class="empty-inline tall">No runs yet. ${detail.source_type === "upload" ? "Upload a file above" : detail.source_type === "api" ? "Use Start pull above" : "Send a trigger event above"} to see Strict, Balanced, and Baseline results.</div>`}
    </section>

    ${qualitySummaryHTML(detail)}

    <div class="overview-columns">
      <section class="card">
        <div class="card-head">
          <div>
            <h2>Recent runs</h2>
            <p class="card-sub">Latest ingestions for this dataset. Click a row for full check details.</p>
          </div>
          <button type="button" class="btn ghost small" data-dataset-tab="history">View all history →</button>
        </div>
        ${runsTableHTML(recentRuns, { showDataset: false, compact: true })}
      </section>

      <section class="card">
        <div class="card-head">
          <div>
            <h2>Open alerts</h2>
            <p class="card-sub">${alerts.length} unresolved for this dataset</p>
          </div>
        </div>
        <div class="alert-list">
          ${alerts.length
            ? alerts.map((alert) => alertItemHTML(alert, { showDataset: false })).join("")
            : `<div class="empty-inline">No open alerts for this dataset.</div>`}
        </div>
      </section>
    </div>`;
}

/* --------------------------------------------------- dataset-scoped actions */
function isStreaming(detail) {
  return !detail.source_config || detail.source_config.stream_enabled !== false;
}

function isFetchStopped(detail) {
  if (!detail || detail.source_type !== "api") return false;
  const sc = detail.source_config || {};
  return sc.stream_enabled === false;
}

function pullToggleHTML(detail) {
  const streaming = isStreaming(detail);
  const label = state.busy ? "Working…" : streaming ? "Stop pull" : "Start pull";
  const cls = streaming ? "btn danger small" : "btn primary small";
  return `<button type="button" class="${cls}" data-action="toggle-pull" ${state.busy ? "disabled" : ""}>${iconSvg(streaming ? "stop" : "play", 14)} ${label}</button>`;
}

async function togglePull() {
  if (!state.detail) {
    showToast("Dataset is still loading — try again in a moment.", "warning", 3000);
    return;
  }
  if (state.busy) {
    showToast("Another action is in progress — try again in a moment.", "warning", 3000);
    return;
  }
  const id = state.detail.id;
  const next = !isStreaming(state.detail);
  state.busy = true;
  state.pullError = "";
  renderDatasetView();
  try {
    const updated = await api(`/datasets/${id}`, {
      method: "PATCH",
      // Stop must stop EVERYTHING automatic: per-second streaming and the
      // legacy minute auto-pull alike. Start resumes streaming (the minute
      // timer stays off; streaming supersedes it in the scheduler).
      body: { source_config: { stream_enabled: next, auto_pull_enabled: false } },
    });
    if (state.detail && state.detail.id === id) state.detail = updated;
    state.busy = false;
    showToast(
      next
        ? "Pull started — streaming every second into the Last 15 min window."
        : "Pull stopped — all automatic pulling is off.",
      next ? "success" : "info",
      4000,
    );
    if (state.view === "dataset" && state.datasetId === id) {
      await loadDatasetView({ silent: true });
      loadSidebar();
    }
  } catch (_err) {
    state.busy = false;
    state.pullError = (_err && _err.message) || "Could not change pull state.";
    if (state.view === "dataset" && state.datasetId === id) renderDatasetView();
  } finally {
    state.busy = false;
  }
}

async function uploadFile(file, { trigger = false } = {}) {
  if (!file) return;
  if (!state.detail) {
    showToast("Dataset is still loading — try again in a moment.", "warning", 3000);
    return;
  }
  if (state.busy) {
    showToast("Another action is in progress — try again in a moment.", "warning", 3000);
    return;
  }
  const name = String(file.name || "").toLowerCase();
  const allowed = [".csv", ".parquet", ".json"];
  if (!allowed.some((ext) => name.endsWith(ext))) {
    const message = "Only .csv, .parquet, and .json files are supported — save Excel (.xlsx) files as .csv first.";
    state.uploadError = message;
    showToast(message, "error");
    if (state.view === "dataset" && state.datasetTab === "overview") renderDatasetView();
    return;
  }
  const id = state.detail.id;
  const token = state.detail.trigger_token;
  state.busy = true;
  state.uploading = true;
  state.uploadError = "";
  if (state.view === "dataset" && state.datasetId === id && state.datasetTab === "overview") {
    renderDatasetView();
  } else {
    setUploadButtonBusy(true);
  }
  const form = new FormData();
  form.append("file", file);
  try {
    const run = trigger
      ? await api(`/triggers/s3/${id}`, {
          method: "POST", formData: form, auth: false, headers: { "X-Trigger-Token": token || "" },
        })
      : await api(`/ingest/${id}`, { method: "POST", formData: form });
    cacheRuns([run]);
    state.uploading = false;
    state.uploadError = "";
    state.busy = false;
    showToast(
      `${trigger ? "S3 trigger" : "Upload"} run ${statusLabel(run.status).toLowerCase()} — ${fmtNumber(run.invalid_rows)} of ${fmtNumber(run.total_rows)} rows invalid, ${fmtNumber(run.quarantined_rows)} quarantined.`,
      run.status === "PASSED" ? "success" : "warning",
      6000,
    );
    if (state.view === "dataset" && state.datasetId === id) {
      await loadDatasetView({ silent: true });
      loadSidebar();
    }
  } catch (_err) {
    state.uploading = false;
    state.busy = false;
    state.uploadError = (_err && _err.message) || "Upload failed. Please try again.";
    if (state.view === "dataset" && state.datasetId === id) {
      if (state.datasetTab === "overview") renderDatasetView();
      else setUploadButtonBusy(false);
    }
  }
}

async function resolveAlert(alertId, button) {
  if (button) button.disabled = true;
  try {
    await api(`/alerts/${alertId}/resolve`, { method: "PATCH" });
    showToast("Alert resolved.", "success", 3000);
    if (state.view === "overview") {
      await loadOverviewView({ silent: true });
    } else if (state.view === "dataset" && state.datasetId) {
      await loadDatasetView({ silent: true });
      loadSidebar();
    }
  } catch (_err) {
    if (button) button.disabled = false;
  }
}
/* ------------------------------------------------------ dataset history tab */
function datasetHistoryHTML() {
  const h = state.datasetRuns;
  const body = h.items.length
    ? `${runsTableHTML(h.items, { showDataset: false })}
       <div class="load-more-row">
         ${h.items.length < h.total
           ? `<button type="button" class="btn ghost" data-load-more-ds-runs>Load more runs (${fmtNumber(h.items.length)} of ${fmtNumber(h.total)})</button>`
           : `<span class="muted small">All ${fmtNumber(h.total)} run${h.total === 1 ? "" : "s"} loaded.</span>`}
       </div>`
    : `<div class="empty-inline tall">${h.status
        ? `No ${statusLabel(h.status).toLowerCase()} runs for this dataset. <button type="button" class="link-btn" data-clear-ds-status>Clear filter</button>`
        : "No runs yet for this dataset. Send data from the Overview tab."}</div>`;
  return `
    <div class="filters-bar card">
      <label class="filter-field">
        <span>Status</span>
        <select id="dsHistoryStatus">
          <option value="">All statuses</option>
          ${STATUS_OPTIONS.map((s) => `<option value="${s}" ${h.status === s ? "selected" : ""}>${statusLabel(s)}</option>`).join("")}
        </select>
      </label>
      <div class="filters-summary">
        <span class="muted small">${fmtNumber(h.items.length)} of ${fmtNumber(h.total)} run${h.total === 1 ? "" : "s"}</span>
        ${h.status ? `<button type="button" class="btn ghost small" data-clear-ds-status>Clear filter</button>` : ""}
      </div>
    </div>
    <section class="card">
      <div class="card-head">
        <div>
          <h2>Run history</h2>
          <p class="card-sub">Every ingestion for ${escapeHtml(state.detail.name)} with Strict, Balanced, and Baseline results. Click a row for full details.</p>
        </div>
      </div>
      ${body}
    </section>`;
}

async function loadDatasetRuns({ reset = false, silent = false } = {}) {
  const id = state.datasetId;
  const h = state.datasetRuns;
  if (!id) return;
  if (reset) {
    h.items = [];
    h.total = 0;
  }
  const params = new URLSearchParams();
  params.set("limit", String(h.limit));
  params.set("offset", String(reset ? 0 : h.items.length));
  if (h.status) params.set("status", h.status);
  try {
    const page = await api(`/runs?dataset_id=${id}&${params.toString()}`, { silent });
    if (state.datasetId !== id) return;
    const items = (page && page.items) || [];
    cacheRuns(items);
    h.items = reset ? items : [...h.items, ...items];
    h.total = page ? page.total : h.items.length;
    renderDatasetView();
  } catch (err) {
    if (!(err instanceof ApiError)) throw err;
  }
}

/* ---------------------------------------------------------- inspector tab */
function inspectorHTML() {
  const insp = state.inspector;
  const runs = insp.runs || [];
  const hasSelectedInList = !insp.runId || runs.some((run) => run.id === insp.runId);
  const options = [
    `<option value="">All runs</option>`,
    ...(!hasSelectedInList && insp.runId
      ? [`<option value="${escapeHtml(insp.runId)}" selected>Selected run · ${escapeHtml(insp.runId.slice(0, 8))}</option>`]
      : []),
    ...runs.map((run) => `<option value="${escapeHtml(run.id)}" ${insp.runId === run.id ? "selected" : ""}>${escapeHtml(fmtDateTime(run.created_at))} · ${escapeHtml(statusLabel(run.status))} · ${escapeHtml(run.id.slice(0, 8))}</option>`),
  ];
  const rows = insp.items.map((row) => {
    const reasons = String(row.failure_reason || "").split(";").map((part) => part.trim()).filter(Boolean);
    const rawEntries = Object.entries(row.raw_data || {});
    return `
      <div class="quarantine-card ${row.replayed ? "replayed" : ""}">
        <div class="q-head">
          <div class="q-head-left">
            <span class="q-row-num">Row ${fmtNumber(row.row_number)}</span>
            ${row.run_status ? statusBadge(row.run_status) : ""}
            <span class="muted small">Run ${escapeHtml(fmtDateTime(row.run_created_at))} · <code>${escapeHtml(String(row.run_id).slice(0, 8))}</code></span>
            ${row.replayed ? `<span class="badge success">Replayed</span>` : `<span class="badge neutral">Pending</span>`}
          </div>
          <div class="q-head-actions">
            <button type="button" class="btn ghost tiny" data-open-run="${escapeHtml(row.run_id)}">Run details</button>
            <button type="button" class="btn ${row.replayed ? "ghost" : "primary"} tiny" data-replay-row="${escapeHtml(row.id)}" ${row.replayed ? "disabled" : ""}>${row.replayed ? "Replayed ✓" : "Replay"}</button>
          </div>
        </div>
        <div class="q-reason">
          <span class="mini-label">Failure reason</span>
          <span class="reason-tags">${reasons.map((reason) => `<span class="tag">${escapeHtml(reason)}</span>`).join("")}</span>
        </div>
        <div class="raw-grid">
          ${rawEntries.length
            ? rawEntries.map(([key, value]) => {
                const isNull = value === null || value === undefined || value === "";
                return `<div class="raw-cell"><span class="raw-key">${escapeHtml(key)}</span><span class="raw-val ${isNull ? "null" : ""}">${isNull ? "null" : escapeHtml(value)}</span></div>`;
              }).join("")
            : `<span class="muted small">No raw values captured for this row.</span>`}
        </div>
      </div>`;
  }).join("");

  const body = insp.items.length
    ? `<div class="quarantine-list">${rows}</div>
       <div class="load-more-row">
         ${insp.items.length < insp.total
           ? `<button type="button" class="btn ghost" data-load-more-quarantine>Load more rows (${fmtNumber(insp.items.length)} of ${fmtNumber(insp.total)})</button>`
           : `<span class="muted small">All ${fmtNumber(insp.total)} quarantined row${insp.total === 1 ? "" : "s"} loaded.</span>`}
       </div>`
    : `<div class="empty-inline tall">No quarantined rows${insp.runId ? " for this run" : ""}. Quarantined rows appear when a run is WARNED or BLOCKED and rows fail one or more rules.</div>`;

  return `
    <div class="filters-bar card">
      <label class="filter-field wide">
        <span>Run</span>
        <select id="inspectorRunFilter">${options.join("")}</select>
      </label>
      <div class="filters-summary">
        <span class="muted small">${fmtNumber(insp.total)} row${insp.total === 1 ? "" : "s"}${insp.runId ? " in selected run" : " total"}</span>
        ${insp.runId ? `<button type="button" class="btn ghost small" data-clear-inspector-run>All runs</button>` : ""}
        ${insp.total > 0 ? `<button type="button" class="btn ghost small" data-action="replay-all">Replay all pending</button>` : ""}
      </div>
    </div>
    <section class="card">
      <div class="card-head">
        <div>
          <h2>Quarantine inspector</h2>
          <p class="card-sub">Raw failing rows captured automatically from WARNED and BLOCKED runs — new failures appear here within a second. Replay marks rows as handled after you fix or re-send them; Replay all pending does the whole scope at once.</p>
        </div>
      </div>
      ${body}
    </section>`;
}

async function loadInspector({ reset = false, silent = false } = {}) {
  const id = state.datasetId;
  const insp = state.inspector;
  if (!id) return;
  if (reset) {
    insp.items = [];
    insp.total = 0;
  }
  const params = new URLSearchParams();
  params.set("limit", String(insp.limit));
  params.set("offset", String(reset ? 0 : insp.items.length));
  if (insp.runId) params.set("run_id", insp.runId);
  try {
    const page = await api(`/quarantine/${id}?${params.toString()}`, { silent });
    if (state.datasetId !== id) return;
    const items = (page && page.items) || [];
    insp.items = reset ? items : [...insp.items, ...items];
    insp.total = page ? page.total : insp.items.length;
    renderDatasetView();
  } catch (err) {
    if (!(err instanceof ApiError)) throw err;
  }
}

async function replayRow(rowId, button) {
  if (button) {
    button.disabled = true;
    button.textContent = "Replaying…";
  }
  try {
    const updated = await api(`/quarantine/${rowId}/replay`, { method: "POST" });
    const index = state.inspector.items.findIndex((row) => row.id === rowId);
    if (index >= 0) state.inspector.items[index] = updated;
    showToast("Row marked as replayed.", "success", 3000);
    renderDatasetView();
  } catch (_err) {
    if (button) {
      button.disabled = false;
      button.textContent = "Replay";
    }
  }
}

function confirmReplayAll() {
  const scopeText = state.inspector.runId ? "in the selected run" : "across all runs";
  openModal("Replay all pending rows?", `
    <div class="confirm-box">
      <p>Mark <strong>all pending quarantined rows ${scopeText}</strong> as replayed?</p>
      <p class="muted small">Use this after fixing the source data or re-sending corrected files. This only changes their handled status in the Inspector.</p>
      <div class="modal-actions">
        <button type="button" class="btn ghost" data-close-modal>Cancel</button>
        <button type="button" class="btn primary" data-replay-all-confirm>Replay all pending</button>
      </div>
    </div>`);
}

async function replayAllPending() {
  const id = state.datasetId;
  if (!id || state.busy) return;
  const runId = state.inspector.runId || "";
  try {
    const qs = runId ? `?run_id=${encodeURIComponent(runId)}` : "";
    const res = await api(`/quarantine/${id}/replay-all${qs}`, { method: "POST" });
    showToast(`${fmtNumber(res.replayed_count)} quarantined row(s) marked replayed.`, "success", 3000);
    state._inspectorFp = null;
    await loadInspector({ reset: true, silent: true });
    loadSidebar();
  } catch (_err) {
    // api() already toasted the error.
  }
}

async function pollInspector() {
  if (
    state.view !== "dataset" ||
    state.datasetTab !== "inspector" ||
    !state.detail ||
    !state.token ||
    state.busy ||
    document.hidden
  ) return;
  const id = state.datasetId;
  const insp = state.inspector;
  if (!id || insp.items.length > insp.limit) return;
  const params = new URLSearchParams();
  params.set("limit", String(insp.limit));
  params.set("offset", "0");
  if (insp.runId) params.set("run_id", insp.runId);
  const page = await api(`/quarantine/${id}?${params.toString()}`, { silent: true }).catch(() => null);
  if (!page || state.datasetId !== id || state.datasetTab !== "inspector") return;
  const fingerprint = JSON.stringify([page.total, (page.items || []).map((row) => [row.id, row.replayed])]);
  if (fingerprint === state._inspectorFp) return;
  state._inspectorFp = fingerprint;
  insp.items = page.items || [];
  insp.total = page.total;
  const scrollY = window.scrollY;
  renderDatasetView();
  window.scrollTo({ top: scrollY, left: 0, behavior: "instant" });
}

/* ----------------------------------------------------------- settings tab */
function settingsHTML() {
  const detail = state.detail;
  const sc = detail.source_config || {};
  const isApi = detail.source_type === "api";
  const isS3 = detail.source_type === "s3";
  const presets = [[15, "15 min"], [60, "1 hour"], [360, "6 hours"], [1440, "24 hours"]];
  const slaValue = Number(detail.sla_interval_minutes) || 60;
  let sourceSection = "";
  if (isApi) {
    sourceSection = `
      <div class="form-grid">
        <label class="field span-2">
          <span>Endpoint URL <em class="req">required</em></span>
          <input type="url" id="settingsEndpoint" value="${escapeHtml(sc.endpoint_url || "")}" autocomplete="off">
        </label>
        <label class="field">
          <span>Format</span>
          <select id="settingsFormat">
            ${FORMAT_OPTIONS.map(([val, label]) => `<option value="${val}" ${(sc.format || "auto") === val ? "selected" : ""}>${label}</option>`).join("")}
          </select>
          <small class="field-hint">JSON responses are converted to CSV automatically (arrays, wrapped arrays, nested keys flattened with dots).</small>
        </label>
        <label class="field">
          <span>Auth header <em class="soft">optional</em></span>
          <input type="text" id="settingsAuthHeader" value="${escapeHtml(sc.auth_header || "")}" placeholder="Authorization or X-API-Key" autocomplete="off">
        </label>
        <label class="field span-2">
          <span>Auth token ${sc.auth_configured ? `<em class="soft">stored</em>` : `<em class="soft">optional</em>`}</span>
          <input type="password" id="settingsAuthToken" value="" placeholder="${sc.auth_configured ? "Leave blank to keep the stored token" : "No token stored — enter one to add auth"}" autocomplete="new-password">
          <small class="field-hint">${sc.auth_configured
            ? "A token is stored server-side and never returned by the API. Leave blank to keep it, enter a new value to replace it, or check below to clear it."
            : "Tokens are stored server-side and masked in API responses."}</small>
        </label>
        ${sc.auth_configured ? `<label class="check-field span-2"><input type="checkbox" id="settingsClearToken"><span>Clear the stored token (removes authentication from pulls)</span></label>` : ""}
      </div>`;
  } else if (isS3) {
    sourceSection = `
      <div class="form-grid">
        <label class="field">
          <span>Bucket <em class="req">required</em></span>
          <input type="text" id="settingsBucket" value="${escapeHtml(sc.bucket || "")}" autocomplete="off">
        </label>
        <label class="field">
          <span>Region</span>
          <input type="text" id="settingsRegion" value="${escapeHtml(sc.region || "")}" placeholder="us-east-1" autocomplete="off">
        </label>
        <label class="field span-2">
          <span>Prefix</span>
          <input type="text" id="settingsPrefix" value="${escapeHtml(sc.prefix || "")}" placeholder="orders/incoming/" autocomplete="off">
        </label>
      </div>
      <div class="token-row">
        <span class="detail-label">X-Trigger-Token</span>
        <code class="token-value">${escapeHtml(detail.trigger_token || "—")}</code>
        <button type="button" class="btn ghost tiny" data-copy-snippet="s3-token">Copy token</button>
      </div>
      <div class="snippet-box">
        <div class="snippet-head">
          <span class="detail-label">Trigger from your pipeline</span>
          <button type="button" class="btn ghost tiny" data-copy-snippet="s3-curl">Copy curl</button>
        </div>
        <pre class="code-block">${escapeHtml(s3CurlSnippet(detail))}</pre>
      </div>`;
  } else {
    sourceSection = `
      <div class="callout">
        ${iconSvg("upload", 18)}
        <div>
          <strong>Manual upload</strong>
          <p>This dataset accepts CSV, Parquet, and JSON files from its Overview tab. JSON is converted to CSV automatically. The source type cannot be changed.</p>
        </div>
      </div>`;
  }
  return `
    <form id="settingsForm" novalidate>
      <section class="card">
        <div class="card-head">
          <div><h2>General</h2><p class="card-sub">${detail.source_type === "upload" ? "Name for this manual-upload dataset. Manual uploads have no freshness interval — you upload whenever data is ready." : "Name and freshness SLA for this dataset."}</p></div>
          ${sourceBadge(detail.source_type)}
        </div>
        <div class="form-grid">
          <label class="field">
            <span>Dataset name <em class="req">required</em></span>
            <input type="text" id="settingsName" value="${escapeHtml(detail.name)}" maxlength="120" autocomplete="off">
          </label>
          ${detail.source_type === "upload" ? "" : `
          <div class="field">
            <span>SLA interval</span>
            <div class="preset-row">
              ${presets.map(([val, label]) => `<button type="button" class="preset-chip ${slaValue === val ? "active" : ""}" data-settings-sla-preset="${val}">${label}</button>`).join("")}
              <input type="number" class="sla-input" id="settingsSla" value="${escapeHtml(String(detail.sla_interval_minutes))}" min="1" max="525600" step="1" aria-label="SLA interval in minutes">
              <span class="muted small">minutes</span>
            </div>
            <small class="field-hint">Source type (${escapeHtml(sourceLabel(detail.source_type))}) is fixed after creation.</small>
          </div>`}
        </div>
      </section>

      <section class="card">
        <div class="card-head">
          <div>
            <h2>Source configuration</h2>
            <p class="card-sub">${isApi ? "Where pulls fetch data from and how to authenticate." : isS3 ? "S3 location metadata and the token your pipeline sends." : "How files arrive for this dataset."}</p>
          </div>
        </div>
        ${sourceSection}
      </section>

      <section class="card">
        <div class="card-head">
          <div>
            <h2>Data retention</h2>
            <p class="card-sub">Control how long previous runs, live snapshots, quarantine rows, and alerts are kept. Deletions run after every ingestion and on each SLA heartbeat.</p>
          </div>
        </div>
        <div class="form-grid">
          <label class="check-field span-2">
            <input type="checkbox" id="settingsKeepLatest" ${sc.keep_latest_only ? "checked" : ""}>
            <span><strong>Keep only the latest pull / run</strong> — each new ingestion replaces previous runs, snapshots, quarantine rows, and alerts for this dataset.</span>
          </label>
          <label class="field">
            <span>Delete data older than <em class="soft">minutes</em></span>
            <input type="number" id="settingsRetention" value="${escapeHtml(String(Number(sc.retention_minutes) || 0))}" min="0" max="525600" step="1">
            <small class="field-hint">Runs, snapshots, quarantine rows, and alerts older than this many minutes are deleted automatically. Use <strong>0</strong> to keep everything forever.</small>
          </label>
        </div>
      </section>

      <section class="card">
        <div class="card-head">
          <div>
            <h2>Quality rules <span class="badge neutral">optional</span></h2>
            <p class="card-sub">Changes apply to the next run. Every run still evaluates Strict, Balanced, and Baseline checks.</p>
          </div>
        </div>
        <div class="generator-box">
          <div class="generator-head">
            <div><strong>Describe rules in plain English</strong><span class="muted small">Generates a contract you can review and edit below.</span></div>
          </div>
          <textarea id="settingsRulePrompt" rows="3" maxlength="2000" placeholder="e.g. Required columns id, email, age. Email must be valid and not null. Age between 0 and 120. id must be unique.">${escapeHtml(state.settingsRulePrompt || "")}</textarea>
          <div class="generator-actions">
            <button type="button" class="btn primary small" data-action="generate-rules" data-rule-scope="settings">Generate rules</button>
            <span id="ruleNote-settings" class="rule-note"></span>
          </div>
        </div>
        <div id="ruleBuilder-settings" class="rule-builder">${ruleBuilderInnerHTML("settings", state.settingsRules)}</div>
      </section>

      <p id="settingsMsg" class="msg ${state.settingsError ? "error" : ""}" role="alert">${escapeHtml(state.settingsError || "")}</p>
      <div class="settings-actions">
        <button type="button" class="btn ghost" data-action="reset-settings">Reset changes</button>
        <button type="submit" class="btn primary" id="settingsSaveBtn">Save changes</button>
      </div>
    </form>

    <section class="card danger-zone">
      <div class="card-head">
        <div>
          <h2>Danger zone</h2>
          <p class="card-sub">Deleting a dataset permanently removes its runs, quarantine rows, and alerts.</p>
        </div>
        <button type="button" class="btn danger" data-action="delete-dataset">${iconSvg("trash", 15)} Delete dataset</button>
      </div>
    </section>`;
}

function setSettingsError(message) {
  state.settingsError = message || "";
  const el = $("#settingsMsg");
  if (el) {
    el.textContent = state.settingsError;
    el.className = `msg ${state.settingsError ? "error" : ""}`;
  }
}

async function saveSettings(event) {
  event.preventDefault();
  if (state.busy || !state.detail) return;
  const detail = state.detail;
  const name = ($("#settingsName")?.value || "").trim();
  if (!name) { setSettingsError("Give the dataset a name."); return; }
  const slaEl = $("#settingsSla");
  const sla = slaEl ? Number(slaEl.value) : null;
  if (slaEl && (!Number.isInteger(sla) || sla < 1 || sla > 525600)) {
    setSettingsError("SLA interval must be a whole number of minutes between 1 and 525600.");
    return;
  }
  let ruleConfig;
  try {
    ruleConfig = draftToRuleConfig(state.settingsRules);
  } catch (err) {
    setSettingsError(err.message);
    return;
  }
  const retentionRaw = Number($("#settingsRetention")?.value);
  if (!Number.isInteger(retentionRaw) || retentionRaw < 0 || retentionRaw > 525600) {
    setSettingsError("Retention must be a whole number of minutes between 0 and 525600 (0 keeps data forever).");
    return;
  }
  const retention = {
    keep_latest_only: Boolean($("#settingsKeepLatest")?.checked),
    retention_minutes: retentionRaw,
  };
  const payload = { name, rule_config: ruleConfig };
  if (slaEl) payload.sla_interval_minutes = sla;
  if (detail.source_type === "api") {
    const endpoint = ($("#settingsEndpoint")?.value || "").trim();
    if (!endpoint || !/^https?:\/\/\S+$/i.test(endpoint)) {
      setSettingsError("Endpoint URL must be a valid http:// or https:// URL.");
      return;
    }
    const sourceConfig = {
      endpoint_url: endpoint,
      format: $("#settingsFormat")?.value || "auto",
      auth_header: ($("#settingsAuthHeader")?.value || "").trim() || null,
      ...retention,
    };
    const clear = Boolean($("#settingsClearToken")?.checked);
    const newToken = $("#settingsAuthToken")?.value || "";
    if (!clear && newToken && !sourceConfig.auth_header) {
      setSettingsError("Add an auth header name for the new token.");
      return;
    }
    if (clear) sourceConfig.auth_token = "";
    else if (newToken) sourceConfig.auth_token = newToken;
    payload.source_config = sourceConfig;
  } else if (detail.source_type === "s3") {
    const bucket = ($("#settingsBucket")?.value || "").trim();
    if (!bucket) { setSettingsError("Bucket is required for an S3 trigger dataset."); return; }
    payload.source_config = {
      bucket,
      prefix: ($("#settingsPrefix")?.value || "").trim(),
      region: ($("#settingsRegion")?.value || "").trim(),
      ...retention,
    };
  } else {
    payload.source_config = retention;
  }
  const button = $("#settingsSaveBtn");
  state.busy = true;
  setSettingsError("");
  if (button) { button.disabled = true; button.textContent = "Saving…"; }
  try {
    await api(`/datasets/${detail.id}`, { method: "PATCH", body: payload });
    state.busy = false;
    state.settingsFor = null;
    showToast("Settings saved.", "success", 3500);
    await loadDatasetView({ silent: true });
    loadSidebar();
  } catch (err) {
    state.busy = false;
    if (button) { button.disabled = false; button.textContent = "Save changes"; }
    setSettingsError(err.message);
  }
}

function resetSettings() {
  if (!state.detail) return;
  initSettingsDraft(state.detail);
  renderDatasetView();
  showToast("Changes reset.", "info", 2000);
}

function openRenameDatasetModal(datasetId) {
  const ds = (state.datasets || []).find((d) => d.id === datasetId)
    || (state.detail && state.detail.id === datasetId ? state.detail : null);
  if (!ds) return;
  openModal("Rename dataset", `
    <form id="sidebarRenameForm" data-dataset-id="${escapeHtml(ds.id)}">
      <label class="field">
        <span>Dataset name</span>
        <input type="text" id="sidebarRenameInput" maxlength="120" autocomplete="off" value="${escapeHtml(ds.name)}">
      </label>
      <p class="msg" id="sidebarRenameError" role="alert"></p>
      <div class="modal-actions">
        <button type="button" class="btn ghost" data-close-modal>Cancel</button>
        <button type="submit" class="btn primary" id="sidebarRenameSave">Rename</button>
      </div>
    </form>`);
  const input = $("#sidebarRenameInput");
  if (input) { input.focus(); input.select(); }
}

async function submitSidebarRename(form) {
  const datasetId = form.dataset.datasetId;
  const name = ($("#sidebarRenameInput")?.value || "").trim();
  const errorEl = $("#sidebarRenameError");
  const button = $("#sidebarRenameSave");
  const setError = (message) => {
    if (!errorEl) return;
    errorEl.textContent = message || "";
    errorEl.className = `msg ${message ? "error" : ""}`;
  };
  if (!name) { setError("Give the dataset a name."); return; }
  if (state.busy) return;
  state.busy = true;
  setError("");
  if (button) { button.disabled = true; button.textContent = "Renaming…"; }
  try {
    await api(`/datasets/${datasetId}`, { method: "PATCH", body: { name } });
    state.busy = false;
    closeModal();
    showToast("Dataset renamed.", "success", 3500);
    await loadSidebar();
    if (state.view === "dataset" && state.datasetId === datasetId) {
      await loadDatasetView({ silent: true });
    } else if (state.view === "overview") {
      await loadOverviewView({ silent: true });
    } else if (state.view === "history") {
      await loadHistoryView({ reset: true, silent: true });
    }
  } catch (err) {
    state.busy = false;
    if (button) { button.disabled = false; button.textContent = "Rename"; }
    setError((err && err.message) || "Rename failed. Please try again.");
  }
}

function confirmDeleteDataset() {
  if (state.detail) confirmDeleteDatasetById(state.detail.id);
}

function confirmDeleteDatasetById(datasetId) {
  const ds = (state.datasets || []).find((d) => d.id === datasetId)
    || (state.detail && state.detail.id === datasetId ? state.detail : null);
  if (!ds) return;
  const detailText = typeof ds.run_count === "number" && typeof ds.quarantine_count === "number"
    ? `This permanently removes <strong>${fmtNumber(ds.run_count)}</strong> run${ds.run_count === 1 ? "" : "s"}, <strong>${fmtNumber(ds.quarantine_count)}</strong> quarantine row${ds.quarantine_count === 1 ? "" : "s"}, and its alerts.`
    : "This permanently removes its runs, quarantine rows, and alerts.";
  openModal("Delete dataset", `
    <div class="confirm-box">
      <div class="confirm-icon danger">${iconSvg("trash", 24)}</div>
      <p>Delete <strong>${escapeHtml(ds.name)}</strong>? ${detailText}</p>
      <p class="muted small">This action cannot be undone.</p>
      <div class="modal-actions">
        <button type="button" class="btn ghost" data-close-modal>Cancel</button>
        <button type="button" class="btn danger" data-confirm-delete="${escapeHtml(ds.id)}">Delete dataset</button>
      </div>
    </div>`);
}

async function performDeleteDataset(datasetId, button) {
  if (state.busy) return;
  state.busy = true;
  if (button) { button.disabled = true; button.textContent = "Deleting…"; }
  try {
    await api(`/datasets/${datasetId}`, { method: "DELETE" });
    state.busy = false;
    closeModal();
    // Permanently drop this dataset's client-side state too (chat history,
    // cached runs, live snapshot/stream), not just the server rows.
    delete state.chats.byDataset[datasetId];
    if (state.live && state.live.dataset_id === datasetId) state.live = null;
    if (state.stream && state.stream.dataset_id === datasetId) state.stream = null;
    for (const [runId, run] of state.runCache) {
      if (run && run.dataset_id === datasetId) state.runCache.delete(runId);
    }
    const wasOpen = state.datasetId === datasetId;
    if (wasOpen) {
      state.detail = null;
      state.datasetId = null;
      resetDatasetState();
      showToast("Dataset deleted.", "success");
      go("#/overview");
    } else {
      showToast("Dataset deleted.", "success");
      if (state.view === "overview") loadOverviewView({ silent: true });
      else if (state.view === "history") loadHistoryView({ reset: true, silent: true });
    }
    loadSidebar();
  } catch (_err) {
    state.busy = false;
    if (button) { button.disabled = false; button.textContent = "Delete dataset"; }
  }
}
/* -------------------------------------------------------------- copilot chat */
function getChatMessages(scope) {
  if (scope === "global") return state.chats.global;
  if (!state.chats.byDataset[scope]) state.chats.byDataset[scope] = [];
  return state.chats.byDataset[scope];
}

function formatAnswer(text) {
  let html = escapeHtml(text || "");
  html = html.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
  html = html.replace(/\n/g, "<br>");
  return html;
}

function chatMessageHTML(msg, index, scope) {
  if (msg.role === "user") {
    return `<div class="msg user"><div class="msg-bubble">${escapeHtml(msg.text)}</div></div>`;
  }
  const tools = (msg.tools || []).map((tool) => (
    `<li><code>${escapeHtml(tool.name)}</code><span>${escapeHtml(tool.summary || "")}</span></li>`
  )).join("");
  const copyButton = msg.text
    ? `<div class="msg-actions"><button type="button" class="btn ghost tiny" data-copy-chat="${index}" data-chat-scope="${escapeHtml(scope || "global")}" title="Copy answer">Copy</button></div>`
    : "";
  return `
    <div class="msg assistant">
      <div class="msg-avatar" aria-hidden="true">✦</div>
      <div class="msg-body">
        <div class="msg-bubble">${formatAnswer(msg.text)}</div>
        ${tools ? `<details class="tool-details"><summary>${msg.tools.length} tool${msg.tools.length === 1 ? "" : "s"} used</summary><ul>${tools}</ul></details>` : ""}
        ${msg.source ? `<span class="msg-source">${msg.source === "llm" ? "LLM" : msg.source === "unavailable" ? "AI unavailable" : msg.source === "rules" ? "Rules engine" : escapeHtml(msg.source)}</span>` : ""}
        ${copyButton}
      </div>
    </div>`;
}

function chatSuggestions() {
  return [
    "Summarize this dataset's SLA status.",
    "Show schema, types, and null counts per column.",
    "Why did this dataset fail? Show failed runs and quarantine samples.",
    "Show quarantined rows and their root cause.",
    "What should I fix first?",
  ];
}

function chatShellHTML(scope) {
  return `<div class="chat-shell"><div id="chatPane" data-chat-scope="${escapeHtml(scope)}"></div></div>`;
}

function chatPaneHTML(scope) {
  const messages = getChatMessages(scope);
  const dataset = state.detail;
  const datasetName = dataset ? dataset.name : "this dataset";
  const aiNotConfigured = Boolean(state.byokStatus && !state.byokStatus.configured);
  const suggestionCards = chatSuggestions().map((text) => (
    `<button type="button" class="suggest-card" data-chat-suggest="${escapeHtml(text)}" data-chat-scope="${escapeHtml(scope)}">${escapeHtml(text)}</button>`
  )).join("");
  const intro = `<div class="chat-empty">
        <div class="chat-empty-icon">✦</div>
        <h3>How can I help with ${escapeHtml(datasetName)}?</h3>
        <p>Answers only use this dataset's SLA status, recent warned or blocked runs, schema, and quarantine samples, via your configured AI provider.${aiNotConfigured ? " Add your API key with AI settings (top right) to enable it." : ""}</p>
        <div class="chat-suggestion-grid">${suggestionCards}</div>
      </div>`;
  return `
    <div class="chat-scope-bar">
      <div class="chat-scope-title">
        <span class="brand-mark chat-brand-mark" aria-hidden="true">
          <svg viewBox="0 0 32 32" width="20" height="20" fill="none">
            <path d="M16 4l10 4.5V15c0 6.2-4.2 10.9-10 13.5C10.2 25.9 6 21.2 6 15V8.5L16 4z" stroke="currentColor" stroke-width="2"/>
            <path class="brand-pulse" d="M9.5 16.2h3.2l2.1-4.4 2.7 8.4 2.1-4h3" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </svg>
        </span>
        <strong id="chatAiName">${escapeHtml(aiDisplayName() || "DataGuard AI")}</strong>
      </div>
      <span class="byok-status-wrap">
        <span id="byokStatusPill">${byokPillHTML()}</span>
        <button type="button" class="btn ghost small" data-action="open-byok">AI settings</button>
      </span>
    </div>
    <div class="chat-messages" id="chatMessages" aria-live="polite">
      ${messages.length ? messages.map((msg, idx) => chatMessageHTML(msg, idx, scope)).join("") : intro}
      ${state.chatPending ? `<div class="msg assistant"><div class="msg-avatar" aria-hidden="true">✦</div><div class="msg-body"><div class="msg-bubble typing"><span></span><span></span><span></span></div></div></div>` : ""}
    </div>
    <form class="chat-form" id="chatForm" data-chat-scope="${escapeHtml(scope)}">
      <input id="chatInput" name="message" type="text" maxlength="4000" autocomplete="off" placeholder="${aiNotConfigured ? "Add an AI key in AI settings to enable Copilot…" : `Ask about ${escapeHtml(datasetName)}…`}" ${state.chatPending || aiNotConfigured ? "disabled" : ""}>
      <button type="submit" class="btn primary chat-send-btn" aria-label="Send message" title="Send message" ${state.chatPending || aiNotConfigured ? "disabled" : ""}>${state.chatPending ? "…" : "↑"}</button>
    </form>`;
}

function scrollChatToBottom() {
  const box = $("#chatMessages");
  if (box) box.scrollTop = box.scrollHeight;
}

function aiDisplayName(status = state.byokStatus) {
  if (!status || !status.configured) return "";
  const provider = (status.providers || state.byokProviders || []).find((p) => p.id === status.provider);
  const label = provider ? provider.label : status.provider;
  return [label, status.model].filter(Boolean).join(" · ");
}

function updateAiName() {
  const el = $("#chatAiName");
  if (el) el.textContent = aiDisplayName() || "DataGuard AI";
}

function byokPillHTML() {
  const status = state.byokStatus;
  if (!status || !status.configured) {
    return `<span class="badge neutral">AI not configured</span>`;
  }
  return `<span class="badge success" title="Connected AI"><span class="dot"></span>${escapeHtml(aiDisplayName(status))}</span>`;
}

function applyByokInputState() {
  const notConfigured = Boolean(state.byokStatus && !state.byokStatus.configured);
  const input = $("#chatInput");
  if (input) {
    input.disabled = notConfigured || state.chatPending;
    if (notConfigured) {
      input.placeholder = "Add an AI key in AI settings to enable Copilot…";
    } else {
      input.placeholder = `Ask about ${state.detail ? state.detail.name : "this dataset"}…`;
    }
  }
  const sendBtn = document.querySelector("#chatForm .btn.primary");
  if (sendBtn) sendBtn.disabled = notConfigured || state.chatPending;
}

async function refreshByokStatus() {
  try {
    const status = await api("/ai/byok", { silent: true });
    state.byokStatus = status;
    if (status.providers) state.byokProviders = status.providers;
    const pill = $("#byokStatusPill");
    if (pill) pill.innerHTML = byokPillHTML();
    updateAiName();
    applyByokInputState();
  } catch (_err) {
    // Keep the cached pill; Copilot stays unavailable until a key loads.
  }
}

function byokProviderChange(selectEl) {
  const spec = (state.byokProviders || []).find((p) => p.id === selectEl.value);
  if (!spec) return;
  const modelSel = $("#byokModel");
  if (modelSel) {
    modelSel.innerHTML = (spec.models || [])
      .map((m) => `<option value="${escapeHtml(m)}"${m === spec.default_model ? " selected" : ""}>${escapeHtml(m)}</option>`)
      .join("");
  }
  const baseInput = $("#byokBaseUrl");
  if (baseInput) baseInput.value = spec.base_url;
}

async function openByokModal() {
  let status = state.byokStatus;
  try {
    status = await api("/ai/byok", { silent: true });
    state.byokStatus = status;
    if (status.providers) state.byokProviders = status.providers;
  } catch (_err) {
    showToast("Could not load AI settings. Please try again.", "error");
    return;
  }
  const providers = status.providers || state.byokProviders || [];
  const current = providers.find((p) => p.id === status.provider) || providers[0] || null;
  const modelOptions = current ? [...(current.models || [])] : [];
  if (status.model && !modelOptions.includes(status.model)) modelOptions.unshift(status.model);
  const selectedModel = status.model && modelOptions.includes(status.model)
    ? status.model
    : (current ? current.default_model : "");
  const savedKeyNote = status.source === "byok" && status.key_last4
    ? ` <span class="muted small">(saved ••••${escapeHtml(status.key_last4)})</span>`
    : "";
  openModal("AI provider settings (BYOK)", `
    <div class="byok-form">
      <p class="muted small">Bring your own key: choose a provider, paste your API key, and Copilot + rule generation will use it. The key is encrypted on this server, scoped to your workspace, never returned by the API, and only sent to the provider you choose.</p>
      <div class="form-grid">
        <label class="field">
          <span>Provider</span>
          <select id="byokProvider" onchange="byokProviderChange(this)">
            ${providers.map((p) => `<option value="${escapeHtml(p.id)}"${p.id === status.provider ? " selected" : ""}>${escapeHtml(p.label)}</option>`).join("")}
          </select>
        </label>
        <label class="field">
          <span>Model</span>
          <select id="byokModel">${modelOptions.map((m) => `<option value="${escapeHtml(m)}"${m === selectedModel ? " selected" : ""}>${escapeHtml(m)}</option>`).join("")}</select>
        </label>
        <label class="field span-2">
          <span>API key ${savedKeyNote}</span>
          <input type="password" id="byokKey" autocomplete="off" placeholder="${status.source === "byok" ? "Leave blank to keep the saved key" : "Paste your API key"}">
        </label>
        <label class="field span-2">
          <span>Base URL</span>
          <input type="url" id="byokBaseUrl" value="${current ? escapeHtml(current.base_url) : ""}" readonly>
          <small class="field-hint">Set automatically from the selected provider — nothing to type.</small>
        </label>
      </div>
      <p id="byokTestResult" class="muted small" role="status"></p>
      <div class="modal-actions byok-actions">
        <button type="button" class="btn ghost" data-close-modal>Close</button>
        <span class="byok-actions-spacer"></span>
        <button type="button" class="btn ghost" data-action="byok-remove" ${status.source === "byok" ? "" : "disabled"}>Remove key</button>
        <button type="button" class="btn ghost" data-action="byok-test">Test connection</button>
        <button type="button" class="btn primary" data-action="byok-save">Save AI settings</button>
      </div>
    </div>`);
}

async function saveByok() {
  const provider = $("#byokProvider")?.value || "groq";
  const model = ($("#byokModel")?.value || "").trim();
  const key = $("#byokKey")?.value || "";
  const resultEl = $("#byokTestResult");
  const hasSavedKey = Boolean(state.byokStatus && state.byokStatus.source === "byok");
  if (!key.trim() && !hasSavedKey) {
    if (resultEl) {
      resultEl.textContent = "API key is required — paste your key from the provider to enable Copilot AI.";
      resultEl.className = "msg error";
    }
    return;
  }
  try {
    // Base URL is automatic: the server derives it from the chosen provider.
    const body = { provider, model: model || null };
    if (key.trim()) body.api_key = key.trim();
    const res = await api("/ai/byok", { method: "PUT", body, silent: true });
    state.byokStatus = res;
    if (res.providers) state.byokProviders = res.providers;
    closeModal();
    const pill = $("#byokStatusPill");
    if (pill) pill.innerHTML = byokPillHTML();
    updateAiName();
    applyByokInputState();
    if (res.configured) {
      const label = (res.providers || []).find((p) => p.id === res.provider)?.label || res.provider;
      showToast(`AI settings saved — using ${label} (${res.model}).`, "success", 4000);
    } else {
      showToast("Settings saved, but no API key yet — add a key to enable Copilot AI.", "warning", 5000);
    }
  } catch (err) {
    if (resultEl) {
      resultEl.textContent = (err && err.message) || "Could not save AI settings.";
      resultEl.className = "msg error";
    }
  }
}

async function testByok() {
  const resultEl = $("#byokTestResult");
  if (resultEl) {
    resultEl.textContent = "Testing connection…";
    resultEl.className = "muted small";
  }
  try {
    const res = await api("/ai/byok/test", { method: "POST", silent: true });
    if (resultEl) {
      resultEl.textContent = `${res.ok ? "Connected" : "Failed"} — ${res.provider} / ${res.model} (${res.latency_ms} ms): ${res.message}`;
      resultEl.className = res.ok ? "small ok" : "msg error";
    }
  } catch (err) {
    if (resultEl) {
      resultEl.textContent = (err && err.message) || "Connection test failed.";
      resultEl.className = "msg error";
    }
  }
}

async function removeByok() {
  try {
    const res = await api("/ai/byok", { method: "DELETE", silent: true });
    state.byokStatus = res;
    closeModal();
    const pill = $("#byokStatusPill");
    if (pill) pill.innerHTML = byokPillHTML();
    updateAiName();
    applyByokInputState();
    showToast(
      res.configured ? "Saved key removed — using the server key." : "Saved key removed — Copilot AI is disabled until a key is added.",
      "success",
      4000,
    );
  } catch (err) {
    showToast((err && err.message) || "Could not remove the saved key.", "error");
  }
}

function renderChatPane(scope) {
  const pane = $("#chatPane");
  if (!pane) return;
  pane.innerHTML = chatPaneHTML(scope);
  refreshByokStatus();
  scrollChatToBottom();
}

async function sendChat(scope, message) {
  const text = String(message || "").trim();
  if (!text || state.chatPending) return;
  if (state.byokStatus && !state.byokStatus.configured) {
    showToast("Add an AI key in AI settings to enable Copilot.", "warning", 4000);
    return;
  }
  const messages = getChatMessages(scope);
  messages.push({ role: "user", text });
  const aiName = aiDisplayName();
  state.chatPending = true;
  renderChatPane(scope);
  const input = $("#chatInput");
  if (input) input.focus();
  try {
    const body = scope === "global" ? { message: text } : { message: text, dataset_id: scope };
    const response = await api("/ai/chat", { method: "POST", body });
    messages.push({
      role: "assistant",
      text: response.answer || "",
      tools: response.tools_used || [],
      source: response.source === "llm" && aiName ? aiName : response.source || "",
    });
  } catch (err) {
    if (err instanceof ApiError && err.status === 401) return;
    messages.push({
      role: "assistant",
      text: "I couldn't complete that request. Check the notification for the error and try again.",
      tools: [],
      source: "error",
    });
  } finally {
    state.chatPending = false;
    const pane = $("#chatPane");
    if (pane && pane.dataset.chatScope === scope) {
      renderChatPane(scope);
      const inputEl = $("#chatInput");
      if (inputEl) inputEl.focus();
    } else if (pane && pane.dataset.chatScope) {
      // The user navigated to another chat while this request was in flight.
      renderChatPane(pane.dataset.chatScope);
    }
  }
}

/* ------------------------------------------------------------ event handlers */
function updatePresetActive(container, value) {
  if (!container) return;
  $$(".preset-chip", container).forEach((chip) => {
    const chipValue = Number(chip.dataset.slaPreset || chip.dataset.settingsSlaPreset);
    chip.classList.toggle("active", chipValue === value);
  });
}

async function busyLoadMore(button, task) {
  if (!button || button.disabled) return;
  const original = button.textContent;
  button.disabled = true;
  button.textContent = "Loading…";
  try {
    await task();
  } finally {
    if (button.isConnected) {
      button.disabled = false;
      button.textContent = original;
    }
  }
}

function handleDocumentClick(event) {
  const target = event.target;
  if (!(target instanceof Element)) return;
  // The hidden file inputs live inside the dropzones; their bubbled click
  // must not re-trigger the picker recursively (breaks the picker in some
  // browsers, notably Firefox).
  if (target.matches('input[type="file"]')) return;
  // Self-heal a stale picker guard: any real user click means a previous
  // picker (if any) is closed, so re-arming must work again.
  if (state.pickingFile) state.pickingFile = false;

  if (openDatasetMenuEl && !target.closest(".dataset-menu, [data-dataset-menu]")) {
    closeDatasetMenu();
  }
  if (openThemePickerEl && !target.closest("[data-theme-picker]")) {
    closeThemePicker();
  }
  if (chartMetricMenuOpen() && !target.closest("[data-chart-metric-picker]")) {
    closeChartMetricMenu();
  }

  const chartMetricToggle = target.closest("[data-chart-metric-toggle]");
  if (chartMetricToggle) {
    const picker = chartMetricToggle.closest("[data-chart-metric-picker]");
    if (openChartMetricMenuEl === picker) closeChartMetricMenu();
    else openChartMetricMenu(picker);
    return;
  }

  const chartMetricOption = target.closest("[data-chart-metric-option]");
  if (chartMetricOption) {
    chartMetricChange(chartMetricOption.dataset.chartMetricOption);
    return;
  }

  const themeToggle = target.closest("[data-theme-toggle]");
  if (themeToggle) {
    const picker = themeToggle.closest("[data-theme-picker]");
    if (openThemePickerEl === picker) closeThemePicker();
    else openThemePicker(picker);
    return;
  }

  const themeOption = target.closest("[data-theme-set]");
  if (themeOption) {
    applyTheme(themeOption.dataset.themeSet, true);
    closeThemePicker(true);
    return;
  }

  const closeEl = target.closest("[data-close-modal]");
  if (closeEl) {
    closeModal();
    return;
  }

  const navEl = target.closest("[data-nav]");
  if (navEl) {
    event.preventDefault();
    closeSidebar();
    const nav = navEl.dataset.nav;
    if (nav === "new") openNewDataset();
    else go(`#/${nav}`);
    return;
  }

  const quick = target.closest("[data-quick-add]");
  if (quick) {
    openNewDataset(quick.dataset.quickAdd);
    return;
  }

  const menuItem = target.closest("[data-menu-action]");
  if (menuItem) {
    const menuId = menuItem.dataset.menuId;
    closeDatasetMenu();
    if (menuItem.dataset.menuAction === "rename") openRenameDatasetModal(menuId);
    else if (menuItem.dataset.menuAction === "delete") confirmDeleteDatasetById(menuId);
    return;
  }

  const menuBtn = target.closest("[data-dataset-menu]");
  if (menuBtn) {
    const wasExpanded = menuBtn.getAttribute("aria-expanded") === "true" && openDatasetMenuEl;
    if (wasExpanded) closeDatasetMenu();
    else openDatasetMenu(menuBtn);
    return;
  }

  const openDataset = target.closest("[data-open-dataset]");
  if (openDataset) {
    closeSidebar();
    closeModal();
    go(`#/dataset/${openDataset.dataset.openDataset}/overview`);
    return;
  }

  const openRun = target.closest("[data-open-run]");
  if (openRun) {
    openRunModal(openRun.dataset.openRun);
    return;
  }

  const inspectorRun = target.closest("[data-open-inspector-run]");
  if (inspectorRun) {
    closeModal();
    state.pendingInspectorRun = inspectorRun.dataset.openInspectorRun;
    go(`#/dataset/${inspectorRun.dataset.datasetId}/inspector`);
    return;
  }

  const resolveBtn = target.closest("[data-resolve-alert]");
  if (resolveBtn) {
    resolveAlert(resolveBtn.dataset.resolveAlert, resolveBtn);
    return;
  }

  const dsTab = target.closest("[data-dataset-tab]");
  if (dsTab && state.view === "dataset" && state.datasetId) {
    const tab = dsTab.dataset.datasetTab;
    if (DATASET_TABS.includes(tab)) go(`#/dataset/${state.datasetId}/${tab}`);
    return;
  }

  const copyChatBtn = target.closest("[data-copy-chat]");
  if (copyChatBtn) {
    const list = getChatMessages(copyChatBtn.dataset.chatScope || "global");
    const msg = list[Number(copyChatBtn.dataset.copyChat)];
    if (msg) copyText(msg.text || "");
    return;
  }

  const copyBtn = target.closest("[data-copy-snippet]");
  if (copyBtn) {
    const kind = copyBtn.dataset.copySnippet;
    if (kind === "s3-token") copyText(state.detail?.trigger_token || "");
    else if (kind === "s3-curl") copyText(state.detail ? s3CurlSnippet(state.detail) : "");
    return;
  }

  const chatSuggest = target.closest("[data-chat-suggest]");
  if (chatSuggest) {
    sendChat(chatSuggest.dataset.chatScope, chatSuggest.dataset.chatSuggest);
    return;
  }

  const ruleBtn = target.closest("[data-rule-add], [data-rule-remove]");
  if (ruleBtn) {
    onRuleBuilderClick(ruleBtn);
    return;
  }

  const wizardSource = target.closest("[data-wizard-source]");
  if (wizardSource) {
    state.wizard.source = wizardSource.dataset.wizardSource;
    state.wizard.step = 2;
    state.wizard.error = "";
    renderWizard();
    const nameInput = $('[data-wizard-field="name"]');
    if (nameInput) nameInput.focus();
    return;
  }

  const wizardGoto = target.closest("[data-wizard-goto]");
  if (wizardGoto) {
    wizardGotoStep(Number(wizardGoto.dataset.wizardGoto));
    return;
  }

  if (target.closest("[data-wizard-back]")) { wizardBack(); return; }
  if (target.closest("[data-wizard-next]")) { wizardNext(); return; }
  if (target.closest("[data-wizard-create]")) { createDatasetFromWizard(); return; }

  const slaPreset = target.closest("[data-sla-preset]");
  if (slaPreset) {
    const value = Number(slaPreset.dataset.slaPreset);
    state.wizard.sla = value;
    const input = $('[data-wizard-field="sla"]');
    if (input) input.value = String(value);
    updatePresetActive(slaPreset.closest(".preset-row"), value);
    return;
  }

  const settingsPreset = target.closest("[data-settings-sla-preset]");
  if (settingsPreset) {
    const value = Number(settingsPreset.dataset.settingsSlaPreset);
    const input = $("#settingsSla");
    if (input) input.value = String(value);
    updatePresetActive(settingsPreset.closest(".preset-row"), value);
    return;
  }

  if (target.closest("[data-clear-history-filters]")) {
    state.history.datasetId = "";
    state.history.status = "";
    loadHistoryView({ reset: true });
    return;
  }
  const loadMoreRuns = target.closest("[data-load-more-runs]");
  if (loadMoreRuns) {
    busyLoadMore(loadMoreRuns, () => loadHistoryView({ reset: false }));
    return;
  }
  if (target.closest("[data-clear-ds-status]")) {
    state.datasetRuns.status = "";
    loadDatasetRuns({ reset: true });
    return;
  }
  const loadMoreDsRuns = target.closest("[data-load-more-ds-runs]");
  if (loadMoreDsRuns) {
    busyLoadMore(loadMoreDsRuns, () => loadDatasetRuns({ reset: false }));
    return;
  }
  const loadMoreQuarantine = target.closest("[data-load-more-quarantine]");
  if (loadMoreQuarantine) {
    busyLoadMore(loadMoreQuarantine, () => loadInspector({ reset: false }));
    return;
  }
  if (target.closest("[data-clear-inspector-run]")) {
    state.inspector.runId = "";
    loadInspector({ reset: true });
    return;
  }

  const replayBtn = target.closest("[data-replay-row]");
  if (replayBtn) {
    replayRow(replayBtn.dataset.replayRow, replayBtn);
    return;
  }

  const confirmReplayAllBtn = target.closest("[data-replay-all-confirm]");
  if (confirmReplayAllBtn) {
    closeModal();
    replayAllPending();
    return;
  }

  const confirmDelete = target.closest("[data-confirm-delete]");
  if (confirmDelete) {
    performDeleteDataset(confirmDelete.dataset.confirmDelete, confirmDelete);
    return;
  }

  const actionEl = target.closest("[data-action]");
  if (actionEl) {
    const action = actionEl.dataset.action;
    if (action === "pick-upload") {
      openUploadPicker();
    } else if (action === "pick-s3-test") {
      const input = $("#s3TestInput");
      if (input) armUploadPicker(input);
    } else if (action === "wizard-pick-file") {
      const input = $("#wizardUploadInput");
      if (input) armUploadPicker(input);
    } else if (action === "toggle-pull") {
      togglePull();
    } else if (action === "replay-all") {
      confirmReplayAll();
    } else if (action === "open-byok") {
      openByokModal();
    } else if (action === "byok-save") {
      saveByok();
    } else if (action === "byok-test") {
      testByok();
    } else if (action === "byok-remove") {
      removeByok();
    } else if (action === "scroll-source") {
      state.scrollToSource = true;
      if (state.view === "dataset" && state.datasetTab !== "overview") {
        go(`#/dataset/${state.datasetId}/overview`);
      } else {
        scrollToSourcePanel();
        state.scrollToSource = false;
      }
    } else if (action === "refresh-dataset") {
      refreshCurrentView(false);
    } else if (action === "generate-rules") {
      generateRulesFromPrompt(actionEl.dataset.ruleScope);
    } else if (action === "reset-settings") {
      resetSettings();
    } else if (action === "delete-dataset") {
      confirmDeleteDataset();
    }
    return;
  }

  const dropzone = target.closest("#dropzone");
  if (dropzone) {
    const input = $("#uploadInput");
    if (input) armUploadPicker(input);
    return;
  }
  const s3Dropzone = target.closest("#s3Dropzone");
  if (s3Dropzone) {
    const input = $("#s3TestInput");
    if (input) armUploadPicker(input);
  }
}

function handleDocumentInput(event) {
  const target = event.target;
  if (!(target instanceof HTMLElement)) return;
  if (target.matches("[data-wizard-field]")) {
    const field = target.dataset.wizardField;
    if (field === "sla") {
      state.wizard.sla = target.value;
      updatePresetActive(target.closest(".preset-row"), Number(target.value));
    } else if (target.type === "checkbox") {
      state.wizard[field] = target.checked;
    } else {
      state.wizard[field] = target.value;
    }
    return;
  }
  if (target.id === "rulePrompt") { state.wizard.rulePrompt = target.value; return; }
  if (target.id === "settingsRulePrompt") { state.settingsRulePrompt = target.value; return; }
  if (target.id === "settingsSla") {
    updatePresetActive(target.closest(".preset-row"), Number(target.value));
    return;
  }
  if (target.id === "settingsAuthToken" && target.value) {
    const clear = $("#settingsClearToken");
    if (clear) clear.checked = false;
  }
  if (target.matches("[data-rule-scope][data-rule-field]")) {
    onRuleFieldInput(target);
  }
}

function handleDocumentChange(event) {
  const target = event.target;
  if (!(target instanceof HTMLElement)) return;
  if (target.id === "historyDatasetFilter") {
    state.history.datasetId = target.value;
    loadHistoryView({ reset: true });
    return;
  }
  if (target.id === "historyStatusFilter") {
    state.history.status = target.value;
    loadHistoryView({ reset: true });
    return;
  }
  if (target.id === "dsHistoryStatus") {
    state.datasetRuns.status = target.value;
    loadDatasetRuns({ reset: true });
    return;
  }
  if (target.id === "inspectorRunFilter") {
    state.inspector.runId = target.value;
    loadInspector({ reset: true });
    return;
  }
  if (target.id === "wizardUploadInput") {
    state.pickingFile = false;
    const file = target.files && target.files[0];
    target.value = "";
    if (!file) return;
    const lowerName = String(file.name || "").toLowerCase();
    if (![".csv", ".parquet", ".json"].some((ext) => lowerName.endsWith(ext))) {
      setWizardError("Only .csv, .parquet, and .json files are supported — save Excel (.xlsx) files as .csv first.");
      return;
    }
    state.wizard.file = file;
    state.wizard.fileName = `${file.name} (${fmtNumber(file.size)} bytes)`;
    const nameEl = $("#wizardFileName");
    if (nameEl) nameEl.textContent = state.wizard.fileName;
    const btnLabel = $("#wizardFileLabel");
    if (btnLabel) btnLabel.textContent = "Change file";
    setWizardError("");
    loadWizardPreview(file, lowerName);
    return;
  }
  if (target.id === "uploadInput") {
    state.pickingFile = false;
    const file = target.files && target.files[0];
    target.value = "";
    if (file) uploadFile(file, { trigger: false });
    return;
  }
  if (target.id === "s3TestInput") {
    state.pickingFile = false;
    const file = target.files && target.files[0];
    target.value = "";
    if (file) uploadFile(file, { trigger: true });
    return;
  }
  if (target.id === "settingsClearToken" && target.checked) {
    const tokenInput = $("#settingsAuthToken");
    if (tokenInput) tokenInput.value = "";
    return;
  }
  if (target.matches('select[data-wizard-field="format"]')) {
    state.wizard.format = target.value;
  }
}

function handleDocumentSubmit(event) {
  const form = event.target;
  if (!(form instanceof HTMLFormElement)) return;
  if (form.id === "authForm") return;
  if (form.id === "chatForm") {
    event.preventDefault();
    const input = $("#chatInput");
    const value = input ? input.value : "";
    if (value.trim()) sendChat(form.dataset.chatScope || "global", value);
    return;
  }
  if (form.id === "settingsForm") {
    saveSettings(event);
    return;
  }
  if (form.id === "sidebarRenameForm") {
    event.preventDefault();
    submitSidebarRename(form);
  }
}

function handleDocumentKeydown(event) {
  if (event.key === "Escape") {
    if (openChartMetricMenuEl) closeChartMetricMenu(true);
    else if (openThemePickerEl) closeThemePicker(true);
    else if (openDatasetMenuEl) closeDatasetMenu();
    else if (state.modalOpen) closeModal();
    else if (state.sidebarOpen) closeSidebar();
    return;
  }
  const target = event.target;
  if (!(target instanceof HTMLElement)) return;
  const chartMetricToggle = target.closest("[data-chart-metric-toggle]");
  if (chartMetricToggle && (event.key === "ArrowDown" || event.key === "ArrowUp")) {
    event.preventDefault();
    openChartMetricMenu(chartMetricToggle.closest("[data-chart-metric-picker]"), true);
    return;
  }
  const chartMetricOption = target.closest("[data-chart-metric-option]");
  if (chartMetricOption && openChartMetricMenuEl) {
    const options = Array.from(openChartMetricMenuEl.querySelectorAll("[data-chart-metric-option]"));
    const index = options.indexOf(chartMetricOption);
    let next = -1;
    if (event.key === "ArrowDown") next = (index + 1) % options.length;
    else if (event.key === "ArrowUp") next = (index - 1 + options.length) % options.length;
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = options.length - 1;
    if (next >= 0) {
      event.preventDefault();
      options[next].focus({ preventScroll: true });
      return;
    }
  }
  if (target.matches("[data-theme-toggle]") && (event.key === "ArrowDown" || event.key === "ArrowUp")) {
    event.preventDefault();
    openThemePicker(target.closest("[data-theme-picker]"), true);
    return;
  }
  const themeOption = target.closest("[data-theme-set]");
  if (themeOption && openThemePickerEl) {
    const options = Array.from(openThemePickerEl.querySelectorAll("[data-theme-set]"));
    const index = options.indexOf(themeOption);
    let next = -1;
    if (event.key === "ArrowDown") next = (index + 1) % options.length;
    else if (event.key === "ArrowUp") next = (index - 1 + options.length) % options.length;
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = options.length - 1;
    if (next >= 0) {
      event.preventDefault();
      options[next].focus();
      return;
    }
  }
  if ((event.key === "Enter" || event.key === " ") && target.matches("#dropzone, #s3Dropzone")) {
    if (event.target !== target) return;
    event.preventDefault();
    if (target.id === "dropzone") {
      const input = $("#uploadInput");
      if (input) armUploadPicker(input);
    } else {
      const input = $("#s3TestInput");
      if (input) armUploadPicker(input);
    }
  }
}

function bindEvents() {
  $$(".auth-tab").forEach((tab) => {
    tab.addEventListener("click", () => setAuthMode(tab.dataset.authMode));
  });
  $("#authForm").addEventListener("submit", handleAuthSubmit);
  $("#demoLoginBtn").addEventListener("click", handleDemoLogin);
  $("#menuBtn").addEventListener("click", () => (state.sidebarOpen ? closeSidebar() : openSidebar()));
  const passwordToggle = $("#passwordToggle");
  if (passwordToggle) {
    passwordToggle.addEventListener("click", () => {
      const input = $("#authPassword");
      if (!input) return;
      const showing = input.type === "text";
      input.type = showing ? "password" : "text";
      passwordToggle.textContent = showing ? "Show" : "Hide";
      passwordToggle.title = showing ? "Show password" : "Hide password";
      passwordToggle.setAttribute("aria-pressed", String(!showing));
      input.focus();
    });
  }
  $("#sidebarClose").addEventListener("click", closeSidebar);
  $("#sidebarBackdrop").addEventListener("click", closeSidebar);
  $("#signOutBtn").addEventListener("click", signOut);
  $$("[data-theme-picker]").forEach((picker) => {
    picker.addEventListener("focusout", (event) => {
      if (openThemePickerEl !== picker) return;
      const next = event.relatedTarget;
      if (next instanceof Node && picker.contains(next)) return;
      closeThemePicker();
    });
  });
  window.addEventListener("storage", (event) => {
    if (event.key === THEME_KEY) applyTheme(normalizeTheme(event.newValue));
  });
  window.addEventListener("scroll", () => { closeDatasetMenu(); }, { capture: true });
  // Real user scroll gestures (see userScrollSeq / autoRefresh).
  window.addEventListener("wheel", () => { userScrollSeq += 1; }, { passive: true });
  window.addEventListener("touchmove", () => { userScrollSeq += 1; }, { passive: true });
  window.addEventListener("resize", () => { closeDatasetMenu(); closeThemePicker(); closeChartMetricMenu(); });

  document.addEventListener("click", handleDocumentClick);
  document.addEventListener("input", handleDocumentInput);
  document.addEventListener("change", handleDocumentChange);
  document.addEventListener("submit", handleDocumentSubmit);
  document.addEventListener("keydown", handleDocumentKeydown);
  document.addEventListener("focusin", (event) => {
    if (!chartMetricMenuOpen()) return;
    const target = event.target;
    if (!(target instanceof Node) || !openChartMetricMenuEl.contains(target)) closeChartMetricMenu();
  });
  window.addEventListener("hashchange", handleRoute);

  document.addEventListener("dragover", (event) => {
    const target = event.target;
    const dz = target instanceof Element ? target.closest("#dropzone, #s3Dropzone") : null;
    const hasFiles = event.dataTransfer && Array.from(event.dataTransfer.types || []).includes("Files");
    if (!dz && !(hasFiles && state.detail && state.view === "dataset")) return;
    event.preventDefault();
    if (dz) dz.classList.add("dragover");
  });
  document.addEventListener("dragleave", (event) => {
    const target = event.target;
    const dz = target instanceof Element ? target.closest("#dropzone, #s3Dropzone") : null;
    if (!dz) return;
    if (!event.relatedTarget || !dz.contains(event.relatedTarget)) dz.classList.remove("dragover");
  });
  document.addEventListener("drop", (event) => {
    const target = event.target;
    const dz = target instanceof Element ? target.closest("#dropzone, #s3Dropzone") : null;
    const file = event.dataTransfer && event.dataTransfer.files ? event.dataTransfer.files[0] : null;
    if (!file) return;
    if (dz) {
      event.preventDefault();
      dz.classList.remove("dragover");
      uploadFile(file, { trigger: dz.id === "s3Dropzone" });
      return;
    }
    // Dropping a file anywhere on a dataset page uploads it to that dataset.
    if (state.detail && state.view === "dataset") {
      event.preventDefault();
      uploadFile(file, { trigger: false });
    }
  });
}

function boot() {
  initTheme();
  setAuthMode("login");
  bindEvents();
  if (state.token && state.user) {
    enterApp();
  } else {
    clearSession();
    resetWorkspaceState();
    resetLocation();
    showAuthScreen();
  }
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", boot);
} else {
  boot();
}
