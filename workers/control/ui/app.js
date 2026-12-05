const byId = (id) => document.getElementById(id);
const appUrl = (path) => new URL(path.slice(1), import.meta.url);
const { catalogHash, jobsCatalogHash } = document.documentElement.dataset;
const catalogPaths = {
  es: catalogHash ? `/translations/es.${catalogHash}.json` : "/translations/es.json",
  "es-jobs": jobsCatalogHash ? `/translations/es-jobs.${jobsCatalogHash}.json` : "/translations/es-jobs.json",
};
const catalogs = new Map();
const translatedAttributes = ["aria-label", "placeholder", "title", "alt"];
const originalCopy = new WeakMap();
let messages = {};
let localeGeneration = 0;
let requestedCatalog = "en";
let appliedCatalog = "en";
let localization = Promise.resolve();

function t(message, values) {
  const translated = Object.hasOwn(messages, message) ? messages[message] : message;
  return values ? translated.replace(/\{(\w+)\}/g, (label, name) => values[name] ?? label) : translated;
}

function localize(root, capture = false) {
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT, {
    acceptNode(node) {
      return node.nodeName === "SCRIPT" || node.classList?.contains("identity")
        ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT;
    },
  });
  for (let node = walker.currentNode; node; node = walker.nextNode()) {
    if (node.nodeType === Node.TEXT_NODE) {
      if (capture && node.data.trim()) originalCopy.set(node, node.data.trim());
      const original = originalCopy.get(node);
      if (original) node.data = node.data.replace(/\S(?:[\s\S]*\S)?/, () => t(original));
    } else {
      if (capture) {
        const attributes = translatedAttributes.filter((name) => node.hasAttribute(name));
        if (attributes.length) originalCopy.set(node, attributes.map((name) => [name, node.getAttribute(name)]));
      }
      for (const [name, original] of originalCopy.get(node) || []) {
        if (node.hasAttribute(name)) node.setAttribute(name, t(original));
      }
    }
  }
  return root;
}

localize(document.body, true);

function loadCatalog(name) {
  if (name === "en") return Promise.resolve({});
  if (!catalogs.has(name)) {
    catalogs.set(name, fetch(appUrl(catalogPaths[name]))
      .then((response) => readJson(response, "Could not load the interface language."))
      .catch((error) => {
        catalogs.delete(name);
        throw error;
      }));
  }
  return catalogs.get(name);
}

function setLanguage(language, page) {
  const jobs = page === "queue" || page === "history";
  const name = language === "es" && jobs && !catalogs.has("es") ? "es-jobs" : language;
  if (requestedCatalog === name) return localization;
  requestedCatalog = name;
  const current = ++localeGeneration;
  localization = loadCatalog(name).then(catalog => {
    if (current !== localeGeneration) return;
    appliedCatalog = name;
    messages = catalog;
    document.documentElement.lang = language;
    localize(document.body);
    if (data) {
      const jobs = data;
      data = undefined;
      render(jobs, jobs.query);
    }
  }).catch(error => {
    if (current === localeGeneration) {
      requestedCatalog = appliedCatalog;
      notice(error, true);
    }
  });
  return localization;
}
const tabs = ["queue", "history", "search", "warnings", "benchmarks", "settings"];
const unlock = byId("unlock");
const add = byId("add");
const speed = byId("speed-form");
const providerSpeed = byId("provider-speed");
const editor = byId("job-editor");
const editForm = byId("job-edit-form");
const dashboard = byId("dashboard-preferences");
const localPreferencesKey = "dashboard-preferences";
let date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
let sharedPreferences;
let preferences;
let refreshTimer;
let fastTicks = 0;
// An idle dashboard (empty queue, no dialog) polls no faster than this, and never
// faster than the saved refresh interval.
const idleRefreshMs = 10_000;
let key = "";
let generation = 0;
let refreshTask;
let refreshPending = false;
let viewRevision = 0;
let searchTimer;
const pages = { queue: 0, history: 0 };
const selectedJobs = new Set();
const historyDetail = byId("job-history-detail");
const fileDialog = byId("job-files");
let fileJob;
let fileRequest = 0;
let fileUpdated = 0;
let fileWorking = false;
let detailRequest = 0;
let data;
let editing;
let benchmarksRefreshing = false;
let benchmarksUpdated = 0;
let revision;
let warningsRequest = 0;
let warningsUpdated = 0;
let pendingSettings;
let settingsPanel;

const referencePattern = /^(?:[\da-fA-F]{16}(?:-[A-Z]{3})?|[jr]-[\da-fA-F]{20})$/;
let referenceId = 0;
const copyTimers = new WeakMap();

function referenceControl(reference) {
  const control = cell("span");
  control.className = "error-reference";
  const code = cell("code", reference);
  code.id = `error-reference-${++referenceId}`;
  const button = cell("button", t("Copy reference"));
  button.type = "button";
  button.className = "neutral compact";
  button.dataset.action = "copy-reference";
  button.setAttribute("command", "--copy-reference");
  button.setAttribute("commandfor", code.id);
  const feedback = cell("span");
  feedback.setAttribute("role", "status");
  control.append(cell("span", t("Reference")), code, button, feedback);
  return control;
}

async function copyReference(button, code) {
  const feedback = button.nextElementSibling;
  const previous = feedback.textContent;
  let message;
  try {
    await navigator.clipboard.writeText(code.textContent);
    message = t("Copied");
  } catch {
    message = t("Copy failed");
  }
  feedback.textContent = message === previous ? `${message}\u00a0` : message;
  clearTimeout(copyTimers.get(button));
  copyTimers.set(button, setTimeout(() => { feedback.textContent = ""; }, 2000));
}

if ("CommandEvent" in window) {
  document.addEventListener("command", (event) => {
    if (event.command === "--copy-reference") copyReference(event.source, event.target);
  }, true);
} else {
  document.addEventListener("click", (event) => {
    const button = event.target.closest("button[command='--copy-reference']");
    const code = button && byId(button.getAttribute("commandfor"));
    if (code && !event.defaultPrevented) copyReference(button, code);
  });
}

function renderMessage(element, message, references = message?.references || []) {
  element.textContent = t(message instanceof Error ? message.message : message);
  for (const reference of new Set(references)) {
    if (referencePattern.test(reference || "")) element.append(referenceControl(reference));
  }
}

function notice(text, error = false, references) {
  const element = byId("notice");
  renderMessage(element, text, references);
  element.toggleAttribute("data-error", error);
}

async function readJson(response, fallback = "The request failed.") {
  let result;
  try {
    result = await response.json();
  } catch {
    // An edge error can return an HTML page instead of the API response.
  }
  if (!response.ok || !result || result.status === false || result.result === false) {
    const error = new Error(result?.error || result?.message || fallback);
    error.references = [response.headers.get("x-request-id"), result?.ref, response.headers.get("cf-ray")]
      .filter((reference) => referencePattern.test(reference || "")).slice(0, 1);
    throw error;
  }
  return result;
}

async function api(path, { method = "GET", body, headers: supplied, readHeaders } = {}) {
  const headers = new Headers(supplied);
  headers.set("X-API-Key", key);
  if (typeof body === "string") headers.set("Content-Type", "application/json");
  const response = await fetch(appUrl(path), { method, body, headers, cache: "no-store" });
  const result = await readJson(response);
  readHeaders?.(response.headers);
  return result;
}

async function getSettings() {
  const current = generation;
  return api("/api/settings", {
    readHeaders: (headers) => {
      if (current === generation) revision = headers.get("x-settings-revision");
    },
  });
}

function mode(params, options = {}) {
  return api(`/api?${new URLSearchParams(params)}`, options);
}

function activePage() {
  const hash = location.hash.slice(1);
  return tabs.includes(hash) ? hash : "queue";
}

async function showPage(focus = false) {
  const page = activePage();
  const unlocked = byId("locked").hidden;
  const combined = preferences?.combined && (page === "queue" || page === "history");
  for (const id of tabs) {
    byId(id).hidden = !unlocked || (id !== page && !(combined && (id === "queue" || id === "history")));
    const link = document.querySelector(`a[href="#${id}"]`);
    if (id === page) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (!unlocked) return;
  if (focus && location.hash !== "#main") byId(`${page}-heading`).focus();
  const current = generation;
  await setLanguage(preferences.language, page);
  if (current !== generation || page !== activePage()) return;
  if (page === "benchmarks") loadBenchmarks();
  if (page === "settings") openSettings();
  if (page === "warnings") loadWarnings();
}

async function openSettings() {
  const content = byId("settings-content");
  if (pendingSettings) {
    const current = generation;
    const loading = byId("settings-loading");
    try {
      if (!settingsPanel) {
        const { settingsHash } = document.documentElement.dataset;
        const { createSettingsPanel } = await import(`./settings.${settingsHash}.js`);
        if (current !== generation || byId("settings").hidden) return;
        settingsPanel ??= createSettingsPanel({
          api, applyConfig, applyDashboardPreferences, browserPreferences, byId, cell, formatSize,
          getSettings, indexerApi, localize, localPreferencesKey, mode, notice, number, refresh,
          renderMessage, submit, t,
          session: {
            get generation() { return generation; },
            set key(value) { key = value; },
            get date() { return date; },
            get revision() { return revision; },
            set revision(value) { revision = value; },
            get sharedPreferences() { return sharedPreferences; },
            set sharedPreferences(value) { sharedPreferences = value; },
          },
        });
      }
      if (!pendingSettings) return;
      settingsPanel.fill(pendingSettings);
      settingsPanel.syncDashboardPreferences();
      pendingSettings = undefined;
      content.hidden = false;
      loading.hidden = true;
    } catch {
      if (current === generation) {
        loading.textContent = "Could not load settings. Reload the page to try again.";
        localize(loading, true);
      }
      return;
    }
  }
  if (!content.hidden) await settingsPanel.load();
}

function lock() {
  generation += 1;
  key = "";
  clearTimeout(refreshTimer);
  data = undefined;
  revision = undefined;
  pendingSettings = undefined;
  settingsPanel?.reset();
  byId("settings-content").hidden = true;
  const loading = byId("settings-loading");
  loading.hidden = false;
  loading.textContent = "Loading…";
  localize(loading, true);
  warningsRequest += 1;
  warningsUpdated = 0;
  add.reset();
  speed.reset();
  byId("timed-pause-form").reset();
  byId("indexer-search").reset();
  byId("indexer-results").hidden = true;
  benchmarksUpdated = 0;
  byId("benchmark-result").textContent = "";
  byId("release-notice").hidden = true;
  byId("diagnostic-events").replaceChildren();
  providerSpeed.reset();
  providerSpeed.elements.endpoint.replaceChildren();
  clearTimeout(searchTimer);
  viewRevision += 1;
  selectedJobs.clear();
  for (const section of ["queue", "history"]) {
    pages[section] = 0;
    for (const control of byId(section).querySelectorAll(".history-filters input, .history-filters select, .job-tools select")) {
      if (control.multiple) control.selectedIndex = -1;
      else if (control instanceof HTMLSelectElement) control.selectedIndex = 0;
      else control.value = "";
    }
  }
  if (historyDetail.open) historyDetail.close();
  if (fileDialog.open) fileDialog.close();
  for (const id of ["warning-items", "warnings-status", "indexer-releases", "indexer-search-status", "indexer-job-category"]) {
    byId(id).replaceChildren();
  }
  if (editor.open) editor.close();
  toggleSource();
  byId("queue-rows").replaceChildren();
  byId("history-rows").replaceChildren();
  byId("locked").hidden = false;
  byId("lock").hidden = true;
  byId("navigation").hidden = true;
  showPage();
  notice("");
  byId("api-key").focus();
}

function submit(form, action) {
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const button = event.submitter || form.querySelector('button[type="submit"]');
    const current = generation;
    button.disabled = true;
    notice("");
    try {
      await action();
    } catch (error) {
      if (current === generation) notice(error, true);
    } finally {
      button.disabled = false;
    }
  });
}

function browserPreferences() {
  try {
    const saved = JSON.parse(localStorage.getItem(localPreferencesKey));
    if (saved && sharedPreferences) {
      const merged = { ...sharedPreferences };
      for (const [field, value] of Object.entries(sharedPreferences)) {
        const control = dashboard.elements[field];
        const stored = saved[field];
        if (typeof stored !== typeof value) continue;
        if (control instanceof HTMLSelectElement && ![...control.options].some((option) => option.value === stored)) continue;
        if (field === "refresh_seconds" && (!Number.isInteger(stored) || stored < 2 || stored > 120)) continue;
        merged[field] = stored;
      }
      return merged;
    }
  } catch {
    // The browser may block persistent site data.
  }
}

function applyDashboardPreferences() {
  const local = browserPreferences();
  preferences = local || sharedPreferences;
  const root = document.documentElement;
  const { theme, clock, date_style } = preferences;
  root.dataset.theme = theme;
  root.toggleAttribute("data-compact", preferences.compact);
  root.toggleAttribute("data-wide", preferences.wide);
  document.querySelector('meta[name="color-scheme"]').content = theme === "system" ? "light dark" : theme === "light" ? "light" : "dark";
  try {
    localStorage.setItem("dashboard-theme", theme);
  } catch {
    // The setting can still apply to this page.
  }
  date = new Intl.DateTimeFormat(preferences.language, {
    dateStyle: date_style, timeStyle: "short",
    hour12: clock === "locale" ? undefined : clock === "h12",
  });
  const localized = setLanguage(preferences.language, activePage());
  settingsPanel?.syncDashboardPreferences();
  schedulePoll();
  if (data) {
    const jobs = data;
    data = undefined;
    render(jobs, jobs.query);
    showPage();
  }
  return localized;
}

window.addEventListener("storage", (event) => {
  if (key && sharedPreferences && (event.key === localPreferencesKey || event.key === null)) applyDashboardPreferences();
});

document.addEventListener("keydown", (event) => {
  if (!key || !preferences?.shortcuts || event.defaultPrevented || event.isComposing || event.repeat ||
    !event.altKey || !event.shiftKey || event.ctrlKey || event.metaKey ||
    event.target.closest("input, textarea, select, [contenteditable], dialog")) return;
  const section = { KeyQ: "queue", KeyH: "history" }[event.code];
  if (section) {
    event.preventDefault();
    if (location.hash === `#${section}`) showPage(true);
    else location.hash = section;
  } else if (event.code === "KeyR") {
    event.preventDefault();
    refresh();
  }
});

submit(unlock, async () => {
  key = byId("api-key").value;
  try {
    const [jobs, config] = await Promise.all([api(jobsPath()), getSettings()]);
    await applyConfig(config);
    pendingSettings = config;
    render(jobs);
  } catch (error) {
    key = "";
    throw error;
  }
  unlock.reset();
  byId("locked").hidden = true;
  byId("navigation").hidden = false;
  byId("lock").hidden = false;
  showPage(true);
  const current = generation;
  try {
    const release = await api("/api/release");
    if (current === generation && release.update_available) {
      const banner = byId("release-notice");
      banner.textContent = `Release ${release.available} is available. Running ${release.current}.`;
      banner.hidden = false;
    }
  } catch {
    // Update information is optional and does not affect the dashboard.
  }
});

function cell(tag, text = "") {
  const element = document.createElement(tag);
  if (tag === "th") element.scope = "row";
  element.textContent = text;
  return element;
}

function jobButton(text, action, job) {
  const button = document.createElement("button");
  button.type = "button";
  button.className = "neutral compact";
  button.textContent = t(text);
  button.dataset.action = action;
  button.setAttribute("aria-label", `${t(text)} ${job.name}`);
  return button;
}

function retryIndexButton(job) {
  const button = jobButton("Download retry NZB", "retry-index", job);
  button.addEventListener("click", async () => {
    button.disabled = true;
    try {
      const response = await fetch(appUrl(`/api/jobs/retry-index/${encodeURIComponent(job.id)}`), {
        headers: { "X-API-Key": key }, cache: "no-store",
      });
      if (!response.ok) await readJson(response, "Could not export the retry NZB.");
      const url = URL.createObjectURL(await response.blob());
      const link = document.createElement("a");
      link.href = url;
      link.download = `${job.id}-retry.nzb`;
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (error) {
      notice(error, true);
    } finally {
      button.disabled = false;
    }
  });
  return button;
}

function jobAction(text, action, job, history) {
  const button = jobButton(text, action, job);
  button.addEventListener("click", async () => {
    if (!history && action === "delete" && preferences.confirm_queue && !confirm(t("Cancel {job}?", { job: job.name }))) return;
    if (history && action === "archive" && preferences.confirm_history && !confirm(t("Archive {job}?", { job: job.name }))) return;
    button.disabled = true;
    try {
      const target = ["retry", "cancel_pp"].includes(action) ? action : history ? "history" : "queue";
      await mode({ mode: target, name: action, value: job.id }, { method: "POST" });
      await refresh();
      if (!button.isConnected && document.activeElement === document.body) {
        byId(history ? "history-heading" : "queue-heading").focus();
      }
    } catch (error) {
      notice(error, true);
    } finally {
      button.disabled = false;
    }
  });
  return button;
}

function deleteHistoryButton(job, archived, files) {
  const button = jobButton(files ? "Delete history and files" : "Delete history", files ? "delete-output" : "delete-history", job);
  button.addEventListener("click", async () => {
    const message = files
      ? `Permanently delete the history and published files for ${job.name}?`
      : `Permanently remove ${job.name} from history?`;
    if (!confirm(message)) return;
    button.disabled = true;
    try {
      await mode({ mode: "history", name: "delete", value: job.id, archive: Number(archived), del_files: Number(files) },
        { method: "POST" });
      await refresh();
      if (!button.isConnected && document.activeElement === document.body) byId("history-heading").focus();
    } catch (error) {
      notice(error, true);
    } finally {
      button.disabled = false;
    }
  });
  return button;
}

const editActions = {
  name: { label: "Rename", mode: "queue", name: "rename" },
  priority: { label: "Set priority", mode: "queue", name: "priority" },
  category: { label: "Set category", mode: "change_cat" },
  processing: { label: "Set post-processing", mode: "change_opts" },
  password: { label: "Retry with password" },
  replacement: { label: "Retry with NZB" },
};

function editJob(field, job) {
  const button = jobButton(editActions[field].label, field, job);
  button.addEventListener("click", () => openJobEditor(field, job, [job.id]));
  return button;
}

function openJobEditor(field, job, ids) {
  const action = editActions[field];
  editing = { job, field, action, ids };
  const subject = ids.length === 1 ? job.name : `${ids.length} jobs`;
  byId("job-editor-heading").textContent = `${t(action.label)} · ${subject}`;
  byId("job-edit-notice").textContent = "";
  for (const name of Object.keys(editActions)) {
    const control = byId(`job-${name}`);
    const visible = name === field;
    byId(`job-${name}-field`).hidden = !visible;
    control.disabled = !visible;
    control.toggleAttribute("autofocus", visible);
  }
  const control = byId(`job-${field}`);
  if (field === "category") {
    const categories = [...byId("category").options].map((option) => option.value).filter((name) => name && name !== "*" && name !== "default");
    if (job.category && !categories.includes(job.category)) categories.push(job.category);
    control.replaceChildren(new Option("Default", "default"), ...categories.map((name) => new Option(name, name)));
    if (ids.length > 1) control.prepend(new Option("Select a category", ""));
    control.required = ids.length > 1;
  }
  if (field === "category") control.value = ids.length === 1 ? job.category || "default" : "";
  else if (field === "processing") control.value = job.post_processing;
  else if (["password", "replacement"].includes(field)) control.value = "";
  else control.value = job[field];
  editor.showModal();
  schedulePoll();
}

byId("close-editor").addEventListener("click", () => editor.close());
editor.addEventListener("close", () => {
  const edit = editing;
  editing = undefined;
  byId("job-password").value = "";
  byId("job-replacement").value = "";
  if (edit && key && document.activeElement === document.body) {
    const section = edit.job.state === "failed" ? "history" : "queue";
    const row = [...byId(`${section}-rows`).rows].find((row) => row.dataset.id === edit.job.id);
    (row?.querySelector(`[data-action="${edit.field}"]`) || byId(`${section}-heading`)).focus();
  }
});
editForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  const edit = editing;
  const { job, field, action, ids } = edit;
  const button = event.submitter;
  const value2 = byId(`job-${field}`).value;
  const params = { mode: action.mode, value: ids.join(","), value2 };
  if (action.name) params.name = action.name;
  button.disabled = true;
  byId("job-edit-notice").textContent = "";
  try {
    if (field === "password") {
      await api("/api/jobs/retry", { method: "POST", body: JSON.stringify({ id: job.id, password: value2 }) });
    } else if (field === "replacement") {
      const body = new FormData();
      body.set("nzbfile", byId("job-replacement").files[0]);
      await mode({ mode: "retry", value: job.id }, { method: "POST", body });
    } else {
      const result = await mode(params, { method: "POST" });
      if (field === "category" && result.nzo_ids.length !== ids.length) {
        notice(`Category updated for ${result.nzo_ids.length} of ${ids.length} jobs. Jobs already publishing keep their category.`, true, [result.ref]);
      }
    }
    if (editing === edit && editor.open) editor.close();
    await refresh();
  } catch (error) {
    if (editing === edit && editor.open) renderMessage(byId("job-edit-notice"), error);
  } finally {
    button.disabled = false;
  }
});

function extraColumns(history) {
  const priority = { "-2": "Paused", "-1": "Low", 0: "Normal", 1: "High", 2: "Force", 3: "Highest" };
  return [
    [history ? "history_size" : "queue_size", "Size", (job) => formatSize(job.bytes)],
    history ? ["history_category", "Category", (job) => job.category || "Default"] :
      ["queue_priority", "Priority", (job) => priority[job.priority] || "—"],
  ].filter(([field]) => preferences[field]);
}

function jobRow(job, history, paused, columns) {
  const row = document.createElement("tr");
  row.dataset.id = job.id;
  const title = cell("th", job.name);
  const category = cell("small", job.category);
  if (!history || !preferences.history_category) title.append(category);
  if (job.media_duplicate && job.phase !== "Possible media duplicate") {
    title.append(cell("small", "Possible media duplicate"));
  }
  if (!history) {
    const select = document.createElement("input");
    select.type = "checkbox";
    select.className = "job-select";
    select.dataset.action = "select";
    select.checked = selectedJobs.has(job.id);
    select.setAttribute("aria-label", `Select ${job.name}`);
    select.addEventListener("change", () => {
      if (select.checked) selectedJobs.add(job.id);
      else selectedJobs.delete(job.id);
      updateJobTools();
    });
    title.prepend(select);
  }
  const state = job.state === "active" && paused && !(job.priority === 2 && data.queue_active) ? "paused" : job.state;
  const status = cell("td", t(`${state[0].toUpperCase()}${state.slice(1)}`));
  status.className = "status";
  status.dataset.state = state;
  const detail = cell("td");
  const actions = cell("td");
  actions.className = "actions";
  if (history) {
    if (job.output || job.failure) title.append(cell("small", job.failure || job.output));
    if (job.failure_ref) title.append(referenceControl(job.failure_ref));
    if (job.finished) detail.textContent = date.format(job.finished * 1000);
    const audit = jobButton("Details", "details", job);
    audit.addEventListener("click", () => openHistory(job));
    actions.append(audit);
    const archived = Boolean(byId("history-archive").value);
    if (archived) {
      actions.append(jobAction("Restore", "restore", job, true));
    } else {
      if (job.state === "failed") actions.append(jobAction("Retry", "retry", job, true), editJob("password", job), editJob("replacement", job),
        retryIndexButton(job), jobAction("Mark completed", "mark_as_completed", job, true));
      actions.append(jobAction("Archive", "archive", job, true));
    }
    actions.append(deleteHistoryButton(job, archived, false));
    if (job.can_remove_output && data.can_delete_completed_output) {
      actions.append(deleteHistoryButton(job, archived, true));
    }
  } else {
    status.append(cell("small", t(job.phase)));
    const meter = document.createElement("progress");
    meter.max = 100;
    meter.value = Math.floor(job.done_bytes / Math.max(1, job.bytes) * 100);
    meter.setAttribute("aria-label", `${job.name} progress`);
    const progress = cell("div", `${meter.value}%`);
    progress.className = "progress";
    progress.prepend(meter);
    detail.append(progress);
    if (job.state !== "ingesting") {
      const files = jobButton("Files", "files", job);
      files.addEventListener("click", () => openFiles(job));
      actions.append(files);
    }
    if (["queued", "paused", "active"].includes(job.state) && !job.output_prefix && job.phase !== "Publishing") {
      actions.append(editJob("category", job));
    }
    if (["queued", "paused"].includes(job.state)) {
      actions.append(editJob("name", job));
      if (!job.running && !job.started) actions.append(editJob("processing", job));
      if (!job.running && byId("queue-sort").value === "manual" && job.queue_index != null) {
        for (const [label, step] of [["Move up", -1], ["Move down", 1]]) {
          const position = job.queue_index + step;
          if (position < data.queue_running || position >= data.queue_size) continue;
          const move = jobButton(label, label, job);
          move.dataset.action = step < 0 ? "up" : "down";
          move.addEventListener("click", () => runJobs(move, { mode: "queue", name: "switch", value: job.id, value2: position }));
          actions.append(move);
        }
      }
    }
    if (job.state === "ingesting") actions.append(jobAction("Cancel grab", "delete", job, false));
    if (["queued", "active", "paused"].includes(job.state)) {
      if (job.phase === "Waiting for archive password") {
        if (!job.running) actions.append(editJob("password", job));
      } else {
        if (!["Waiting for extension policy", "Possible media duplicate"].includes(job.phase)) {
          actions.append(editJob("priority", job));
        }
        const action = job.state === "paused" ? "resume" : "pause";
        if (job.phase !== "Waiting for extension policy" || !job.running) {
          actions.append(jobAction(action === "pause" ? "Pause" : "Resume", action, job, false));
        }
      }
      actions.append(jobAction("Cancel", "delete", job, false));
      // Early publication sets the output root before post-processing; final publication
      // fixes it while the job prepares output.
      if (job.running && job.post_processing > 0 && (!job.output_prefix || job.phase !== "Preparing output") && [
        "Waiting for post-processing", "Verifying and repairing", "Extracting archives", "Preparing output",
        "Withdrawing early output",
      ].includes(job.phase)) {
        actions.append(jobAction("Cancel post-processing", "cancel_pp", job, false));
      }
    }
  }
  for (const [element, label] of [[status, history ? "Result" : "State"],
    [detail, history ? "Finished" : "Progress"], ...columns.map(([, label, value]) => [cell("td", value(job)), label]),
    [actions, "Actions"]]) {
    element.setAttribute("role", "cell");
    const caption = cell("span", label);
    caption.className = "phone-label";
    caption.setAttribute("aria-hidden", "true");
    element.prepend(caption);
    row.append(element);
  }
  row.setAttribute("role", "row");
  title.setAttribute("role", "rowheader");
  row.prepend(title);
  return row;
}

function renderRows(id, jobs, history, paused) {
  const body = byId(id);
  const focus = document.activeElement;
  const focusedId = body.contains(focus) ? focus.closest("tr")?.dataset.id : null;
  const action = focusedId && focus.dataset.action;
  const columns = extraColumns(history);
  const heading = body.previousElementSibling.rows[0];
  for (const column of heading.querySelectorAll("[data-extra-column]")) column.remove();
  for (const [, label] of columns) {
    const column = cell("th", t(label));
    column.scope = "col";
    column.dataset.extraColumn = "";
    heading.insertBefore(column, heading.lastElementChild);
  }
  const rows = jobs.map((job) => jobRow(job, history, paused, columns));
  if (rows.length === 0) {
    const row = document.createElement("tr");
    const empty = cell("td", t(history ? "No matching finished downloads." : "The queue is empty."));
    empty.colSpan = 4 + columns.length;
    empty.className = "empty";
    row.append(empty);
    rows.push(row);
  }
  body.replaceChildren(...rows);
  if (action) {
    const row = rows.find((item) => item.dataset.id === focusedId);
    const button = row?.querySelector(`[data-action="${action}"]`) || row?.querySelector("button");
    (button || body.closest(".table-wrapper")).focus({ preventScroll: true });
  }
}

async function openHistory(job) {
  const current = ++detailRequest;
  byId("job-history-title").textContent = job.name;
  byId("job-history-summary").textContent = `${job.category} · ${formatSize(job.done_bytes)} transferred · Attempt ${job.attempt + 1}`;
  byId("job-history-status").textContent = t("Loading activity…");
  byId("job-history-events").replaceChildren();
  byId("job-history-files").replaceChildren();
  byId("job-history-files-status").textContent = t("Loading file activity…");
  const elapsed = job.started_at_ms && job.finished ? Math.max(0, Math.floor((job.finished * 1000 - job.started_at_ms) / 1000)) : null;
  const metrics = [
    ["Result", job.state === "completed" ? "Completed" : "Failed"],
    ["Queued", date.format(job.created * 1000)],
    ["Finished", job.finished ? date.format(job.finished * 1000) : "—"],
    ["Elapsed", elapsed === null ? "—" : `${Math.floor(elapsed / 60)}m ${elapsed % 60}s`],
    ...(job.output ? [["Output", job.output]] : []),
    ...(job.failed_output ? [["Failed output", "Retained for manual recovery"]] : []),
    ...(job.failure ? [["Failure", job.failure]] : []),
  ];
  byId("job-history-metrics").replaceChildren(...metrics.flatMap(([label, value]) => [cell("dt", label), cell("dd", value)]));
  if (job.failure_ref) byId("job-history-status").append(referenceControl(job.failure_ref));
  historyDetail.showModal();
  schedulePoll();
  mode({ mode: "get_files", nzo_id: job.id }).then(({ files }) => {
    if (current !== detailRequest || !historyDetail.open) return;
    byId("job-history-files-status").textContent = files.length ? "" : t("No recorded file activity.");
    byId("job-history-files").replaceChildren(...files.map((file) => fileLine(file, false, false)));
  }).catch((error) => {
    if (current === detailRequest && historyDetail.open) renderMessage(byId("job-history-files-status"), error);
  });
  try {
    const events = await api(`/api/audit/${job.id}`);
    if (current !== detailRequest || !historyDetail.open) return;
    renderMessage(byId("job-history-status"), events.length ? "" : "No activity recorded.", [job.failure_ref]);
    byId("job-history-events").replaceChildren(...events.map(({ at, phase, state }) =>
      cell("li", `${date.format(at * 1000)} · ${phase} (${state})`)));
  } catch (error) {
    if (current === detailRequest && historyDetail.open) {
      renderMessage(byId("job-history-status"), error, [job.failure_ref, ...(error.references || [])]);
    }
  }
}

function fileLine(file, editable, selected) {
  const row = cell("li");
  if (editable) {
    const label = cell("label", file.filename);
    const checkbox = document.createElement("input");
    checkbox.type = "checkbox";
    checkbox.value = file.nzf_id;
    checkbox.checked = selected;
    checkbox.className = "job-select";
    label.prepend(checkbox);
    row.append(label);
  } else {
    row.append(cell("span", file.filename));
  }
  row.append(cell("small", `${file.transfer_state} · ${formatSize(file.bytes_downloaded)} transferred · ${formatSize(file.bytes)} estimated`));
  return row;
}

function openFiles(job) {
  fileJob = job;
  byId("job-files-title").textContent = job.name;
  byId("job-files-status").textContent = t("Loading files…");
  byId("job-files-list").replaceChildren();
  byId("job-files-actions").hidden = true;
  fileDialog.showModal();
  schedulePoll();
  loadFiles();
}

async function loadFiles() {
  const current = ++fileRequest;
  const job = fileJob;
  fileUpdated = Date.now();
  const list = byId("job-files-list");
  try {
    const { files, editable } = await mode({ mode: "get_files", nzo_id: job.id });
    if (current !== fileRequest || !fileDialog.open) return;
    const selected = new Set([...list.querySelectorAll("input:checked")].map((checkbox) => checkbox.value));
    const focus = list.contains(document.activeElement) ? document.activeElement.value : null;
    list.replaceChildren(...files.map((file) => fileLine(file, editable, selected.has(file.nzf_id))));
    if (focus) ([...list.querySelectorAll("input")].find((item) => item.value === focus) ||
      fileDialog.querySelector('[method="dialog"] button')).focus({ preventScroll: true });
    byId("job-files-actions").hidden = !editable || files.length < 2;
    byId("job-files-status").textContent = files.length ? "" : t("No file list available yet.");
  } catch (error) {
    if (current === fileRequest && fileDialog.open) renderMessage(byId("job-files-status"), error);
  }
}

fileDialog.addEventListener("close", () => {
  fileRequest += 1;
  if (key && document.activeElement === document.body) byId("queue-heading").focus();
});
for (const [action, deleteFiles] of [["move", false], ["delete", true]]) {
  byId(`job-files-${action}`).addEventListener("click", async () => {
    if (fileWorking) return;
    const selected = [...byId("job-files-list").querySelectorAll("input:checked")].map((item) => item.value);
    if (selected.length === 0) {
      byId("job-files-status").textContent = t("Select files first.");
      return;
    }
    if (deleteFiles && !confirm(t("Exclude {count} files from this download?", { count: selected.length }))) return;
    const job = fileJob;
    fileRequest += 1;
    fileWorking = true;
    try {
      await mode({
        mode: deleteFiles ? "queue" : "move_nzf_bulk", name: deleteFiles ? "delete_nzf" : "",
        nzo_id: job.id, nzf_ids: selected.join(","), direction: byId("job-files-direction").value,
      }, { method: "POST" });
      if (fileDialog.open && fileJob === job) await loadFiles();
      await refresh();
    } catch (error) {
      if (fileDialog.open && fileJob === job) renderMessage(byId("job-files-status"), error);
    } finally {
      fileWorking = false;
    }
  });
}

function jobParams(section) {
  const control = (name) => byId(`${section}-${name}`);
  const limit = +control("limit").value;
  return {
    start: pages[section] * limit, limit,
    search: control("search").value.trim(),
    category: [...control("category").selectedOptions].map(({ value }) => value).join(","),
    status: control("state").value,
    ...(section === "queue"
      ? { priority: control("priority").value, sort: control("sort").value, direction: control("direction").value }
      : { archive: control("archive").value }),
  };
}

function jobsPath() {
  const params = new URLSearchParams();
  for (const section of ["queue", "history"]) {
    for (const [key, value] of Object.entries(jobParams(section))) params.set(`${section}_${key}`, value);
  }
  return `/api/jobs?${params}`;
}

function updateJobTools() {
  const queue = jobParams("queue");
  const history = jobParams("history");
  const loaded = data?.query === jobsPath();
  byId("queue-apply-sort").disabled = !loaded || queue.sort === "manual";
  for (const action of ["pause", "resume", "cancel", "category"]) {
    byId(`queue-${action}-selected`).disabled = !loaded || selectedJobs.size === 0 || selectedJobs.size > 40;
  }
  byId("queue-cancel-matching").disabled = !loaded || !data.queue_total;
  byId("history-retry-matching").disabled = !loaded || !!history.archive
    || history.status === "completed" || !data.history_total;
  for (const target of ["page", "matching"]) {
    byId(`history-archive-${target}`).disabled = !loaded || !!history.archive || !data.history.length;
  }
  for (const section of ["queue", "history"]) {
    const { start, limit } = jobParams(section);
    const total = data?.[`${section}_total`] || 0;
    const status = byId(`${section}-page`);
    const text = !loaded ? t("Loading…") : !total ? t("0 results") : t("{first}–{last} of {total}", {
      first: start + 1, last: Math.min(start + limit, total), total,
    });
    if (status.textContent !== text) status.textContent = text;
    byId(`${section}-prev`).disabled = !loaded || !start;
    byId(`${section}-next`).disabled = !loaded || start + limit >= total;
  }
}

function changeView(section, page, delay = 0) {
  pages[section] = page;
  viewRevision += 1;
  selectedJobs.clear();
  for (const checkbox of byId("queue-rows").querySelectorAll(".job-select")) checkbox.checked = false;
  updateJobTools();
  clearTimeout(searchTimer);
  searchTimer = setTimeout(refresh, delay);
}

async function runJobs(button, params) {
  button.disabled = true;
  try {
    await mode(params, { method: "POST" });
    selectedJobs.clear();
    for (const checkbox of byId("queue-rows").querySelectorAll(".job-select")) checkbox.checked = false;
    await refresh();
  } catch (error) {
    notice(error, true);
  } finally {
    updateJobTools();
    if (button.dataset.action === "up" || button.dataset.action === "down") button.disabled = false;
  }
}

for (const section of ["queue", "history"]) {
  for (const field of ["search", "category", "state", "limit", ...(section === "queue" ? ["priority", "sort", "direction"] : ["archive"])]) {
    byId(`${section}-${field}`).addEventListener(field === "search" ? "input" : "change",
      () => changeView(section, 0, field === "search" ? 250 : 0));
  }
  for (const [page, step] of [["prev", -1], ["next", 1]]) {
    byId(`${section}-${page}`).addEventListener("click", () => changeView(section, pages[section] + step));
  }
}
for (const [label, action] of [["pause", "pause"], ["resume", "resume"], ["cancel", "delete"]]) {
  byId(`queue-${label}-selected`).addEventListener("click", ({ currentTarget }) => {
    if (label === "cancel" && preferences.confirm_queue &&
      !confirm(t("Cancel {count} selected jobs?", { count: selectedJobs.size }))) return;
    runJobs(currentTarget, { mode: "queue", name: action, value: [...selectedJobs].join(",") });
  });
}
byId("queue-category-selected").addEventListener("click", () => {
  const ids = [...selectedJobs];
  const job = data?.queue.find(({ id }) => selectedJobs.has(id));
  if (job && ids.length <= 40) openJobEditor("category", job, ids);
});
async function purgeJobs(button, section, page) {
  const current = generation;
  button.disabled = true;
  try {
    const history = section === "history";
    const { nzo_ids } = page ? { nzo_ids: data[section].map(({ id }) => id) }
      : await api(`/api/jobs/selection?${new URLSearchParams({ ...jobParams(section), section })}`);
    if (!nzo_ids.length || current !== generation) return;
    const confirmation = history ? preferences.confirm_history : preferences.confirm_queue;
    if (confirmation && !confirm(t(history ? "Archive {count} downloads?" : "Cancel {count} jobs?",
      { count: nzo_ids.length }))) return;
    await api("/api/jobs/purge", { method: "POST", body: JSON.stringify({ history, nzo_ids }) });
    await refresh();
  } catch (error) {
    if (current === generation) notice(error, true);
  } finally {
    updateJobTools();
  }
}

byId("queue-cancel-matching").addEventListener("click", ({ currentTarget }) => purgeJobs(currentTarget, "queue", false));
byId("queue-apply-sort").addEventListener("click", async ({ currentTarget }) => {
  const { sort, direction } = jobParams("queue");
  await runJobs(currentTarget, { mode: "queue", name: "sort", sort, direction });
});
byId("history-retry-matching").addEventListener("click", ({ currentTarget }) => {
  runJobs(currentTarget, { ...jobParams("history"), mode: "retry_all" });
});
for (const target of ["page", "matching"]) {
  byId(`history-archive-${target}`).addEventListener("click", ({ currentTarget }) => purgeJobs(currentTarget, "history", target === "page"));
}

function render(jobs, query = jobsPath()) {
  const previous = data;
  data = { ...jobs, query };
  if (previous?.query !== query || previous?.effective_pause !== jobs.effective_pause || previous?.queue_active !== jobs.queue_active
    || JSON.stringify(previous?.queue) !== JSON.stringify(jobs.queue)) {
    const eligible = new Set(jobs.queue.map(({ id }) => id));
    for (const id of selectedJobs) if (!eligible.has(id)) selectedJobs.delete(id);
    renderRows("queue-rows", jobs.queue, false, jobs.effective_pause);
  }
  if (previous?.query !== query || JSON.stringify(previous?.history) !== JSON.stringify(jobs.history)) {
    renderRows("history-rows", jobs.history, true, false);
  }
  updateJobTools();
  byId("active-count").textContent = jobs.queue_active;
  byId("waiting-count").textContent = jobs.queue_size - jobs.queue_active;
  byId("complete-count").textContent = jobs.recent_completed;
  byId("queue-pause").textContent = t(jobs.paused ? "Resume queue" : "Pause queue");
  const { bandwidth } = jobs;
  const cap = bandwidth.bytes_per_second
    ? t("{speed} KiB/s limit", { speed: number(bandwidth.bytes_per_second / 1024) }) : t("Unlimited");
  const measured = jobs.queue_rate
    ? t("{size}/s · {time} remaining", { size: formatSize(jobs.queue_rate), time: jobs.queue_eta })
    : t("No active transfer");
  const schedule = { pause: "Schedule paused", throttle: "Schedule limiting speed", resume: "Schedule restored baseline" };
  byId("live-bandwidth").textContent = [bandwidth.paused ? t("Downloads paused by schedule") : cap,
    bandwidth.paused ? "" : t(schedule[bandwidth.schedule]),
    jobs.pause_until ? t("Manual pause until {time}", { time: date.format(jobs.pause_until * 1000) }) : "", measured].filter(Boolean).join(" · ");
  byId("access-status").textContent = t(jobs.access === "verified" ? "Verified" : "Local development bypass");
}

// A chained timeout instead of an interval: each poll is armed from the end of the previous
// one. An empty queue with no dialog open backs off to idleRefreshMs; anything else, and the
// poll after any user action, uses the saved refresh interval.
function pollDelay() {
  const base = preferences.refresh_seconds * 1000;
  const dialogOpen = historyDetail.open || fileDialog.open || editor.open;
  if (fastTicks > 0 || dialogOpen || data?.queue_size !== 0) return base;
  return Math.max(base, idleRefreshMs);
}

function schedulePoll() {
  clearTimeout(refreshTimer);
  if (!key || !preferences) return;
  refreshTimer = setTimeout(() => {
    if (fastTicks > 0) fastTicks -= 1;
    // A hidden tab stops polling; becoming visible refreshes and re-arms the timer.
    if (document.visibilityState === "visible") requestRefresh();
  }, pollDelay());
}

function quicken() {
  fastTicks = 1;
  schedulePoll();
}

function requestRefresh() {
  if (!key) return;
  refreshPending = true;
  refreshTask ??= refreshJobs().finally(() => { refreshTask = undefined; schedulePoll(); });
  return refreshTask;
}

function refresh() {
  fastTicks = 1;
  return requestRefresh();
}

async function refreshJobs() {
  while (key && refreshPending) {
    refreshPending = false;
    const current = generation;
    const view = viewRevision;
    const query = jobsPath();
    try {
      const jobs = await api(query);
      if (current !== generation || view !== viewRevision) continue;
      for (const section of ["queue", "history"]) {
        const { start, limit } = jobParams(section);
        if (start && start >= jobs[`${section}_total`]) {
          pages[section] = Math.max(0, Math.ceil(jobs[`${section}_total`] / limit) - 1);
          refreshPending = true;
        }
      }
      if (query !== jobsPath()) continue;
      render(jobs, query);
      if (fileDialog.open && !fileWorking && Date.now() - fileUpdated > 8_000) loadFiles();
      if (!byId("benchmarks").hidden && Date.now() - benchmarksUpdated > 30_000) loadBenchmarks();
      settingsPanel?.refreshPanel();
      if (!byId("warnings").hidden && Date.now() - warningsUpdated > 15_000) loadWarnings();
    } catch (error) {
      if (current === generation && view === viewRevision) notice(error, true);
    }
  }
}

byId("queue-pause").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  button.disabled = true;
  try {
    await mode({ mode: data.paused ? "resume" : "pause" }, { method: "POST" });
    await refresh();
  } catch (error) {
    notice(error, true);
  } finally {
    button.disabled = false;
  }
});

const timedPause = byId("timed-pause-form");
submit(timedPause, async () => {
  await mode({ mode: "config", name: "set_pause", value: timedPause.elements.minutes.value }, { method: "POST" });
  timedPause.reset();
  await refresh();
});

submit(speed, async () => {
  await mode({ mode: "speedlimit", value: speed.elements.value.value.trim() }, { method: "POST" });
  speed.reset();
  notice("Speed limit updated.");
  await refresh();
});

function toggleSource() {
  const remote = add.elements.source.value === "url";
  byId("file-field").hidden = remote;
  byId("nzb-file").disabled = remote;
  byId("url-field").hidden = !remote;
  byId("nzb-url").disabled = !remote;
  add.elements.nzbname.disabled = !remote && byId("nzb-file").files.length > 1;
}

add.addEventListener("change", toggleSource);
const fileField = byId("file-field");
fileField.addEventListener("dragover", (event) => {
  if (event.dataTransfer.types.includes("Files")) event.preventDefault();
});
fileField.addEventListener("drop", (event) => {
  if (!event.dataTransfer.files.length) return;
  event.preventDefault();
  byId("nzb-file").files = event.dataTransfer.files;
  toggleSource();
});

submit(add, async () => {
  const current = generation;
  const form = new FormData(add);
  const params = { cat: form.get("cat"), priority: form.get("priority"), pp: form.get("pp") };
  if (form.get("source") === "url") {
    await mode({ ...params, mode: "addurl" }, {
      method: "POST", body: JSON.stringify({ name: form.get("url"), password: form.get("password"), nzbname: form.get("nzbname") }),
    });
  } else {
    const files = form.getAll("name");
    const failed = new DataTransfer();
    const errors = [];
    const references = [];
    for (const file of files) {
      const body = new FormData();
      body.set("name", file);
      body.set("password", form.get("password"));
      if (files.length === 1) body.set("nzbname", form.get("nzbname"));
      try {
        const result = await mode({ ...params, mode: "addfile" }, { method: "POST", body });
        for (const failure of result.errors || []) {
          errors.push(`${failure.name} (${failure.error})`);
          references.push(failure.ref);
        }
      } catch (error) {
        failed.items.add(file);
        errors.push(`${file.name} (${error.message})`);
        references.push(...(error.references || []));
      }
      if (current !== generation) return;
    }
    if (errors.length) {
      byId("nzb-file").files = failed.files;
      if (files.length > 1) add.elements.nzbname.value = "";
      toggleSource();
      if (failed.files.length < files.length) await refresh();
      const error = new Error(`${files.length - failed.files.length} added. Could not add ${errors.join(", ")}.`);
      error.references = references;
      throw error;
    }
    notice("Submission added to the queue.");
  }
  if (current !== generation) return;
  add.reset();
  toggleSource();
  if (form.get("source") === "url") notice("URL grab queued.");
  await refresh();
});

function applyConfig(config) {
  sharedPreferences = { ...config.dashboard, language: config.interface_language };
  const localized = applyDashboardPreferences();
  providerSpeed.elements.endpoint.replaceChildren(...config.servers.map((server) =>
    new Option(server.display_name || `${server.host}:${server.port}`, JSON.stringify({
      host: server.host, port: server.port,
    })),
  ));
  providerSpeed.querySelector("button").disabled = !config.servers.length;
  const category = byId("category");
  const selected = category.value;
  category.replaceChildren(new Option("From index tags", ""), new Option("Default", "*"), ...config.categories.map((name) => new Option(name, name)));
  for (const section of ["queue", "history"]) {
    const filter = byId(`${section}-category`);
    const selected = new Set([...filter.selectedOptions].map(({ value }) => value));
    const names = [...new Set(["default", ...config.categories])];
    filter.replaceChildren(...names.map((name) => new Option(name === "default" ? "Default" : name, name, false, selected.has(name))));
  }
  if ([...category.options].some((option) => option.value === selected)) category.value = selected;
  const jobCategory = byId("indexer-job-category");
  const selectedJobCategory = jobCategory.value;
  jobCategory.replaceChildren(new Option("Default", ""), ...config.categories.map((name) => new Option(name, name)));
  if ([...jobCategory.options].some((option) => option.value === selectedJobCategory)) jobCategory.value = selectedJobCategory;
  indexerSearch.querySelector('button[type="submit"]').disabled = !config.enable_nzbsearch;
  return localized;
}

function formatSize(bytes) {
  if (bytes < 1024) return `${number(bytes)} B`;
  const units = ["KiB", "MiB", "GiB", "TiB", "PiB"];
  const order = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length);
  return `${number(bytes / 1024 ** order)} ${units[order - 1]}`;
}

function renderWarnings(alerts) {
  byId("warnings-status").textContent = alerts.length ? "" : t("No recent alerts match your settings.");
  byId("warning-items").replaceChildren(...alerts.map((alert) => {
    const item = cell("li");
    const summary = { failed: alert.failure || "Download failed", completed: "Download completed", warning: "Service warning" };
    item.className = "card";
    const dismiss = cell("button", "Dismiss");
    dismiss.type = "button";
    dismiss.className = "neutral compact";
    dismiss.setAttribute("aria-label", `Dismiss ${alert.name}`);
    dismiss.addEventListener("click", async () => {
      dismiss.disabled = true;
      try {
        await api("/api/warnings", { method: "DELETE", body: JSON.stringify({ id: alert.dismiss_id }) });
        await loadWarnings();
      } catch (error) {
        renderMessage(byId("warnings-status"), error);
        dismiss.disabled = false;
      }
    });
    item.append(cell("strong", alert.name), cell("p", summary[alert.state]),
      cell("small", `${alert.category} · ${date.format(alert.finished * 1000)}`), dismiss);
    if (alert.failure_ref) item.append(referenceControl(alert.failure_ref));
    return item;
  }));
}

async function loadWarnings() {
  const request = ++warningsRequest;
  warningsUpdated = Date.now();
  const open = () => request === warningsRequest && !byId("warnings").hidden;
  try {
    const { alerts } = await api("/api/warnings");
    if (open()) renderWarnings(alerts);
  } catch (error) {
    if (open()) renderMessage(byId("warnings-status"), error);
  }
}

function indexerApi(action, body) {
  return api(`/api/indexers/${action}`, { method: "POST", body: JSON.stringify(body) });
}

const indexerSearch = byId("indexer-search");
submit(indexerSearch, async () => {
  const current = generation;
  const query = indexerSearch.elements.query.value.trim();
  const selected = indexerSearch.elements.category.value;
  const search = { query, category: selected ? Number(selected) : null };
  const status = byId("indexer-search-status");
  const list = byId("indexer-releases");
  list.replaceChildren();
  byId("indexer-results").hidden = false;
  status.textContent = t("Searching…");
  try {
    const { releases, unavailable } = await indexerApi("search", search);
    if (current !== generation) return;
    const summary = releases.length === 1 ? "1 release found." : `${releases.length} releases found.`;
    status.textContent = [summary, unavailable.length ? `Unavailable: ${unavailable.join(", ")}.` : ""].join(" ").trim();
    list.append(...releases.map(({ id, indexer, title, bytes }) => {
      const row = cell("li");
      const button = cell("button", "Add to queue");
      button.type = "button";
      button.className = "neutral compact";
      button.setAttribute("aria-label", `Add ${title} to queue`);
      button.addEventListener("click", async () => {
        button.disabled = true;
        try {
          const job_category = byId("indexer-job-category").value;
          await indexerApi("grab", { ...search, id, indexer, job_category });
          if (current !== generation) return;
          button.textContent = t("Queued");
          button.removeAttribute("aria-label");
          notice(`Added ${title} to the queue.`);
          await refresh();
        } catch (error) {
          button.disabled = false;
          if (current === generation) notice(error, true);
        }
      });
      const details = bytes === null ? indexer : `${indexer} · ${formatSize(bytes)}`;
      row.append(cell("strong", title), cell("small", details), button);
      return row;
    }));
  } catch (error) {
    if (current === generation) renderMessage(status, error);
  }
});

const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
const dollars = new Intl.NumberFormat(undefined, { style: "currency", currency: "USD", maximumSignificantDigits: 3 });
const number = (value) => decimal.format(value);

function metric(id, value, unit = "") {
  byId(id).textContent = value == null ? "—" : `${number(value)}${unit}`;
}

async function loadBenchmarks(force = false) {
  if (!key || benchmarksRefreshing || (!force && Date.now() - benchmarksUpdated < 30_000)) return;
  const current = generation;
  const refreshButton = byId("refresh-benchmarks");
  benchmarksRefreshing = true;
  refreshButton.disabled = true;
  benchmarksUpdated = Date.now();
  try {
    const report = await api("/api/benchmarks");
    if (current !== generation) return;
    const { usage, downloads } = report;
    byId("benchmark-window").textContent = `24 hours ending ${date.format(report.window.end_ms)}`;
    metric("benchmark-throughput", report.live_throughput_mb_s, " MB/s");
    metric("worker-cpu", usage.workers?.milliseconds, " ms");
    metric("do-operations", usage.durable_objects?.operations);
    metric("do-duration", usage.durable_objects?.milliseconds, " ms");
    metric("r2-class-a", report.r2_ops_per_gb?.class_a);
    metric("r2-class-b", report.r2_ops_per_gb?.class_b);
    metric("decoded-volume", downloads.decoded_bytes / 1_000_000_000, " GB");
    byId("benchmark-cost").textContent = report.estimated_usd_per_gb == null ? "—" : dollars.format(report.estimated_usd_per_gb);
    const details = [`${downloads.completed_jobs} completed · ${downloads.failed_jobs} failed`];
    if (!usage.configured) details.push("Cloudflare usage analytics are unconfigured.");
    else if (!usage.workers || !usage.durable_objects || !usage.r2) details.push("Some Cloudflare usage metrics are unavailable.");
    if (downloads.measured_jobs !== downloads.completed_jobs) details.push("Some completed jobs have no decoded-byte measurement.");
    if (usage.r2?.unclassified_ops) details.push("R2 reported operations with an unknown pricing class.");
    if (report.estimated_usd_per_gb != null) details.push("Compute and operation estimate at standard rates.");
    byId("benchmark-status").textContent = details.join(" ");
  } catch (error) {
    if (current === generation) renderMessage(byId("benchmark-status"), error);
  } finally {
    benchmarksRefreshing = false;
    refreshButton.disabled = false;
  }
}

byId("refresh-benchmarks").addEventListener("click", () => loadBenchmarks(true));
byId("run-benchmark").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  const output = byId("benchmark-result");
  const current = generation;
  button.disabled = true;
  output.textContent = t("Running benchmark…");
  try {
    const result = await api("/api/benchmarks/run", { method: "POST" });
    if (current !== generation) return;
    const throughput = result.throughput_mb_s == null ? "" : ` · ${number(result.throughput_mb_s)} MB/s`;
    const egress = result.network_selftest;
    const network = egress ? (egress.status ? ` · Worker public IP ${egress.address}` : " · Network self-test failed") : "";
    renderMessage(output, `Verified ${result.decoded_bytes / 1024 ** 2} MiB in ${number(result.elapsed_ms)} ms${throughput} · R2 operations ${dollars.format(result.r2_usd_per_gb)}/GB${network}`, [result.ref]);
  } catch (error) {
    if (current === generation) renderMessage(output, error);
  } finally {
    button.disabled = false;
  }
});

submit(providerSpeed, async () => {
  const current = generation;
  const endpoint = JSON.parse(providerSpeed.elements.endpoint.value);
  const { transfer } = await api("/api/servers/control", {
    method: "POST",
    body: JSON.stringify({ ...endpoint, action: "test", message_id: providerSpeed.elements.article.value.trim() }),
  });
  if (current !== generation) return;
  const rate = transfer.mb_s == null ? "" : ` · ${number(transfer.mb_s)} MB/s`;
  notice(`Read ${number(transfer.bytes)} bytes in ${transfer.elapsed_ms} ms${rate}.`);
});

for (const id of ["load-diagnostics", "export-diagnostics"]) {
  byId(id).addEventListener("click", async (event) => {
    const current = generation;
    const button = event.currentTarget;
    const download = id === "export-diagnostics";
    button.disabled = true;
    try {
      const result = await api(download ? "/api/diagnostics/export" : "/api/diagnostics");
      if (current !== generation) return;
      if (download) {
        saveJson(result, "service-diagnostics.json");
        notice("Diagnostic export downloaded.");
      } else {
        byId("diagnostic-events").replaceChildren(...result.events.map((entry) =>
          cell("li", `${date.format(entry.minute * 60_000)} · ${entry.event.replaceAll("_", " ")} · HTTP ${entry.status} · ${entry.hits} requests · up to ${entry.elapsed_ms} ms`),
        ));
        notice(result.events.length ? `${result.events.length} recent diagnostic entries.` : "No recent diagnostic events.");
      }
    } catch (error) {
      if (current === generation) notice(error, true);
    } finally {
      button.disabled = false;
    }
  });
}

function saveJson(value, filename) {
  const url = URL.createObjectURL(new Blob([JSON.stringify(value, null, 2)], { type: "application/json" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

byId("lock").addEventListener("click", lock);
window.addEventListener("hashchange", () => showPage(true));
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "visible") refresh();
});
// Settings forms, dialog actions and row buttons all mutate; return to the saved cadence for
// the next poll whichever of them fired, including ones that do not refresh by themselves.
document.addEventListener("submit", quicken, true);
document.addEventListener("click", ({ target }) => {
  if (target instanceof Element && target.closest("button, input[type=submit], input[type=button]")) quicken();
}, true);
