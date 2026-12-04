const byId = (id) => document.getElementById(id);
const appUrl = (path) => new URL(path.slice(1), import.meta.url);
const catalogHash = document.documentElement.dataset.catalogHash;
const spanishCatalogPath = catalogHash ? `/translations/es.${catalogHash}.json` : "/translations/es.json";
const translatedAttributes = ["aria-label", "placeholder", "title", "alt"];
const originalCopy = new WeakMap();
let messages = {};
let spanishCatalog;
let localeGeneration = 0;
let requestedLanguage = "en";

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

async function setLanguage(language) {
  if (requestedLanguage === language) return;
  requestedLanguage = language;
  const current = ++localeGeneration;
  try {
    if (language === "es") {
      spanishCatalog ??= fetch(appUrl(spanishCatalogPath)).then((response) => {
        return readJson(response, "Could not load the interface language.");
      }).catch((error) => {
        spanishCatalog = undefined;
        throw error;
      });
      const catalog = await spanishCatalog;
      if (current !== localeGeneration) return;
      messages = catalog;
    } else {
      messages = {};
    }
    document.documentElement.lang = language;
    localize(document.body);
    if (data) {
      const jobs = data;
      data = undefined;
      render(jobs, jobs.query);
    }
  } catch (error) {
    if (current === localeGeneration) {
      requestedLanguage = document.documentElement.lang;
      notice(error, true);
    }
  }
}
const tabs = ["queue", "history", "search", "warnings", "benchmarks", "settings"];
const unlock = byId("unlock");
const add = byId("add");
const settings = byId("settings-form");
const speed = byId("speed-form");
const providerSpeed = byId("provider-speed");
const editor = byId("job-editor");
const editForm = byId("job-edit-form");
const renameCategory = byId("rename-category");
const dashboard = byId("dashboard-preferences");
const localPreferencesKey = "dashboard-preferences";
let date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
let sharedPreferences;
let preferences;
let refreshTimer;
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
let serverCount = 0;
let editing;
let benchmarksRefreshing = false;
let benchmarksUpdated = 0;
let revision;
let admin;
let panelRequest = 0;
let panelUpdated = 0;
let orphanCursor;
let orphanRequest = 0;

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
    error.references = [result?.ref, response.headers.get("x-request-id"), response.headers.get("cf-ray")]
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

function showPage(focus = false) {
  const hash = location.hash.slice(1);
  const page = tabs.includes(hash) ? hash : "queue";
  const combined = preferences?.combined && (page === "queue" || page === "history");
  for (const id of tabs) {
    byId(id).hidden = !key || (id !== page && !(combined && (id === "queue" || id === "history")));
    const link = document.querySelector(`a[href="#${id}"]`);
    if (id === page) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (key && page === "benchmarks") loadBenchmarks();
  if (key && (page === "settings" || page === "warnings")) loadPanel(page);
  if (focus && key && hash !== "main") byId(`${page}-heading`).focus();
}

function lock() {
  generation += 1;
  key = "";
  clearInterval(refreshTimer);
  data = undefined;
  admin = undefined;
  revision = undefined;
  clearOrphanList();
  panelRequest += 1;
  panelUpdated = 0;
  settings.reset();
  byId("initial-setup").hidden = true;
  byId("issued-key-field").hidden = true;
  byId("issued-key").value = "";
  byId("export-configuration").reset();
  byId("import-configuration").reset();
  byId("admin-audit").replaceChildren();
  renameCategory.reset();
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
  byId("settings-fields").disabled = false;
  for (const id of ["server-stats", "warning-items", "warnings-status", "server-stats-status", "admin-access",
    "settings-lock-status", "backup-status", "quota-status", "media-client",
    "indexer-releases", "indexer-search-status", "indexer-job-category"]) byId(id).replaceChildren();
  for (const id of ["settings-lock", "backup-settings", "restore-settings", "post-processing-pause", "quota-toggle", "quota-reset"]) {
    byId(id).disabled = true;
  }
  byId("access-logout").hidden = true;
  if (editor.open) editor.close();
  toggleSource();
  for (const id of ["servers", "category-rules", "feeds", "indexers", "passwords", "webhooks", "schedules", "scheduled-actions"]) {
    byId(id).replaceChildren();
  }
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

function fillDashboardPreferences() {
  const local = browserPreferences();
  const browser = dashboard.elements.scope.value === "browser";
  for (const [field, value] of Object.entries(browser && local ? local : sharedPreferences)) {
    const control = dashboard.elements[field];
    if (control.type === "checkbox") control.checked = value;
    else control.value = value;
  }
  dashboard.querySelector('button[type="submit"]').disabled = !browser && Boolean(admin?.settings_locked);
  byId("dashboard-use-shared").hidden = !local;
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
  dashboard.elements.scope.value = local ? "browser" : "shared";
  setLanguage(preferences.language);
  fillDashboardPreferences();
  clearInterval(refreshTimer);
  refreshTimer = setInterval(() => {
    if (document.visibilityState === "visible") refresh();
  }, preferences.refresh_seconds * 1000);
  if (data) {
    const jobs = data;
    data = undefined;
    render(jobs, jobs.query);
    showPage();
  }
}

dashboard.elements.scope.addEventListener("change", fillDashboardPreferences);
submit(dashboard, async () => {
  const current = generation;
  const next = Object.fromEntries(Object.keys(sharedPreferences).map((field) => {
    const control = dashboard.elements[field];
    const value = control.type === "checkbox" ? control.checked :
      control.type === "number" ? control.valueAsNumber : control.value;
    return [field, value];
  }));
  if (dashboard.elements.scope.value === "browser") {
    try {
      localStorage.setItem(localPreferencesKey, JSON.stringify(next));
    } catch {
      throw new Error("This browser blocks saving site preferences.");
    }
  } else {
    await api("/api/settings/dashboard", {
      method: "PUT",
      body: JSON.stringify(next),
      headers: { "X-Settings-Revision": revision },
      readHeaders: (headers) => {
        if (current === generation) revision = headers.get("x-settings-revision");
      },
    });
    if (current !== generation) return;
    sharedPreferences = next;
  }
  applyDashboardPreferences();
  notice("Dashboard preferences saved.");
});
byId("dashboard-use-shared").addEventListener("click", () => {
  try {
    localStorage.removeItem(localPreferencesKey);
    applyDashboardPreferences();
    dashboard.elements.scope.focus();
    notice("This browser is using shared defaults.");
  } catch {
    notice("This browser blocks changing saved site preferences.", true);
  }
});
window.addEventListener("storage", (event) => {
  if (key && sharedPreferences && (event.key === localPreferencesKey || event.key === null)) applyDashboardPreferences();
});

const orphanList = byId("staging-orphan-results");
const orphanStatus = byId("staging-orphan-status");
const orphanKind = byId("staging-orphan-kind");
const orphanLoad = byId("staging-orphan-load");
const orphanNext = byId("staging-orphan-next");
const orphanRecover = byId("staging-orphan-recover");
const orphanDelete = byId("staging-orphan-delete");

function orphanIds() {
  return [...new Set([...orphanList.querySelectorAll("input:checked")].map((input) => input.value))];
}

function updateOrphanActions() {
  const ids = orphanIds();
  const recoverable = new Set([...orphanList.querySelectorAll("input[data-recoverable]")].map((input) => input.value));
  orphanNext.disabled = !orphanCursor;
  orphanDelete.disabled = ids.length === 0 || ids.length > 8;
  orphanRecover.disabled = orphanDelete.disabled || ids.some((id) => !recoverable.has(id));
}

function clearOrphanList() {
  orphanRequest += 1;
  orphanCursor = undefined;
  orphanList.replaceChildren();
  orphanStatus.textContent = "";
  updateOrphanActions();
}

async function loadOrphans(cursor = "", result = "") {
  clearOrphanList();
  const current = orphanRequest;
  orphanStatus.textContent = t("Looking for unowned staging objects…");
  try {
    const response = await mode({ mode: "status", name: "orphans", kind: orphanKind.value, cursor });
    if (current !== orphanRequest) return;
    orphanCursor = response.cursor;
    for (const object of response.orphans) {
      const label = document.createElement("label");
      const select = document.createElement("input");
      select.type = "checkbox";
      select.value = object.id;
      select.toggleAttribute("data-recoverable", object.recoverable);
      label.append(select, ` ${object.key}`);
      const row = document.createElement("li");
      row.append(label);
      orphanList.append(row);
    }
    orphanStatus.textContent = result || (response.orphans.length ? "" : t("This page has no unowned objects."));
    updateOrphanActions();
  } catch (error) {
    if (current === orphanRequest) renderMessage(orphanStatus, error);
  }
}

async function reconcileOrphans(recover) {
  const ids = orphanIds();
  if (!ids.length || ids.length > 8) return;
  if (!recover && !confirm(t("Permanently delete staged objects for the {count} selected IDs?", { count: ids.length }))) return;
  clearOrphanList();
  const current = orphanRequest;
  const action = recover
    ? ids.length === 1 ? "add_orphan" : "add_all_orphan"
    : ids.length === 1 ? "delete_orphan" : "delete_all_orphan";
  try {
    const response = await mode({ mode: "status", name: action, value: ids.join(",") }, { method: "POST" });
    if (current !== orphanRequest) return;
    const states = {
      recovered: "Recovered", deleted: "Deleted", more: "More objects remain", owned: "Job exists",
      missing: "Already absent", missing_index: "No index", invalid_index: "Invalid index", duplicate: "Duplicate",
    };
    const result = response.results.map(({ state, id, job_id }) => `${t(states[state] ?? state)} · ${job_id ?? id}`).join(" · ");
    await loadOrphans("", result);
  } catch (error) {
    if (current === orphanRequest) {
      renderMessage(orphanStatus, error);
      updateOrphanActions();
    }
  }
}

orphanKind.addEventListener("change", clearOrphanList);
orphanList.addEventListener("change", updateOrphanActions);
orphanLoad.addEventListener("click", () => loadOrphans());
orphanNext.addEventListener("click", () => loadOrphans(orphanCursor));
orphanRecover.addEventListener("click", () => reconcileOrphans(true));
orphanDelete.addEventListener("click", () => reconcileOrphans(false));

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
    fillSettings(config);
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

function refresh() {
  if (!key) return;
  refreshPending = true;
  refreshTask ??= refreshJobs().finally(() => { refreshTask = undefined; });
  return refreshTask;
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
      if (Date.now() - panelUpdated > 15_000) {
        for (const page of ["settings", "warnings"]) {
          if (!byId(page).hidden) loadPanel(page, false);
        }
      }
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

function toggleDestination() {
  const external = byId("external");
  external.hidden = settings.elements.destination.value !== "s3";
  external.disabled = external.hidden;
}

function showServerEmpty() {
  byId("servers-empty").hidden = byId("servers").childElementCount !== 0;
  byId("add-server").disabled = byId("servers").childElementCount >= 8;
}

function addServer(server) {
  const item = template("server");
  const get = (name) => item.querySelector(`[name="${name}"]`);
  const radios = [...item.querySelectorAll('input[type="radio"]')];
  const proxy = item.querySelector(".proxy");
  serverCount += 1;
  for (const name of ["quota_bytes", "quota_starting_bytes", "tls"]) {
    const control = get(name);
    control.id = `server-${serverCount}-${name}`;
    control.closest("label").htmlFor = control.id;
  }
  for (const radio of radios) {
    radio.name = `transport-${serverCount}`;
    radio.checked = radio.value === (server?.transport.mode ?? "direct_tls");
  }
  if (server) {
    get("enabled").checked = server.enabled;
    get("host").value = server.host;
    get("port").value = server.port;
    get("display_name").value = server.display_name;
    get("notes").value = server.notes;
    get("connections").value = server.connections;
    get("tier").value = server.tier;
    get("rate").value = server.bytes_per_second / 1024;
    for (const name of ["pipeline_depth", "timeout_seconds", "article_attempts", "retention_days", "outage_backoff_seconds",
      "quota_bytes", "quota_starting_bytes", "tls"]) {
      get(name).value = server.policy[name];
    }
    get("expires_at").value = server.policy.expires_at === null ? "" : new Date(server.policy.expires_at * 1000).toISOString().slice(0, 10);
    get("required_provider").checked = server.policy.required;
    get("disable_penalties").checked = server.policy.disable_penalties;
    get("reuse_connections").checked = server.policy.reuse_connections;
    get("username").value = server.login.username;
    if (server.transport.mode === "socks5") {
      get("proxy_host").value = server.transport.proxy.host;
      get("proxy_port").value = server.transport.proxy.port;
      get("proxy_username").value = server.transport.proxy.login.username;
    }
  }
  const legend = item.querySelector("legend");
  const updateLabel = () => { legend.textContent = get("display_name").value.trim() || "Usenet server"; };
  get("display_name").addEventListener("input", updateLabel);
  updateLabel();
  function toggleProxy() {
    proxy.hidden = radios.find((radio) => radio.checked).value !== "socks5";
    proxy.disabled = proxy.hidden;
  }
  item.querySelector(".mode").addEventListener("change", toggleProxy);
  const providerStatus = item.querySelector("[data-provider-status]");
  const providerButtons = [...item.querySelectorAll("[data-provider-action]")];
  for (const button of providerButtons) {
    button.addEventListener("click", async () => {
      const host = get("host").value.trim();
      const port = Number(get("port").value);
      if (!server || host !== server.host || port !== server.port) {
        providerStatus.textContent = t("Save this endpoint before running a server action.");
        return;
      }
      const action = button.dataset.providerAction;
      providerStatus.textContent = t(action === "test" ? "Testing saved connection…" : "Updating server…");
      for (const control of providerButtons) control.disabled = true;
      try {
        const reset = action === "reset_counters" || action === "reset_quota";
        const payload = reset ? { host, port, quota: action === "reset_quota" }
          : { host, port, action, ...(action === "block" ? { seconds: 300 } : {}) };
        const result = await api(reset ? "/api/server-stats/reset" : "/api/servers/control", {
          method: "POST", body: JSON.stringify(payload),
        });
        providerStatus.textContent = {
          test: `NNTP via ${result.transport === "socks5_tls" ? "SOCKS5 and TLS" : "direct TLS"} connected in ${result.connected_ms} ms. Shared cap ${result.connection_cap}.`,
          block: "Server blocked for five minutes.",
          disconnect: "Disconnect signal sent to active sessions.",
          reset_counters: "Server counters reset.",
          reset_quota: "Server quota reset until the next UTC month.",
          unblock: result.connection_limit_cooldown
            ? "Local block cleared. The provider connection-limit cooldown is still active."
            : "Server block cleared.",
        }[action];
      } catch (error) {
        renderMessage(providerStatus, error);
      } finally {
        for (const control of providerButtons) control.disabled = false;
      }
    });
  }
  item.querySelector(".remove-server").addEventListener("click", () => {
    const next = item.nextElementSibling || item.previousElementSibling;
    item.remove();
    showServerEmpty();
    updateActionTargets();
    (next?.querySelector('input[name="host"]') || byId("add-server")).focus();
  });
  toggleProxy();
  byId("servers").append(item);
  showServerEmpty();
  updateActionTargets();
  return get("host");
}

function fillSettings(config) {
  sharedPreferences = { ...config.dashboard, language: config.interface_language };
  applyDashboardPreferences();
  providerSpeed.elements.endpoint.replaceChildren(...config.servers.map((server) =>
    new Option(server.display_name || `${server.host}:${server.port}`, JSON.stringify({
      host: server.host, port: server.port,
    })),
  ));
  providerSpeed.querySelector("button").disabled = !config.servers.length;
  settings.elements.log_level.value = config.log_level;
  settings.elements.api_logging.checked = config.api_logging;
  settings.elements.api_warnings.checked = config.api_warnings;
  byId("initial-setup").hidden = config.servers.some((server) => server.enabled);
  settings.elements.reject_duplicate_names.checked = config.reject_duplicate_names;
  settings.elements.backup_duplicate_indexes.checked = config.backup_duplicate_indexes;
  for (const kind of ["episode", "season", "movie"]) {
    settings.elements[`media_duplicate_${kind}`].value = config.media_duplicates[kind];
  }
  settings.elements.media_duplicate_corrections.checked = config.media_duplicates.allow_corrections;
  settings.elements.allow_incomplete_nzb.checked = config.allow_incomplete_nzb;
  settings.elements.queue_arrival_sort.value = config.queue_arrival_sort;
  settings.elements.queue_arrival_direction.value = config.queue_arrival_descending ? "desc" : "asc";
  settings.elements.queue_top_only.checked = config.queue_top_only;
  settings.elements.history_max_entries.value = config.history_max_entries;

  settings.elements.completed_path.value = config.completed_path;
  settings.elements.categories.value = config.categories.join(", ");
  settings.elements.destination.value = config.destination.kind;
  const external = config.destination.external || {};
  for (const key of ["endpoint", "bucket", "region", "access_key", "secret_key"]) {
    settings.elements[key].value = external[key] || "";
  }
  settings.elements.virtual_hosted.checked = external.virtual_hosted || false;
  toggleDestination();
  byId("servers").replaceChildren();
  for (const server of config.servers) addServer(server);
  showServerEmpty();
  settings.elements.global_bandwidth.value = config.global_bytes_per_second / 1024;
  settings.elements.propagation_delay_seconds.value = config.propagation_delay_seconds;
  for (const name of ["minimum_completion_percent", "article_cache_mib", "retry_delay_ms"]) {
    settings.elements[name].value = config.download[name];
  }
  settings.elements.article_preflight.checked = config.download.preflight;
  settings.elements.parallel_peers.checked = config.download.parallel_peers;
  settings.elements.direct_decode.checked = config.download.direct_decode;
  settings.elements.max_job_size.value = config.max_job_bytes / 1024 ** 3;
  settings.elements.monthly_quota.value = config.monthly_quota_bytes / 1024 ** 3;
  settings.elements.quota_period.value = config.quota_period;
  settings.elements.quota_rollover_day.value = config.quota_rollover_day;
  settings.elements.selftest_host.value = config.selftest_host;
  const proxy = config.outbound_proxy;
  settings.elements.outbound_proxy_enabled.checked = Boolean(proxy);
  settings.elements.outbound_proxy_host.value = proxy?.host ?? "";
  settings.elements.outbound_proxy_port.value = proxy?.port ?? 1080;
  settings.elements.outbound_proxy_username.value = proxy?.login.username ?? "";
  settings.elements.outbound_proxy_password.value = "";
  byId("outbound-proxy-fields").disabled = !proxy;
  settings.elements.retain_completed_nzbs.checked = config.retain_completed_nzbs;
  settings.elements.helpful_warnings.checked = config.helpful_warnings;
  settings.elements.alert_failures.checked = config.alerts.failures;
  settings.elements.alert_completions.checked = config.alerts.completions;
  settings.elements.alert_categories.value = config.alerts.categories.join(", ");
  byId("schedules").replaceChildren();
  byId("add-schedule").disabled = false;
  for (const schedule of config.bandwidth_schedules) addSchedule(schedule);
  byId("scheduled-actions").replaceChildren();
  byId("add-action").disabled = false;
  for (const rule of config.scheduled_actions) addScheduledAction(rule);
  fillIntegrations(config);
  fillOutput(config.output);
  renameCategory.elements.from.replaceChildren(
    new Option("Select a category", ""),
    ...config.categories.filter((name) => name !== "default").map((name) => new Option(name, name)),
  );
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
}

submit(renameCategory, async () => {
  const current = generation;
  const fields = new FormData(renameCategory);
  await api("/api/categories/rename", {
    method: "POST", body: JSON.stringify(Object.fromEntries(fields)), headers: { "X-Settings-Revision": revision },
  });
  if (current !== generation) return;
  renameCategory.reset();
  await reloadSettings();
  await refresh();
  if (current === generation) notice("Category and existing jobs renamed.");
});

settings.addEventListener("change", (event) => {
  toggleDestination();
  if (event.target.name === "outbound_proxy_enabled") {
    byId("outbound-proxy-fields").disabled = !event.target.checked;
  }
  if (["host", "port", "categories"].includes(event.target.name)) updateActionTargets();
});
byId("add-server").addEventListener("click", () => addServer().focus());
submit(settings, async () => {
  const fields = new FormData(settings);
  const destination = { kind: fields.get("destination") };
  if (destination.kind === "s3") {
    destination.external = Object.fromEntries(["endpoint", "bucket", "region", "access_key", "secret_key"]
      .map((key) => [key, fields.get(key).trim()]));
    destination.external.virtual_hosted = fields.has("virtual_hosted");
  }
  const servers = [...byId("servers").children].map((item) => {
    const val = (name) => item.querySelector(`[name="${name}"]`).value;
    const transport = { mode: item.querySelector('.mode input:checked').value };
    if (transport.mode === "socks5") {
      transport.proxy = {
        host: val("proxy_host").trim(), port: +val("proxy_port"),
        login: { username: val("proxy_username"), password: val("proxy_password") },
      };
    }
    return {
      host: val("host").trim(), port: +val("port"), connections: +val("connections"),
      display_name: val("display_name").trim(), notes: val("notes").trim(),
      tier: +val("tier"),
      enabled: input(item, "enabled").checked,
      policy: {
        pipeline_depth: +val("pipeline_depth"), timeout_seconds: +val("timeout_seconds"),
        article_attempts: +val("article_attempts"), retention_days: +val("retention_days"),
        expires_at: val("expires_at") ? input(item, "expires_at").valueAsNumber / 1000 : null,
        required: input(item, "required_provider").checked,
        disable_penalties: input(item, "disable_penalties").checked,
        reuse_connections: input(item, "reuse_connections").checked,
        outage_backoff_seconds: +val("outage_backoff_seconds"),
        quota_bytes: +val("quota_bytes"), quota_starting_bytes: +val("quota_starting_bytes"),
        tls: val("tls"),
      },
      bytes_per_second: Math.round(+val("rate") * 1024), transport,
      login: { username: val("username"), password: val("password") },
    };
  });
  const config = {
    servers, destination, completed_path: fields.get("completed_path").trim(),
    outbound_proxy: fields.has("outbound_proxy_enabled") ? {
      host: fields.get("outbound_proxy_host").trim(),
      port: +fields.get("outbound_proxy_port"),
      login: { username: fields.get("outbound_proxy_username"), password: fields.get("outbound_proxy_password") },
    } : null,
    categories: categoryNames(),
    category_rules: readCategoryRules(),
    global_bytes_per_second: Math.round(+fields.get("global_bandwidth") * 1024),
    propagation_delay_seconds: +fields.get("propagation_delay_seconds"),
    download: {
      preflight: fields.has("article_preflight"),
      parallel_peers: fields.has("parallel_peers"),
      minimum_completion_percent: +fields.get("minimum_completion_percent"),
      article_cache_mib: +fields.get("article_cache_mib"),
      direct_decode: fields.has("direct_decode"),
      retry_delay_ms: +fields.get("retry_delay_ms"),
    },
    max_job_bytes: Math.round(+fields.get("max_job_size") * 1024 ** 3),
    monthly_quota_bytes: Math.round(+fields.get("monthly_quota") * 1024 ** 3),
    quota_period: fields.get("quota_period"), quota_rollover_day: +fields.get("quota_rollover_day"),
    selftest_host: fields.get("selftest_host").trim(),
    retain_completed_nzbs: fields.has("retain_completed_nzbs"),
    bandwidth_schedules: [...byId("schedules").children].map(readSchedule),
    scheduled_actions: [...byId("scheduled-actions").children].map(readScheduledAction),
    alerts: {
      failures: fields.has("alert_failures"),
      completions: fields.has("alert_completions"),
      categories: commaList(fields.get("alert_categories")),
    },
    reject_duplicates: fields.has("reject_duplicates"),
    reject_duplicate_names: fields.has("reject_duplicate_names"),
    backup_duplicate_indexes: fields.has("backup_duplicate_indexes"),
    media_duplicates: {
      episode: fields.get("media_duplicate_episode"),
      season: fields.get("media_duplicate_season"),
      movie: fields.get("media_duplicate_movie"),
      allow_corrections: fields.has("media_duplicate_corrections"),
    },
    allow_incomplete_nzb: fields.has("allow_incomplete_nzb"),
    queue_arrival_sort: fields.get("queue_arrival_sort"),
    queue_arrival_descending: fields.get("queue_arrival_direction") === "desc",
    queue_top_only: fields.has("queue_top_only"),
    history_max_entries: +fields.get("history_max_entries"),
    output: readOutput(),
    feed_poll_minutes: Number(fields.get("feed_poll_minutes")),
    enable_nzbsearch: fields.has("enable_nzbsearch"),
    helpful_warnings: fields.has("helpful_warnings"),
    log_level: fields.get("log_level"),
    api_logging: fields.has("api_logging"),
    api_warnings: fields.has("api_warnings"),
    notifications: [...byId("notifications").children].map(readNotification),
    inbox: fields.get("inbox_prefix").trim() ? {
      prefix: fields.get("inbox_prefix").trim(),
      minutes: Number(fields.get("inbox_minutes")),
      category: fields.get("inbox_category"),
    } : null,
    feeds: [...byId("feeds").children].map(readFeed),
    indexers: [...byId("indexers").children].map(readIndexer),
    webhooks: [...byId("webhooks").children].map(readWebhook),
  };
  const passwords = fields.getAll("archive_password").filter(Boolean);
  if (fields.has("clear_passwords") && passwords.length) {
    throw new Error("Clear saved passwords or enter a replacement list.");
  }
  if (fields.has("clear_passwords") || passwords.length) config.passwords = passwords;
  const current = generation;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(config), headers: { "X-Settings-Revision": revision } });
  if (current !== generation) return;
  await reloadSettings();
  if (current === generation) notice("Settings saved.");
});

function input(row, name) {
  return row.querySelector(`[name="${name}"]`);
}

function template(name) {
  return localize(byId(`${name}-template`).content.cloneNode(true).firstElementChild, true);
}

const outputOptions = [
  "extension_mode", "unwanted_action", "collision", "password_action", "max_folder_bytes",
  "unwanted_extensions", "cleanup_extensions", "rename_ignore_extensions",
  "ignore_samples", "deobfuscate", "flat", "collapse_folders", "replace_spaces",
  "replace_underscores", "replace_dots", "ascii_names", "download_all_parity", "keep_parity",
  "direct_unpack", "direct_unpack_concurrency", "pause_download_during_processing", "resubmit_nzb_only",
  "retain_failed_output",
  "unpack_rar", "unpack_7z", "fast_fail",
  "quick_verify", "quick_verify_ignored_extensions", "verify_extracted_parity",
  "unpack_tar", "join_numbered_parts", "join_transport_streams", "recursive_unpack",
];
const sorterOptions = ["enabled", "kind", "categories", "folder", "filename", "minimum_bytes", "part_label"];

function csv(value) {
  return value.split(",").map((item) => item.trim()).filter(Boolean);
}

function readOutputField(control, key) {
  if (control.type === "checkbox") return control.checked;
  if (control.type === "number") return Number(control.value);
  if (key.endsWith("_extensions") || key === "categories") return csv(control.value);
  return control.value;
}

function fillOutputField(control, value) {
  if (control.type === "checkbox") control.checked = value;
  else control.value = Array.isArray(value) ? value.join(", ") : value;
}

function addSorter(sorter = {
  enabled: true, kind: "release", categories: [], folder: "{release}", filename: "",
  minimum_bytes: 0, part_label: " - Part {part}",
}) {
  const list = byId("sorters");
  const row = listRow(list, "sorter", byId("add-sorter"), 12);
  for (const key of sorterOptions) fillOutputField(input(row, `sorter_${key}`), sorter[key]);
  bindReorder(list, row);
  return input(row, "sorter_kind");
}

function bindReorder(list, row) {
  for (const button of row.querySelectorAll("[data-direction]")) {
    button.addEventListener("click", () => {
      if (button.dataset.direction === "up" && row.previousElementSibling) {
        list.insertBefore(row, row.previousElementSibling);
      } else if (button.dataset.direction === "down" && row.nextElementSibling) {
        list.insertBefore(row.nextElementSibling, row);
      }
      button.focus();
    });
  }
}

function fillOutput(policy) {
  for (const key of outputOptions) fillOutputField(settings.elements[`output_${key}`], policy[key]);
  byId("sorters").replaceChildren();
  byId("add-sorter").disabled = false;
  for (const sorter of policy.sorters) addSorter(sorter);
}

function readOutput() {
  const policy = Object.fromEntries(outputOptions.map((key) => [
    key, readOutputField(settings.elements[`output_${key}`], key),
  ]));
  policy.sorters = [...byId("sorters").children].map((row) => Object.fromEntries(sorterOptions.map((key) => [
    key, readOutputField(input(row, `sorter_${key}`), key),
  ])));
  return policy;
}

byId("add-sorter").addEventListener("click", () => addSorter().focus());
byId("preview-sort").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  const report = byId("sort-preview-result");
  button.disabled = true;
  try {
    const preview = await api("/api/output/preview", { method: "POST", body: JSON.stringify({
      title: byId("sort-preview-title").value, category: byId("sort-preview-category").value,
      filename: byId("sort-preview-file").value, bytes: Number(byId("sort-preview-bytes").value),
      output: readOutput(),
    }) });
    report.textContent = preview.path;
  } catch (error) {
    renderMessage(report, error);
  } finally {
    button.disabled = false;
  }
});

function categoryNames() {
  return commaList(settings.elements.categories.value);
}

function commaList(text) {
  return [...new Set(text.split(",").map((value) => value.trim()).filter(Boolean))];
}

function readCategoryRules() {
  return Object.fromEntries([...byId("category-rules").children].map((row) => [
    row.dataset.category,
    {
      priority: +input(row, "rule_priority").value,
      directory: input(row, "rule_directory").value.trim(),
      aliases: commaList(input(row, "rule_aliases").value),
      post_processing: input(row, "rule_processing").value === "" ? null : +input(row, "rule_processing").value,
    },
  ]));
}

function categoryOptions(select, value) {
  const inherit = select.dataset.emptyLabel;
  const names = categoryNames().filter((name) => name !== "default");
  const options = [new Option(inherit || "Uncategorized", "")];
  if (inherit) options.push(new Option("Uncategorized", "default"));
  select.replaceChildren(...options, ...names.map((name) => new Option(name, name)));
  if (!inherit && value === "default") value = "";
  if ([...select.options].some((option) => option.value === value)) select.value = value;
}

function renderCategoryRules(rules) {
  const rows = categoryNames().map((name) => {
    const row = template("category-rule");
    const rule = Object.hasOwn(rules, name) ? rules[name] : undefined;
    row.dataset.category = name;
    row.querySelector("legend").textContent = name;
    input(row, "rule_priority").value = rule?.priority ?? 0;
    input(row, "rule_processing").value = rule?.post_processing ?? "";
    input(row, "rule_directory").value = rule?.directory ?? "";
    input(row, "rule_aliases").value = (rule?.aliases || []).join(", ");
    input(row, "rule_directory").placeholder = name;
    return row;
  });
  byId("category-rules").replaceChildren(...rows);
  for (const select of settings.querySelectorAll('[name="feed_category"]')) {
    categoryOptions(select, select.value);
  }
}

function listRow(list, name, addButton, limit, minimum = 0) {
  const row = template(name);
  const synchronize = () => {
    addButton.disabled = list.childElementCount >= limit;
    for (const item of list.children) {
      item.querySelector(":scope > .remove-item").disabled = list.childElementCount <= minimum;
    }
  };
  const remove = row.querySelector(":scope > .remove-item");
  remove.addEventListener("click", () => {
    const neighbor = row.nextElementSibling || row.previousElementSibling;
    row.remove();
    synchronize();
    (neighbor?.querySelector("input") || addButton).focus();
  });
  list.append(row);
  synchronize();
  return row;
}

function setDays(row, selected) {
  row.querySelector(".weekdays").replaceWith(template("weekdays"));
  const days = [...row.querySelectorAll('[name="schedule_day"]')];
  for (const day of days) day.checked = selected?.includes(+day.value) ?? true;
}

function getDays(row) {
  const days = [...row.querySelectorAll('[name="schedule_day"]:checked')].map((day) => +day.value);
  if (!days.length) throw new Error("Select at least one weekday for each schedule.");
  return days;
}

function timeValue(minutes) {
  const hour = Math.floor(minutes / 60) % 24;
  const minute = minutes % 60;
  return [hour, minute].map((value) => String(value).padStart(2, "0")).join(":");
}

function minutesOf(time) {
  const [hour, minute] = time.split(":").map(Number);
  return hour * 60 + minute;
}

function addSchedule(schedule = {}) {
  const row = listRow(byId("schedules"), "schedule", byId("add-schedule"), 32);
  const action = input(row, "schedule_action");
  const rate = input(row, "schedule_rate");
  setDays(row, schedule.days);
  input(row, "enabled").checked = schedule.enabled ?? true;
  action.value = schedule.action ?? "throttle";
  input(row, "start_time").value = timeValue(schedule.start_minute ?? (schedule.start_hour ?? 0) * 60);
  input(row, "end_time").value = timeValue(schedule.end_minute ?? (schedule.end_hour ?? 24) * 60);
  rate.value = schedule.bytes_per_second ? schedule.bytes_per_second / 1024 : "";
  const toggleRate = () => {
    rate.disabled = action.value !== "throttle";
    rate.closest("label").hidden = rate.disabled;
  };
  action.addEventListener("change", toggleRate);
  toggleRate();
  return input(row, "start_time");
}

function readSchedule(row) {
  return {
    days: getDays(row),
    enabled: input(row, "enabled").checked,
    start_minute: minutesOf(input(row, "start_time").value),
    end_minute: minutesOf(input(row, "end_time").value) || 1440,
    action: input(row, "schedule_action").value,
    bytes_per_second: input(row, "schedule_rate").disabled ? 0 : Math.round(+input(row, "schedule_rate").value * 1024),
  };
}

function serverTarget(host, port) {
  return JSON.stringify([host.trim().toLowerCase().replace(/\.+$/, ""), Number(port)]);
}

function actionOptions(select, choices, selected, prompt) {
  const options = [new Option(prompt, ""), ...choices.map(([value, label]) => new Option(label, value))];
  if (selected && !choices.some(([value]) => value === selected)) {
    options.push(new Option("Unavailable. Choose a new target.", selected));
  }
  select.replaceChildren(...options);
  select.value = selected;
  if (select.selectedIndex === -1) select.value = "";
}

function updateActionTargets() {
  const rows = byId("scheduled-actions").children;
  if (!rows.length) return;
  const servers = [...byId("servers").children].flatMap((row) => {
    const host = input(row, "host").value.trim();
    const port = input(row, "port").value;
    return host && port ? [[serverTarget(host, port), `${host}:${port}`]] : [];
  });
  const categories = [...new Set(["default", ...categoryNames()])]
    .map((name) => [name, name === "default" ? "Default" : name]);
  for (const row of rows) {
    const server = input(row, "action_server");
    const category = input(row, "action_category");
    actionOptions(server, servers, server.value, "Choose a server");
    actionOptions(category, categories, category.value, "Choose a category");
  }
}

function addScheduledAction(rule = {}) {
  const row = listRow(byId("scheduled-actions"), "action", byId("add-action"), 32);
  const type = input(row, "action");
  const time = input(row, "action_time");
  setDays(row, rule.days);
  input(row, "enabled").checked = rule.enabled ?? true;
  time.value = timeValue(rule.minute ?? 0);
  type.value = rule.action ?? "pause_downloads";
  input(row, "priority").value = rule.priority ?? 0;
  input(row, "age_days").value = rule.age_days ?? 30;
  const server = input(row, "action_server");
  const category = input(row, "action_category");
  if (rule.host) server.append(new Option("", serverTarget(rule.host, rule.port), true, true));
  if (rule.category) category.append(new Option("", rule.category, true, true));
  updateActionTargets();
  const toggleTarget = () => {
    const target = type.value.split("_").at(-1);
    for (const [kind, name] of Object.entries({
      server: "action_server", category: "action_category", priority: "priority",
      age: "age_days",
    })) {
      const control = input(row, name);
      control.disabled = kind !== target && !(kind === "age" && ["completed", "failed"].includes(target));
      control.closest("label").hidden = control.disabled;
    }
  };
  type.addEventListener("change", toggleTarget);
  toggleTarget();
  return time;
}

function readScheduledAction(row) {
  const action = input(row, "action").value;
  const rule = {
    days: getDays(row),
    enabled: input(row, "enabled").checked,
    minute: minutesOf(input(row, "action_time").value),
    action,
  };
  const server = input(row, "action_server");
  const category = input(row, "action_category");
  const priority = input(row, "priority");
  const age = input(row, "age_days");
  if (!server.disabled) [rule.host, rule.port] = JSON.parse(server.value);
  if (!category.disabled) rule.category = category.value;
  if (!priority.disabled) rule.priority = Number(priority.value);
  if (!age.disabled) rule.age_days = Number(age.value);
  return rule;
}

function renderAdmin(status) {
  admin = status;
  dashboard.querySelector('button[type="submit"]').disabled = dashboard.elements.scope.value === "shared" && status.settings_locked;
  const verified = status.access === "verified";
  byId("admin-access").textContent = verified ? `Cloudflare Access verified · ${status.role}` : "Local development access";
  byId("access-logout").hidden = !verified;
  byId("settings-fields").disabled = status.settings_locked;
  byId("settings-lock-status").textContent = status.settings_locked
    ? "Settings edits and restores are locked. Scheduled actions continue to run."
    : "Settings edits are enabled.";
  byId("backup-status").textContent = status.backup_at
    ? `Latest backup: ${date.format(status.backup_at * 1000)}. Backing up replaces this copy.`
    : "No backup yet. Backups keep an encrypted copy of your saved settings.";
  const quotaPeriod = { daily: "day", weekly: "week", monthly: "monthly cycle" }[status.quota_period];
  byId("quota-status").textContent = status.quota_limit_bytes
    ? `${formatSize(status.quota_used_bytes)} of ${formatSize(status.quota_limit_bytes)} used this UTC ${quotaPeriod}${status.quota_enabled ? "" : " · quota disabled"}${status.quota_reached ? " · new downloads held" : ""}.`
    : "No transfer quota configured.";
  for (const [id, text] of [
    ["settings-lock", status.settings_locked ? "Unlock settings" : "Lock settings"],
    ["post-processing-pause", status.post_processing_paused ? "Resume post-processing" : "Pause post-processing"],
    ["quota-toggle", status.quota_enabled ? "Disable quota" : "Enable quota"],
  ]) {
    byId(id).textContent = text;
    byId(id).disabled = false;
  }
  byId("backup-settings").disabled = false;
  byId("quota-reset").disabled = !status.quota_limit_bytes;
  byId("restore-settings").disabled = !status.backup_at || status.settings_locked;
}

function formatSize(bytes) {
  if (bytes < 1024) return `${number(bytes)} B`;
  const units = ["KiB", "MiB", "GiB", "TiB", "PiB"];
  const order = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length);
  return `${number(bytes / 1024 ** order)} ${units[order - 1]}`;
}

function renderServerStats(servers) {
  byId("server-stats-status").textContent = servers.length ? "" : t("No server activity recorded yet.");
  byId("server-stats").replaceChildren(...servers.map((server) => {
    const item = cell("li");
    item.append(cell("strong", `${server.host}:${server.port}`),
      cell("p", `${formatSize(server.bytes)} transferred · ${number(server.articles_ok)} received · ${number(server.articles_missing)} missing · ${number(server.errors)} errors`));
    return item;
  }));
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
        await loadPanel("warnings");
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

function renderMediaClient({ api_path, completed_path, categories }) {
  const mappings = cell("ul");
  for (const { name, dir } of categories) {
    mappings.append(cell("li", `${name === "*" ? "Default" : name} → ${dir}`));
  }
  byId("media-client").replaceChildren(
    cell("p", `Host ${location.hostname} · Port ${location.port || "443"} · API ${api_path}`),
    cell("p", `Completed path ${completed_path}`),
    cell("p", "Categories and destination folders"), mappings,
  );
}

async function loadPanel(page, includeMedia = true) {
  const request = ++panelRequest;
  panelUpdated = Date.now();
  const open = () => request === panelRequest && !byId(page).hidden;
  if (page === "warnings") {
    try {
      const { alerts } = await api("/api/warnings");
      if (open()) renderWarnings(alerts);
    } catch (error) {
      if (open()) renderMessage(byId("warnings-status"), error);
    }
    return;
  }
  const [status, stats, media] = await Promise.allSettled([
    api("/api/admin"), api("/api/server-stats"), includeMedia && api("/api/media-client"),
  ]);
  if (!open()) return;
  if (status.status === "fulfilled") renderAdmin(status.value);
  else byId("admin-access").textContent = status.reason.message;
  if (stats.status === "fulfilled") renderServerStats(stats.value.servers);
  else byId("server-stats-status").textContent = stats.reason.message;
  if (includeMedia) {
    if (media.status === "fulfilled") renderMediaClient(media.value);
    else byId("media-client").textContent = media.reason.message;
  }
}

async function reloadSettings() {
  const current = generation;
  const config = await getSettings();
  if (current !== generation) return;
  fillSettings(config);
  await loadPanel("settings");
}

function adminAction(id, action) {
  const button = byId(id);
  button.addEventListener("click", async () => {
    const current = generation;
    button.disabled = true;
    try {
      const message = await action();
      if (message && current === generation) notice(message);
    } catch (error) {
      if (current === generation) notice(error, true);
    } finally {
      if (current === generation) {
        button.disabled = id === "restore-settings" && (!admin?.backup_at || admin?.settings_locked);
      }
    }
  });
}

adminAction("settings-reload", async () => {
  await reloadSettings();
  return "Settings reloaded.";
});
adminAction("backup-settings", async () => {
  if (admin.backup_at && !window.confirm(t("Replace the existing settings backup?"))) return;
  await api("/api/admin/backup", { method: "POST" });
  if (key) await loadPanel("settings");
  return "Settings backed up.";
});
adminAction("restore-settings", async () => {
  if (!window.confirm(t("Replace the saved settings with the latest backup?"))) return;
  await api("/api/admin/restore", { method: "POST" });
  if (key) await reloadSettings();
  return "Settings restored.";
});
adminAction("quota-reset", async () => {
  await api("/api/admin/quota/reset", { method: "POST" });
  if (key) await loadPanel("settings");
  return "Transfer quota reset.";
});
for (const [id, endpoint, field] of [
  ["settings-lock", "settings-lock", "settings_locked"],
  ["post-processing-pause", "post-processing-pause", "post_processing_paused"],
  ["quota-toggle", "quota", "quota_enabled"],
]) {
  adminAction(id, async () => {
    await api(`/api/admin/${endpoint}`, { method: "PUT", body: JSON.stringify({ enabled: !admin[field] }) });
    if (key) await loadPanel("settings");
    return "Download controls updated.";
  });
}

byId("setup-provider").addEventListener("click", () => {
  const first = byId("servers").querySelector('[name="host"]');
  if (first) first.focus();
  else byId("add-server").click();
});

for (const scope of ["full", "submit"]) {
  adminAction(`rotate-${scope}-key`, async () => {
    if (!confirm(t(scope === "full"
      ? "Rotate the full API key? Copy the new key and update your clients within ten minutes."
      : "Create a submit key? This replaces any existing submit key."))) return;
    const current = generation;
    const lockButton = byId("lock");
    lockButton.disabled = true;
    try {
      const result = await api(`/api/admin/credentials/${scope}`, { method: "POST" });
      if (current !== generation) return;
      if (scope === "full") key = result.api_key;
      byId("issued-key-field").hidden = false;
      const field = byId("issued-key");
      field.value = result.api_key;
      field.focus();
      field.select();
      return "Key created. Copy it before leaving the dashboard.";
    } finally {
      lockButton.disabled = false;
    }
  });
}

adminAction("revoke-submit-key", async () => {
  if (!confirm(t("Revoke the current submit key?"))) return;
  await api("/api/admin/credentials/submit", { method: "DELETE" });
  byId("issued-key-field").hidden = true;
  byId("issued-key").value = "";
  return "Submit key revoked.";
});

const exportConfiguration = byId("export-configuration");
submit(exportConfiguration, async () => {
  const current = generation;
  const passphrase = exportConfiguration.elements.passphrase.value;
  exportConfiguration.reset();
  const archive = await api("/api/admin/configuration/export", {
    method: "POST", body: JSON.stringify({ passphrase }),
  });
  if (current !== generation) return;
  const url = URL.createObjectURL(new Blob([JSON.stringify(archive)], { type: "application/json" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = "configuration-archive.json";
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  notice("Encrypted settings downloaded.");
});

const importConfiguration = byId("import-configuration");
submit(importConfiguration, async () => {
  const current = generation;
  const file = importConfiguration.elements.archive.files[0];
  if (!file || file.size > 96 * 1024) throw new Error("Choose a configuration archive up to 96 KiB.");
  if (!confirm(t("Replace saved settings with this archive?"))) return;
  const passphrase = importConfiguration.elements.passphrase.value;
  importConfiguration.reset();
  let archive;
  try {
    archive = JSON.parse(await file.text());
  } catch {
    throw new Error("Choose a valid JSON configuration archive.");
  }
  if (current !== generation) return;
  await api("/api/admin/configuration/import", {
    method: "POST", body: JSON.stringify({ passphrase, archive }),
  });
  if (current !== generation) return;
  await reloadSettings();
  if (current === generation) notice("Configuration imported.");
});

adminAction("load-admin-audit", async () => {
  const current = generation;
  const { records } = await api("/api/admin/audit");
  if (current !== generation) return;
  byId("admin-audit").replaceChildren(...records.map(({ entry, verified }) => {
    const outcome = entry.outcome == null ? "outcome unavailable" : `HTTP ${entry.outcome}`;
    return cell("li", `${date.format(entry.created_ms)} · ${entry.action.replaceAll("_", " ")} · ${outcome} · ${verified ? "signature verified" : "signature invalid"}`);
  }));
  return records.length ? `${records.length} recent administrative actions.` : "No administrative actions recorded.";
});

function addFilter(list, addButton, filter = {}) {
  const row = listRow(list, "filter", addButton, 16, 1);
  input(row, "filter_action").value = filter.action || "accept";
  input(row, "include").value = filter.include || "";
  input(row, "exclude").value = filter.exclude || "";
  input(row, "filter_disabled").checked = filter.disabled ?? false;
  for (const name of ["title_pattern", "category_pattern", "min_bytes", "max_bytes", "min_age_hours", "max_age_hours"]) {
    input(row, name).value = filter[name] ?? "";
  }
  input(row, "from_season").value = filter.episode?.season ?? "";
  input(row, "from_episode").value = filter.episode?.episode ?? "";
  input(row, "show_name").value = filter.episode?.show ?? "";
  input(row, "feed_job_name").value = filter.job_name ?? "";
  fillFeedDefaults(row, filter, "Feed default", "Feed default");
  bindReorder(list, row);
  return input(row, "filter_action");
}

function fillFeedDefaults(row, config, inheritedPriority, inheritedProcessing) {
  const controls = row.querySelector(":scope > .form-grid");
  categoryOptions(input(controls, "feed_category"), config?.category);
  for (const [name, source, inherited, value] of [
    ["feed_priority", "job-priority", inheritedPriority, config?.priority],
    ["feed_processing", "add-processing", inheritedProcessing, config?.post_processing],
  ]) {
    const select = input(controls, name);
    select.replaceChildren(new Option(inherited, ""),
      ...[...byId(source).options].filter((option) => option.value !== "")
        .map((option) => new Option(option.text, option.value)));
    select.value = value ?? "";
  }
}

function addIntegration(type, existing) {
  const isFeed = type === "feed";
  const list = byId(`${type}s`);
  const row = listRow(list, type, byId(`add-${type}`), isFeed ? 8 : 4);
  const name = input(row, "integration_name");
  const url = input(row, "integration_url");
  name.value = existing?.name || "";
  url.required = !existing;
  if (isFeed) {
    fillFeedDefaults(row, existing, "Category priority", "Category post-processing");
    input(row, "feed_enabled").checked = existing?.enabled ?? true;
    input(row, "feed_prefer_filename").checked = existing?.prefer_filename ?? false;
    input(row, "feed_fetch_duplicates").checked = existing?.fetch_duplicates ?? false;
    input(row, "feed_title_cleanup").value = existing?.title_cleanup ?? "";
    const alternates = input(row, "feed_alternate_urls");
    const savedCount = existing?.alternate_urls?.length ?? 0;
    input(row, "feed_clear_alternates").disabled = !savedCount;
    if (savedCount) {
      const label = alternates.closest("label");
      label.prepend(cell("span", `${savedCount} saved. Leave blank to keep them. `));
    }
    const rules = row.querySelector(".feed-filters");
    const button = row.querySelector(".add-filter");
    for (const filter of existing?.filters || [{}]) addFilter(rules, button, filter);
    button.addEventListener("click", () => addFilter(rules, button).focus());
    for (const [selector, action] of [
      [".preview-feed", "preview"], [".feed-activity", "activity"], [".clear-feed-activity", "clear"],
    ]) {
      const button = row.querySelector(selector);
      button.disabled = !existing;
      if (existing) {
        button.setAttribute("aria-label", `${button.textContent} for ${existing.name}`);
        button.addEventListener("click", () => feedActivity(row, existing.name, action));
      }
    }
  } else {
    input(row, "webhook_enabled").checked = existing?.enabled ?? true;
    input(row, "webhook_categories").value = existing?.categories.join(", ") ?? "";
    input(row, "completed").checked = existing?.completed ?? true;
    input(row, "failed").checked = existing?.failed ?? true;
    input(row, "webhook_clear_secret").disabled = !existing;
    const test = row.querySelector(".test-webhook");
    test.disabled = !existing;
    const event = input(row, "webhook_test_event");
    event.disabled = !existing;
    if (existing) {
      test.setAttribute("aria-label", `Test saved webhook ${existing.name}`);
      test.addEventListener("click", () => testWebhook(test, existing.name, event.value));
    }
  }
  return name;
}

function integrationFields(row) {
  return {
    name: input(row, "integration_name").value.trim(),
    url: input(row, "integration_url").value.trim(),
  };
}

function readFeed(row) {
  const optionalNumber = (value) => value === "" ? null : Number(value);
  const defaults = (field) => {
    const controls = field.querySelector(":scope > .form-grid");
    return {
      category: input(controls, "feed_category").value,
      priority: optionalNumber(input(controls, "feed_priority").value),
      post_processing: optionalNumber(input(controls, "feed_processing").value),
    };
  };
  const alternates = input(row, "feed_alternate_urls").value.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
  const clear = input(row, "feed_clear_alternates").checked;
  if (clear && alternates.length) throw new Error("Remove the saved alternate URLs or enter replacements.");
  const filters = [...row.querySelector(".feed-filters").children].map((filter) => {
    const season = optionalNumber(input(filter, "from_season").value);
    const episode = optionalNumber(input(filter, "from_episode").value);
    const show = input(filter, "show_name").value.trim();
    if ((season === null) !== (episode === null) || (show && season === null)) {
      throw new Error("Enter both a starting season and episode to use an episode rule.");
    }
    return {
      ...defaults(filter),
      action: input(filter, "filter_action").value,
      disabled: input(filter, "filter_disabled").checked,
      include: input(filter, "include").value.trim(),
      exclude: input(filter, "exclude").value.trim(),
      title_pattern: input(filter, "title_pattern").value,
      category_pattern: input(filter, "category_pattern").value,
      min_bytes: optionalNumber(input(filter, "min_bytes").value),
      max_bytes: optionalNumber(input(filter, "max_bytes").value),
      min_age_hours: optionalNumber(input(filter, "min_age_hours").value),
      max_age_hours: optionalNumber(input(filter, "max_age_hours").value),
      episode: season === null ? null : { season, episode, show },
      job_name: input(filter, "feed_job_name").value.trim(),
    };
  });
  return {
    ...integrationFields(row),
    ...defaults(row),
    enabled: input(row, "feed_enabled").checked,
    prefer_filename: input(row, "feed_prefer_filename").checked,
    fetch_duplicates: input(row, "feed_fetch_duplicates").checked,
    alternate_urls: clear || alternates.length ? alternates : undefined,
    title_cleanup: input(row, "feed_title_cleanup").value,
    filters,
  };
}

function readWebhook(row) {
  const secret = input(row, "webhook_secret").value;
  const clear = input(row, "webhook_clear_secret").checked;
  if (clear && secret) throw new Error("Remove the saved signing secret or enter a replacement.");
  return {
    ...integrationFields(row),
    enabled: input(row, "webhook_enabled").checked,
    categories: commaList(input(row, "webhook_categories").value),
    completed: input(row, "completed").checked,
    failed: input(row, "failed").checked,
    secret: clear || secret ? secret : undefined,
  };
}

const feedOutcomes = {
  rejected: "Reject rule matched", required_rule_failed: "Require rule did not match",
  no_accept_rule: "No Accept rule matched", needs_size: "NZB size needed to decide",
  queued: "Queued by poll", queued_manually: "Queued manually", duplicate: "Duplicate download",
  fetch_failed: "Could not fetch or read the NZB", job_size_limit: "Download exceeds the configured size limit",
  invalid_index: "NZB exceeds the supported file count or size",
  incomplete_index: "NZB is incomplete",
};

async function feedActivity(row, name, action) {
  if (action === "clear" && !window.confirm(t("Clear saved RSS activity for {name}?", { name }))) return;
  const status = row.querySelector(".feed-status");
  const list = row.querySelector(".feed-preview");
  const preview = action === "preview";
  status.textContent = t("Reading saved feed activity…");
  list.replaceChildren();
  for (const control of row.querySelectorAll(".preview-feed, .feed-activity, .clear-feed-activity")) {
    control.disabled = true;
  }
  try {
    if (action === "clear") {
      await api("/api/feeds/activity", { method: "DELETE", body: JSON.stringify({ name }) });
      status.textContent = t("Feed activity cleared.");
      return;
    }
    const route = preview ? "preview" : "activity";
    const { entries, truncated, unavailable_sources } = await api(`/api/feeds/${route}`, {
      method: "POST", body: JSON.stringify({ name }),
    });
    const sourceStatus = unavailable_sources ? ` ${unavailable_sources} feed source(s) unavailable.` : "";
    status.textContent = `${truncated ? "First " : ""}${entries.length} ${preview ? "feed entries" : "activity records"}.${sourceStatus}`;
    for (const { id, title, result, category, seen } of entries) {
      const outcome = result === "accepted" ? `Accepted for ${category}` : feedOutcomes[result];
      const entry = cell("li", `${title} · ${outcome}`);
      if (seen) entry.append(document.createTextNode(` · ${new Date(seen * 1000).toLocaleString()}`));
      if (preview) {
        const grab = cell("button", "Queue");
        grab.type = "button";
        grab.className = "neutral compact";
        grab.setAttribute("aria-label", `Queue ${title}`);
        grab.addEventListener("click", async () => {
          grab.disabled = true;
          try {
            await api("/api/feeds/grab", { method: "POST", body: JSON.stringify({ name, id }) });
            status.textContent = `Queued ${title}.`;
          } catch (error) {
            renderMessage(status, error);
            grab.disabled = false;
          }
        });
        entry.append(" ", grab);
      }
      list.append(entry);
    }
  } catch (error) {
    renderMessage(status, error);
  } finally {
    for (const control of row.querySelectorAll(".preview-feed, .feed-activity, .clear-feed-activity")) {
      control.disabled = false;
    }
  }
}

async function testWebhook(button, name, event) {
  const current = generation;
  button.disabled = true;
  try {
    await api("/api/webhooks/test", { method: "POST", body: JSON.stringify({ name, event: event || undefined }) });
    if (current === generation) notice(`Test delivered to ${name}.`);
  } catch (error) {
    if (current === generation) notice(error, true);
  } finally {
    button.disabled = false;
  }
}

function indexerApi(action, body) {
  return api(`/api/indexers/${action}`, { method: "POST", body: JSON.stringify(body) });
}

function addIndexer(indexer) {
  const row = listRow(byId("indexers"), "indexer", byId("add-indexer"), 8);
  const name = input(row, "indexer_name");
  if (!indexer) {
    input(row, "indexer_key").required = true;
    return name;
  }
  name.value = indexer.name;
  input(row, "indexer_endpoint").value = indexer.endpoint;
  input(row, "indexer_path").value = indexer.api_path;
  input(row, "indexer_notes").value = indexer.notes;
  input(row, "indexer_enabled").checked = indexer.enabled;
  const button = row.querySelector(".test-indexer");
  const status = row.querySelector(".indexer-capabilities");
  const list = row.querySelector(".indexer-categories");
  button.disabled = false;
  button.addEventListener("click", async () => {
    button.disabled = true;
    list.replaceChildren();
    status.textContent = t("Testing saved indexer…");
    try {
      const { operations, categories } = await indexerApi("caps", { name: indexer.name });
      for (const { id, name, children } of categories) {
        const item = cell("li", `${id} · ${name}`);
        if (children.length) {
          const subcategories = cell("ul");
          subcategories.append(...children.map(({ id, name }) => cell("li", `${id} · ${name}`)));
          item.append(subcategories);
        }
        list.append(item);
      }
      status.textContent = operations.length ? `Available operations: ${operations.join(", ")}` : "Indexer responded.";
    } catch (error) {
      renderMessage(status, error);
    } finally {
      button.disabled = false;
    }
  });
  return name;
}

function readIndexer(row) {
  return {
    name: input(row, "indexer_name").value.trim(),
    endpoint: input(row, "indexer_endpoint").value.trim(),
    api_path: input(row, "indexer_path").value.trim(),
    api_key: input(row, "indexer_key").value,
    notes: input(row, "indexer_notes").value.trim(),
    enabled: input(row, "indexer_enabled").checked,
  };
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

const notificationEvents = {
  service_ready: "Service ready", job_added: "Job added", paused: "Downloads paused or resumed",
  processing: "Post-processing started", completed: "Download completed", failed: "Download failed",
  storage_limit: "Storage limit", quota: "Download quota", new_login: "New browser login",
  warning: "Service warning", error: "Service error", queue_drained: "Queue drained", rss: "RSS poll",
  other: "Operator message",
};

function addNotification(config) {
  const row = listRow(byId("notifications"), "notification", byId("add-notification"), 8);
  const name = input(row, "notification_name");
  const provider = input(row, "notification_kind");
  name.value = config?.name ?? "";
  provider.value = config?.kind ?? "email";
  input(row, "notification_enabled").checked = config?.enabled ?? true;
  input(row, "notification_categories").value = config?.categories.join(", ") ?? "";
  for (const field of ["from", "to", "account", "device", "emergency_retry", "emergency_expire"]) {
    if (config?.[field] !== undefined) {
      input(row, `notification_${field}`).value = Array.isArray(config[field])
        ? config[field].join(", ") : config[field];
    }
  }
  const group = row.querySelector(".notification-events .form-grid");
  for (const [event, labelText] of Object.entries(notificationEvents)) {
    const label = cell("label", labelText);
    const select = cell("select");
    select.name = `notification_event_${event}`;
    select.append(...Object.entries({
      off: "Off", lowest: "Lowest", low: "Low", normal: "Normal", high: "High", urgent: "Urgent",
    }).map(([, label], index) => new Option(label, index - 3)));
    select.value = config?.events[event] ?? -3;
    label.append(select);
    group.append(label);
  }
  const syncProvider = () => {
    for (const label of row.querySelectorAll("[data-providers]")) {
      label.hidden = !label.dataset.providers.split(" ").includes(provider.value);
      label.querySelector("input").disabled = label.hidden;
    }
  };
  provider.addEventListener("change", syncProvider);
  syncProvider();
  const test = row.querySelector(".test-notification");
  test.disabled = !config;
  if (config) {
    test.addEventListener("click", async () => {
      const status = row.querySelector(".notification-status");
      test.disabled = true;
      try {
        await api("/api/notifications/test", { method: "POST", body: JSON.stringify({ name: config.name }) });
        status.textContent = t("Test delivered.");
      } catch (error) {
        renderMessage(status, error);
      } finally {
        test.disabled = false;
      }
    });
  }
  return name;
}

function readNotification(row) {
  const value = (key) => input(row, `notification_${key}`).value.trim();
  const target = {
    name: value("name"), kind: value("kind"), enabled: input(row, "notification_enabled").checked,
    categories: commaList(value("categories")),
    events: Object.fromEntries(Object.keys(notificationEvents)
      .map((event) => [event, Number(value(`event_${event}`))]).filter(([, priority]) => priority !== -3)),
  };
  for (const label of row.querySelectorAll("[data-providers]:not([hidden])")) {
    const field = label.querySelector("input");
    const key = field.name.slice("notification_".length);
    target[key] = field.type === "number" ? Number(field.value) : field.value.trim();
  }
  if (target.kind === "email") target.to = commaList(target.to);
  return target;
}

function fillIntegrations(config) {
  renderCategoryRules(config.category_rules);
  settings.elements.reject_duplicates.checked = config.reject_duplicates;
  settings.elements.clear_passwords.checked = false;
  settings.elements.feed_poll_minutes.value = config.feed_poll_minutes;
  settings.elements.enable_nzbsearch.checked = config.enable_nzbsearch;
  byId("indexer-search").querySelector('button[type="submit"]').disabled = !config.enable_nzbsearch;
  settings.elements.inbox_prefix.value = config.inbox?.prefix ?? "";
  settings.elements.inbox_minutes.value = config.inbox?.minutes ?? 15;
  categoryOptions(settings.elements.inbox_category, config.inbox?.category);
  byId("scan-inbox").disabled = !config.inbox;
  byId("passwords").replaceChildren();
  byId("add-password").disabled = false;
  byId("password-count").textContent = config.password_count
    ? `${config.password_count} saved. Enter a new list to replace them.`
    : "Passwords are tried after the NZB password.";
  for (const [type, items] of [["feed", config.feeds], ["webhook", config.webhooks]]) {
    byId(`${type}s`).replaceChildren();
    byId(`add-${type}`).disabled = false;
    for (const item of items) addIntegration(type, item);
  }
  byId("notifications").replaceChildren();
  byId("add-notification").disabled = false;
  for (const target of config.notifications) addNotification(target);
  byId("indexers").replaceChildren();
  byId("add-indexer").disabled = false;
  for (const indexer of config.indexers) addIndexer(indexer);
  byId("poll-feeds").disabled = !config.feeds.some((feed) => feed.enabled);
}

settings.elements.categories.addEventListener("change", () => renderCategoryRules(readCategoryRules()));
byId("add-schedule").addEventListener("click", () => addSchedule().focus());
byId("add-action").addEventListener("click", () => addScheduledAction().focus());
byId("add-feed").addEventListener("click", () => addIntegration("feed").focus());
byId("add-notification").addEventListener("click", () => addNotification().focus());
byId("add-indexer").addEventListener("click", () => addIndexer().focus());
byId("add-webhook").addEventListener("click", () => addIntegration("webhook").focus());
byId("add-password").addEventListener("click", (event) => {
  const row = listRow(byId("passwords"), "password", event.currentTarget, 16);
  input(row, "archive_password").focus();
});
byId("scan-inbox").addEventListener("click", async ({ currentTarget: button }) => {
  const status = byId("inbox-status");
  button.disabled = true;
  try {
    await api("/api/inbox/scan", { method: "POST" });
    status.textContent = t("Inbox scan scheduled.");
  } catch (error) {
    renderMessage(status, error);
  } finally {
    button.disabled = false;
  }
});

byId("poll-feeds").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  const current = generation;
  button.disabled = true;
  try {
    await api("/api/feeds/poll", { method: "POST" });
    if (current === generation) notice("RSS poll scheduled.");
  } catch (error) {
    if (current === generation) notice(error, true);
  } finally {
    if (current === generation) button.disabled = false;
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

document.querySelector(".skip-link").addEventListener("click", (event) => {
  const heading = document.querySelector("main > section:not([hidden]) h1");
  if (heading) {
    event.preventDefault();
    heading.focus();
  }
});

byId("lock").addEventListener("click", lock);
window.addEventListener("hashchange", () => showPage(true));
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "visible") refresh();
});
