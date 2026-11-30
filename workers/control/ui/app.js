const byId = (id) => document.getElementById(id);
const tabs = ["queue", "history", "benchmarks", "settings"];
const unlock = byId("unlock");
const add = byId("add");
const settings = byId("settings-form");
const speed = byId("speed-form");
const editor = byId("job-editor");
const editForm = byId("job-edit-form");
const date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
let key = "";
let generation = 0;
let refreshing = false;
let data;
let serverCount = 0;
let editing;
let benchmarksRefreshing = false;
let benchmarksUpdated = 0;

function notice(text, error = false) {
  const element = byId("notice");
  element.textContent = text;
  element.toggleAttribute("data-error", error);
}

async function api(path, { method = "GET", body } = {}) {
  const headers = new Headers({ "X-API-Key": key });
  if (typeof body === "string") headers.set("Content-Type", "application/json");
  const response = await fetch(path, { method, body, headers, cache: "no-store" });
  const result = await response.json();
  if (!response.ok || result.status === false) {
    throw new Error(result.error || "The request failed.");
  }
  return result;
}

function mode(params, options = {}) {
  return api(`/api?${new URLSearchParams(params)}`, options);
}

function showPage(focus = false) {
  const hash = location.hash.slice(1);
  const page = tabs.includes(hash) ? hash : "queue";
  for (const id of tabs) {
    byId(id).hidden = !key || id !== page;
    const link = document.querySelector(`a[href="#${id}"]`);
    if (id === page) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (key && page === "benchmarks") loadBenchmarks();
  if (focus && key && hash !== "main") byId(`${page}-heading`).focus();
}

function lock() {
  generation += 1;
  key = "";
  data = undefined;
  settings.reset();
  add.reset();
  speed.reset();
  benchmarksUpdated = 0;
  byId("benchmark-result").textContent = "";
  if (editor.open) editor.close();
  toggleSource();
  for (const id of ["servers", "category-rules", "feeds", "passwords", "webhooks", "schedules"]) {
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
      if (current === generation) notice(error.message, true);
    } finally {
      button.disabled = false;
    }
  });
}

submit(unlock, async () => {
  key = byId("api-key").value;
  try {
    const [jobs, config] = await Promise.all([api("/api/jobs"), api("/api/settings")]);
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
  button.textContent = text;
  button.dataset.action = action;
  button.setAttribute("aria-label", `${text} ${job.name}`);
  return button;
}

function jobAction(text, action, job, history) {
  const button = jobButton(text, action, job);
  button.addEventListener("click", async () => {
    button.disabled = true;
    try {
      const target = action === "retry" ? "retry" : history ? "history" : "queue";
      await mode({ mode: target, name: action, value: job.id }, { method: "POST" });
      await refresh();
      if (!button.isConnected && document.activeElement === document.body) {
        byId(history ? "history-heading" : "queue-heading").focus();
      }
    } catch (error) {
      notice(error.message, true);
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
};

function editJob(field, job) {
  const action = editActions[field];
  const button = jobButton(action.label, field, job);
  button.addEventListener("click", () => {
    editing = { job, field, action };
    byId("job-editor-heading").textContent = `${action.label} · ${job.name}`;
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
      const categories = [...byId("category").options].map((option) => option.value).filter((name) => name !== "*");
      if (job.category && !categories.includes(job.category)) categories.push(job.category);
      control.replaceChildren(new Option("Default", ""), ...categories.map((name) => new Option(name, name)));
    }
    control.value = field === "processing" ? job.post_processing : field === "password" ? "" : job[field];
    editor.showModal();
  });
  return button;
}

byId("close-editor").addEventListener("click", () => editor.close());
editor.addEventListener("close", () => {
  const edit = editing;
  editing = undefined;
  byId("job-password").value = "";
  if (edit && key && document.activeElement === document.body) {
    const section = edit.job.state === "failed" ? "history" : "queue";
    const row = [...byId(`${section}-rows`).rows].find((row) => row.dataset.id === edit.job.id);
    (row?.querySelector(`[data-action="${edit.field}"]`) || byId(`${section}-heading`)).focus();
  }
});
editForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  const edit = editing;
  const { job, field, action } = edit;
  const button = event.submitter;
  const value2 = byId(`job-${field}`).value;
  const params = { mode: action.mode, value: job.id, value2 };
  if (action.name) params.name = action.name;
  button.disabled = true;
  byId("job-edit-notice").textContent = "";
  try {
    if (field === "password") {
      await api("/api/jobs/retry", { method: "POST", body: JSON.stringify({ id: job.id, password: value2 }) });
    } else {
      await mode(params, { method: "POST" });
    }
    if (editing === edit && editor.open) editor.close();
    await refresh();
  } catch (error) {
    if (editing === edit && editor.open) byId("job-edit-notice").textContent = error.message;
  } finally {
    button.disabled = false;
  }
});

function jobRow(job, history, paused) {
  const row = document.createElement("tr");
  row.dataset.id = job.id;
  const title = cell("th", job.name);
  const category = cell("small", job.category);
  title.append(category);
  const state = job.state === "active" && paused ? "paused" : job.state;
  const status = cell("td", `${state[0].toUpperCase()}${state.slice(1)}`);
  status.className = "status";
  status.dataset.state = state;
  const detail = cell("td");
  const actions = cell("td");
  actions.className = "actions";
  if (history) {
    if (job.output || job.failure) title.append(cell("small", job.failure || job.output));
    if (job.finished) detail.textContent = date.format(job.finished * 1000);
    if (job.state === "failed") actions.append(jobAction("Retry", "retry", job, true), editJob("password", job));
    actions.append(jobAction("Hide", "delete", job, true));
  } else {
    status.append(cell("small", job.phase));
    const meter = document.createElement("progress");
    meter.max = 100;
    meter.value = Math.floor(job.done_bytes / Math.max(1, job.bytes) * 100);
    meter.setAttribute("aria-label", `${job.name} progress`);
    const progress = cell("div", `${meter.value}%`);
    progress.className = "progress";
    progress.prepend(meter);
    detail.append(progress);
    if (["queued", "paused"].includes(job.state)) {
      actions.append(editJob("name", job), editJob("category", job));
      if (!job.running && !job.started) actions.append(editJob("processing", job));
    }
    if (["queued", "active", "paused"].includes(job.state)) {
      if (job.phase === "Waiting for archive password") {
        if (!job.running) actions.append(editJob("password", job));
      } else {
        if (job.phase !== "Waiting for extension policy") actions.append(editJob("priority", job));
        const action = job.state === "paused" ? "resume" : "pause";
        if (job.phase !== "Waiting for extension policy" || !job.running) {
          actions.append(jobAction(action === "pause" ? "Pause" : "Resume", action, job, false));
        }
      }
      actions.append(jobAction("Cancel", "delete", job, false));
    }
  }
  row.append(title, status, detail, actions);
  return row;
}

function renderRows(id, jobs, history, paused) {
  const body = byId(id);
  const focus = document.activeElement;
  const focusedId = body.contains(focus) ? focus.closest("tr")?.dataset.id : null;
  const action = focusedId && focus.dataset.action;
  const rows = jobs.map((job) => jobRow(job, history, paused));
  if (rows.length === 0) {
    const row = document.createElement("tr");
    const empty = cell("td", history ? "No finished downloads yet." : "The queue is empty.");
    empty.colSpan = 4;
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

function render(jobs) {
  if (!data || data.paused !== jobs.paused || JSON.stringify(data.queue) !== JSON.stringify(jobs.queue)) {
    renderRows("queue-rows", jobs.queue, false, jobs.paused);
  }
  if (!data || JSON.stringify(data.history) !== JSON.stringify(jobs.history)) {
    renderRows("history-rows", jobs.history, true, false);
  }
  data = jobs;
  byId("active-count").textContent = jobs.queue.filter((job) => job.state === "active" && !jobs.paused).length;
  byId("waiting-count").textContent = jobs.queue.filter((job) => job.state === "queued" || job.state === "paused").length;
  byId("complete-count").textContent = jobs.history.filter((job) => job.state === "completed").length;
  byId("queue-pause").textContent = jobs.paused ? "Resume queue" : "Pause queue";
  const { bandwidth } = jobs;
  const cap = bandwidth.bytes_per_second ? `${number(bandwidth.bytes_per_second / 1024)} KiB/s` : "Unlimited";
  const schedule = { pause: "Schedule paused", throttle: "Schedule limiting speed", resume: "Schedule restored baseline" };
  byId("live-bandwidth").textContent = [bandwidth.paused ? "Downloads paused by schedule" : cap,
    bandwidth.paused ? "" : schedule[bandwidth.schedule]].filter(Boolean).join(" · ");
  byId("access-status").textContent = jobs.access === "verified" ? "Verified" : "Local development bypass";
}

async function refresh() {
  if (!key || refreshing) return;
  const current = generation;
  refreshing = true;
  try {
    const jobs = await api("/api/jobs");
    if (current === generation) {
      render(jobs);
      if (!byId("benchmarks").hidden && Date.now() - benchmarksUpdated > 30_000) loadBenchmarks();
    }
  } catch (error) {
    if (current === generation) notice(error.message, true);
  } finally {
    refreshing = false;
  }
}

byId("queue-pause").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  button.disabled = true;
  try {
    await mode({ mode: data.paused ? "resume" : "pause" }, { method: "POST" });
    await refresh();
  } catch (error) {
    notice(error.message, true);
  } finally {
    button.disabled = false;
  }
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
}

add.addEventListener("change", toggleSource);
submit(add, async () => {
  const form = new FormData(add);
  const params = { cat: form.get("cat"), priority: form.get("priority"), pp: form.get("pp") };
  if (form.get("source") === "url") {
    await mode({ ...params, mode: "addurl", name: form.get("url") }, {
      method: "POST", body: JSON.stringify({ password: form.get("password") }),
    });
  } else {
    await mode({ ...params, mode: "addfile" }, { method: "POST", body: form });
  }
  add.reset();
  toggleSource();
  notice("NZB added to the queue.");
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
  const item = byId("server-template").content.cloneNode(true).firstElementChild;
  const get = (name) => item.querySelector(`[name="${name}"]`);
  const radios = [...item.querySelectorAll('input[type="radio"]')];
  const proxy = item.querySelector(".proxy");
  serverCount += 1;
  for (const radio of radios) {
    radio.name = `transport-${serverCount}`;
    radio.checked = radio.value === (server?.transport.mode ?? "direct_tls");
  }
  if (server) {
    get("host").value = server.host;
    get("port").value = server.port;
    get("connections").value = server.connections;
    get("tier").value = server.tier;
    get("rate").value = Math.floor(server.bytes_per_second / 1024);
    get("username").value = server.login.username;
    if (server.transport.mode === "socks5") {
      get("proxy_host").value = server.transport.proxy.host;
      get("proxy_port").value = server.transport.proxy.port;
      get("proxy_username").value = server.transport.proxy.login.username;
    }
  }
  function toggleProxy() {
    proxy.hidden = radios.find((radio) => radio.checked).value !== "socks5";
    proxy.disabled = proxy.hidden;
  }
  item.querySelector(".mode").addEventListener("change", toggleProxy);
  item.querySelector(".remove-server").addEventListener("click", () => {
    const next = item.nextElementSibling || item.previousElementSibling;
    item.remove();
    showServerEmpty();
    (next?.querySelector('input[name="host"]') || byId("add-server")).focus();
  });
  toggleProxy();
  byId("servers").append(item);
  showServerEmpty();
  return get("host");
}

function fillSettings(config) {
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
  byId("schedules").replaceChildren();
  byId("add-schedule").disabled = false;
  for (const schedule of config.bandwidth_schedules) addSchedule(schedule);
  fillIntegrations(config);
  fillOutput(config.output);
  const category = byId("category");
  const selected = category.value;
  category.replaceChildren(new Option("Default", "*"), ...config.categories.map((name) => new Option(name, name)));
  if ([...category.options].some((option) => option.value === selected)) category.value = selected;
}

settings.addEventListener("change", toggleDestination);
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
      tier: +val("tier"),
      bytes_per_second: +val("rate") * 1024, transport,
      login: { username: val("username"), password: val("password") },
    };
  });
  const config = {
    servers, destination, completed_path: fields.get("completed_path").trim(),
    categories: categoryNames(),
    category_rules: readCategoryRules(),
    global_bytes_per_second: Math.round(+fields.get("global_bandwidth") * 1024),
    bandwidth_schedules: [...byId("schedules").children].map(readSchedule),
    reject_duplicates: fields.has("reject_duplicates"),
    output: readOutput(),
    feeds: [...byId("feeds").children].map(readFeed),
    webhooks: [...byId("webhooks").children].map(readWebhook),
  };
  const passwords = fields.getAll("archive_password").filter(Boolean);
  if (fields.has("clear_passwords") && passwords.length) {
    throw new Error("Clear saved passwords or enter a replacement list.");
  }
  if (fields.has("clear_passwords") || passwords.length) config.passwords = passwords;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(config) });
  fillSettings(await api("/api/settings"));
  notice("Settings saved.");
});

function input(row, name) {
  return row.querySelector(`[name="${name}"]`);
}

function template(name) {
  return byId(`${name}-template`).content.cloneNode(true).firstElementChild;
}

const outputOptions = [
  "extension_mode", "unwanted_action", "collision", "password_action", "max_folder_bytes",
  "unwanted_extensions", "cleanup_extensions", "rename_ignore_extensions",
  "ignore_samples", "deobfuscate", "flat", "collapse_folders", "replace_spaces",
  "replace_underscores", "replace_dots", "ascii_names", "download_all_parity", "keep_parity",
  "direct_unpack", "unpack_rar", "unpack_7z",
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
  return input(row, "sorter_kind");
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
    report.textContent = error.message;
  } finally {
    button.disabled = false;
  }
});

function categoryNames() {
  return [...new Set(settings.elements.categories.value.split(",").map((value) => value.trim()).filter(Boolean))];
}

function readCategoryRules() {
  return Object.fromEntries([...byId("category-rules").children].map((row) => [
    row.dataset.category,
    { priority: +input(row, "rule_priority").value, directory: input(row, "rule_directory").value.trim() },
  ]));
}

function categoryOptions(select, value) {
  select.replaceChildren(new Option("Default", ""), ...categoryNames().map((name) => new Option(name, name)));
  if ([...select.options].some((option) => option.value === value)) select.value = value;
}

function renderCategoryRules(rules) {
  const rows = categoryNames().map((name) => {
    const row = template("category-rule");
    const rule = Object.hasOwn(rules, name) ? rules[name] : undefined;
    row.dataset.category = name;
    row.querySelector("legend").textContent = name;
    input(row, "rule_priority").value = rule?.priority ?? 0;
    input(row, "rule_directory").value = rule?.directory ?? "";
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

function addSchedule(schedule = {}) {
  const row = listRow(byId("schedules"), "schedule", byId("add-schedule"), 32);
  const action = input(row, "schedule_action");
  const rate = input(row, "schedule_rate");
  const days = [...row.querySelectorAll('[name="schedule_day"]')];
  for (const day of days) day.checked = schedule.days?.includes(+day.value) ?? true;
  action.value = schedule.action ?? "throttle";
  input(row, "start_hour").value = schedule.start_hour ?? 0;
  input(row, "end_hour").value = schedule.end_hour ?? 24;
  rate.value = schedule.bytes_per_second ? schedule.bytes_per_second / 1024 : "";
  const toggleRate = () => {
    rate.disabled = action.value !== "throttle";
    rate.closest("label").hidden = rate.disabled;
  };
  action.addEventListener("change", toggleRate);
  toggleRate();
  return days[0];
}

function readSchedule(row) {
  return {
    days: [...row.querySelectorAll('[name="schedule_day"]:checked')].map((day) => +day.value),
    start_hour: +input(row, "start_hour").value,
    end_hour: +input(row, "end_hour").value,
    action: input(row, "schedule_action").value,
    bytes_per_second: input(row, "schedule_rate").disabled ? 0 : Math.round(+input(row, "schedule_rate").value * 1024),
  };
}

function addFilter(list, addButton, filter = {}) {
  const row = listRow(list, "filter", addButton, 16, 1);
  input(row, "filter_action").value = filter.action || "accept";
  input(row, "include").value = filter.include || "";
  input(row, "exclude").value = filter.exclude || "";
  for (const name of ["title_pattern", "category_pattern", "min_bytes", "max_bytes"]) {
    input(row, name).value = filter[name] ?? "";
  }
  categoryOptions(input(row, "feed_category"), filter.category);
  return input(row, "filter_action");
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
    const rules = row.querySelector(".feed-filters");
    const button = row.querySelector(".add-filter");
    for (const filter of existing?.filters || [{}]) addFilter(rules, button, filter);
    button.addEventListener("click", () => addFilter(rules, button).focus());
  } else {
    input(row, "completed").checked = existing?.completed ?? true;
    input(row, "failed").checked = existing?.failed ?? true;
    input(row, "webhook_clear_secret").disabled = !existing;
    const test = row.querySelector(".test-webhook");
    test.disabled = !existing;
    if (existing) {
      test.setAttribute("aria-label", `Test saved webhook ${existing.name}`);
      test.addEventListener("click", () => testWebhook(test, existing.name));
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
  return {
    ...integrationFields(row),
    filters: [...row.querySelector(".feed-filters").children].map((filter) => ({
      action: input(filter, "filter_action").value,
      include: input(filter, "include").value.trim(),
      exclude: input(filter, "exclude").value.trim(),
      title_pattern: input(filter, "title_pattern").value,
      category_pattern: input(filter, "category_pattern").value,
      min_bytes: input(filter, "min_bytes").value === "" ? null : input(filter, "min_bytes").valueAsNumber,
      max_bytes: input(filter, "max_bytes").value === "" ? null : input(filter, "max_bytes").valueAsNumber,
      category: input(filter, "feed_category").value,
    })),
  };
}

function readWebhook(row) {
  const secret = input(row, "webhook_secret").value;
  const clear = input(row, "webhook_clear_secret").checked;
  if (clear && secret) throw new Error("Remove the saved signing secret or enter a replacement.");
  return {
    ...integrationFields(row),
    completed: input(row, "completed").checked,
    failed: input(row, "failed").checked,
    secret: clear || secret ? secret : undefined,
  };
}

async function testWebhook(button, name) {
  const current = generation;
  button.disabled = true;
  try {
    await api("/api/webhooks/test", { method: "POST", body: JSON.stringify({ name }) });
    if (current === generation) notice(`Test delivered to ${name}.`);
  } catch (error) {
    if (current === generation) notice(error.message, true);
  } finally {
    button.disabled = false;
  }
}

function fillIntegrations(config) {
  renderCategoryRules(config.category_rules);
  settings.elements.reject_duplicates.checked = config.reject_duplicates;
  settings.elements.clear_passwords.checked = false;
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
  byId("poll-feeds").disabled = config.feeds.length === 0;
}

settings.elements.categories.addEventListener("change", () => renderCategoryRules(readCategoryRules()));
byId("add-schedule").addEventListener("click", () => addSchedule().focus());
byId("add-feed").addEventListener("click", () => addIntegration("feed").focus());
byId("add-webhook").addEventListener("click", () => addIntegration("webhook").focus());
byId("add-password").addEventListener("click", (event) => {
  const row = listRow(byId("passwords"), "password", event.currentTarget, 16);
  input(row, "archive_password").focus();
});
byId("poll-feeds").addEventListener("click", async () => {
  try {
    await api("/api/feeds/poll", { method: "POST" });
    notice("RSS poll scheduled.");
  } catch (error) {
    notice(error.message, true);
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
    if (current === generation) byId("benchmark-status").textContent = error.message;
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
  output.textContent = "Running benchmark…";
  try {
    const result = await api("/api/benchmarks/run", { method: "POST" });
    if (current !== generation) return;
    const throughput = result.throughput_mb_s == null ? "" : ` · ${number(result.throughput_mb_s)} MB/s`;
    output.textContent = `Verified ${result.decoded_bytes / 1024 ** 2} MiB in ${number(result.elapsed_ms)} ms${throughput} · R2 operations ${dollars.format(result.r2_usd_per_gb)}/GB`;
  } catch (error) {
    if (current === generation) output.textContent = error.message;
  } finally {
    button.disabled = false;
  }
});

byId("lock").addEventListener("click", lock);
window.addEventListener("hashchange", () => showPage(true));
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "visible") refresh();
});
setInterval(() => {
  if (document.visibilityState === "visible") refresh();
}, 3000);
