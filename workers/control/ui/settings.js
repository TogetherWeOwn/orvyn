export function createSettingsPanel({
  api, applyConfig, applyDashboardPreferences, browserPreferences, byId, cell, formatSize,
  getSettings, indexerApi, localize, mode, notice, number, refresh, renderMessage,
  localPreferencesKey, session, submit, t,
}) {
  const settings = byId("settings-form");
  const dashboard = byId("dashboard-preferences");
  const renameCategory = byId("rename-category");
  let serverCount = 0;
  let admin;
  let panelRequest = 0;
  let panelUpdated = 0;
  let orphanCursor;
  let orphanRequest = 0;

  function fillDashboardPreferences() {
    const local = browserPreferences();
    const browser = dashboard.elements.scope.value === "browser";
    for (const [field, value] of Object.entries(browser && local ? local : session.sharedPreferences)) {
      const control = dashboard.elements[field];
      if (control.type === "checkbox") control.checked = value;
      else control.value = value;
    }
    updateDashboardSave();
    byId("dashboard-use-shared").hidden = !local;
  }

  function updateDashboardSave() {
    dashboard.querySelector('button[type="submit"]').disabled =
      dashboard.elements.scope.value === "shared" && Boolean(admin?.settings_locked);
  }

  function syncDashboardPreferences() {
    dashboard.elements.scope.value = browserPreferences() ? "browser" : "shared";
    fillDashboardPreferences();
  }

  dashboard.elements.scope.addEventListener("change", fillDashboardPreferences);
  submit(dashboard, async () => {
    const current = session.generation;
    const next = Object.fromEntries(Object.keys(session.sharedPreferences).map((field) => {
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
        headers: { "X-Settings-Revision": session.revision },
        readHeaders: (headers) => {
          if (current === session.generation) session.revision = headers.get("x-settings-revision");
        },
      });
      if (current !== session.generation) return;
      session.sharedPreferences = next;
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

  function fill(config) {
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
  }

  submit(renameCategory, async () => {
    const current = session.generation;
    const fields = new FormData(renameCategory);
    await api("/api/categories/rename", {
      method: "POST", body: JSON.stringify(Object.fromEntries(fields)), headers: { "X-Settings-Revision": session.revision },
    });
    if (current !== session.generation) return;
    renameCategory.reset();
    await reloadSettings();
    await refresh();
    if (current === session.generation) notice("Category and existing jobs renamed.");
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
    const current = session.generation;
    await api("/api/settings", { method: "PUT", body: JSON.stringify(config), headers: { "X-Settings-Revision": session.revision } });
    if (current !== session.generation) return;
    await reloadSettings();
    if (current === session.generation) notice("Settings saved.");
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
    updateDashboardSave();
    const verified = status.access === "verified";
    byId("admin-access").textContent = verified ? `Cloudflare Access verified · ${status.role}` : "Local development access";
    byId("access-logout").hidden = !verified;
    byId("settings-fields").disabled = status.settings_locked;
    byId("settings-lock-status").textContent = status.settings_locked
      ? "Settings edits and restores are locked. Scheduled actions continue to run."
      : "Settings edits are enabled.";
    byId("backup-status").textContent = status.backup_at
      ? `Latest backup: ${session.date.format(status.backup_at * 1000)}. Backing up replaces this copy.`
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

  function renderServerStats(servers) {
    byId("server-stats-status").textContent = servers.length ? "" : t("No server activity recorded yet.");
    byId("server-stats").replaceChildren(...servers.map((server) => {
      const item = cell("li");
      item.append(cell("strong", `${server.host}:${server.port}`),
        cell("p", `${formatSize(server.bytes)} transferred · ${number(server.articles_ok)} received · ${number(server.articles_missing)} missing · ${number(server.errors)} errors`));
      return item;
    }));
  }

  function renderMediaClient({ api_path, completed_path, categories }) {
    const base = api_path.slice(0, -"/api".length);
    const mappings = cell("ul");
    for (const { name, dir } of categories) {
      mappings.append(cell("li", `${name === "*" ? t("Default") : name} → ${dir}`));
    }
    byId("media-client").replaceChildren(
      cell("p", t("Host {host} · Port {port} · API {api}", {
        host: location.hostname, port: location.port || "443", api: api_path,
      })),
      cell("p", base ? t("URL base {base}", { base }) : t("Leave the URL base empty.")),
      cell("p", t("Completed path {path}", { path: completed_path })),
      cell("p", t("Categories and destination folders")), mappings,
    );
  }

  async function load(includeMedia = true) {
    const request = ++panelRequest;
    panelUpdated = Date.now();
    const [status, stats, media] = await Promise.allSettled([
      api("/api/admin"), api("/api/server-stats"), includeMedia && api("/api/media-client"),
    ]);
    if (request !== panelRequest || byId("settings").hidden) return;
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
    const current = session.generation;
    const config = await getSettings();
    if (current !== session.generation) return;
    applyConfig(config);
    fill(config);
    await load();
  }

  function adminAction(id, action) {
    const button = byId(id);
    button.addEventListener("click", async () => {
      const current = session.generation;
      button.disabled = true;
      try {
        const message = await action(current);
        if (message && current === session.generation) notice(message);
      } catch (error) {
        if (current === session.generation) notice(error, true);
      } finally {
        if (current === session.generation) {
          button.disabled = id === "restore-settings" && (!admin?.backup_at || admin?.settings_locked);
        }
      }
    });
  }

  adminAction("settings-reload", async () => {
    await reloadSettings();
    return "Settings reloaded.";
  });
  adminAction("backup-settings", async (current) => {
    if (admin?.backup_at && !window.confirm(t("Replace the existing settings backup?"))) return;
    await api("/api/admin/backup", { method: "POST" });
    if (current === session.generation) await load();
    return "Settings backed up.";
  });
  adminAction("restore-settings", async (current) => {
    if (!window.confirm(t("Replace the saved settings with the latest backup?"))) return;
    await api("/api/admin/restore", { method: "POST" });
    if (current === session.generation) await reloadSettings();
    return "Settings restored.";
  });
  adminAction("quota-reset", async (current) => {
    await api("/api/admin/quota/reset", { method: "POST" });
    if (current === session.generation) await load();
    return "Transfer quota reset.";
  });
  for (const [id, endpoint, field] of [
    ["settings-lock", "settings-lock", "settings_locked"],
    ["post-processing-pause", "post-processing-pause", "post_processing_paused"],
    ["quota-toggle", "quota", "quota_enabled"],
  ]) {
    adminAction(id, async (current) => {
      await api(`/api/admin/${endpoint}`, { method: "PUT", body: JSON.stringify({ enabled: !admin[field] }) });
      if (current === session.generation) await load();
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
      const current = session.generation;
      const lockButton = byId("lock");
      lockButton.disabled = true;
      try {
        const result = await api(`/api/admin/credentials/${scope}`, { method: "POST" });
        if (current !== session.generation) return;
        if (scope === "full") session.key = result.api_key;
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

  adminAction("revoke-submit-key", async (current) => {
    if (!confirm(t("Revoke the current submit key?"))) return;
    await api("/api/admin/credentials/submit", { method: "DELETE" });
    if (current !== session.generation) return;
    byId("issued-key-field").hidden = true;
    byId("issued-key").value = "";
    return "Submit key revoked.";
  });

  const exportConfiguration = byId("export-configuration");
  submit(exportConfiguration, async () => {
    const current = session.generation;
    const passphrase = exportConfiguration.elements.passphrase.value;
    exportConfiguration.reset();
    const archive = await api("/api/admin/configuration/export", {
      method: "POST", body: JSON.stringify({ passphrase }),
    });
    if (current !== session.generation) return;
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
    const current = session.generation;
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
    if (current !== session.generation) return;
    await api("/api/admin/configuration/import", {
      method: "POST", body: JSON.stringify({ passphrase, archive }),
    });
    if (current !== session.generation) return;
    await reloadSettings();
    if (current === session.generation) notice("Configuration imported.");
  });

  adminAction("load-admin-audit", async () => {
    const current = session.generation;
    const { records } = await api("/api/admin/audit");
    if (current !== session.generation) return;
    byId("admin-audit").replaceChildren(...records.map(({ entry, verified }) => {
      const outcome = entry.outcome == null ? "outcome unavailable" : `HTTP ${entry.outcome}`;
      return cell("li", `${session.date.format(entry.created_ms)} · ${entry.action.replaceAll("_", " ")} · ${outcome} · ${verified ? "signature verified" : "signature invalid"}`);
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
    const current = session.generation;
    button.disabled = true;
    try {
      await api("/api/webhooks/test", { method: "POST", body: JSON.stringify({ name, event: event || undefined }) });
      if (current === session.generation) notice(`Test delivered to ${name}.`);
    } catch (error) {
      if (current === session.generation) notice(error, true);
    } finally {
      button.disabled = false;
    }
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
    const current = session.generation;
    button.disabled = true;
    try {
      await api("/api/feeds/poll", { method: "POST" });
      if (current === session.generation) notice("RSS poll scheduled.");
    } catch (error) {
      if (current === session.generation) notice(error, true);
    } finally {
      if (current === session.generation) button.disabled = false;
    }
  });

  function reset() {
    admin = undefined;
    panelRequest += 1;
    panelUpdated = 0;
    clearOrphanList();
    byId("initial-setup").hidden = true;
    byId("issued-key-field").hidden = true;
    byId("issued-key").value = "";
    byId("access-logout").hidden = true;
    byId("settings-fields").disabled = false;
    for (const form of [settings, dashboard, renameCategory, exportConfiguration, importConfiguration]) form.reset();
    for (const id of ["server-stats", "server-stats-status", "admin-access", "admin-audit",
      "settings-lock-status", "backup-status", "quota-status", "media-client", "servers",
      "category-rules", "feeds", "indexers", "passwords", "webhooks", "schedules", "scheduled-actions",
      "notifications", "sorters"]) byId(id).replaceChildren();
    renameCategory.elements.from.replaceChildren();
    for (const id of ["settings-lock", "backup-settings", "restore-settings", "post-processing-pause", "quota-toggle", "quota-reset"]) {
      byId(id).disabled = true;
    }
  }

  function refreshPanel() {
    if (!byId("settings").hidden && Date.now() - panelUpdated > 15_000) load(false);
  }

  return { fill, load, refreshPanel, reset, syncDashboardPreferences };
}
