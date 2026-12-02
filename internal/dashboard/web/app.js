import {
  APIClient,
  MAX_CHARTED,
  SSEParser,
  catalogCSV,
  chartSegments,
  csv,
  deadLetterVerdict,
  decimate,
  endpoint,
  format,
  formatCount,
  formatDuration,
  formatExact,
  isLiveRange,
  labelOf,
  latestHour,
  mergeStatistics,
  niceTicks,
  normalizeResult,
  queryParams,
  rangeById,
  rangeReaching,
  relativeTime,
  statisticsCSV,
  statisticsFor,
  tickDecimals,
  timeTickLabel,
  timeTicks,
  utc,
} from "./core.js";
import { DemoClient } from "./demo.js";
import { createDeadLetters } from "./deadletters.js";
import {
  $,
  $$,
  download,
  escape,
  fitTable,
  icon,
  notice,
  openDialog,
  timeAgo,
  toast,
} from "./ui.js";

const time = (value) =>
  new Intl.DateTimeFormat("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    timeZone: "UTC",
  }).format(new Date(value));
const shortTime = (value) =>
  new Intl.DateTimeFormat("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    timeZone: "UTC",
  }).format(new Date(value));

const views = {
  overview: {
    title: "Overview",
    description:
      "What you have, how fresh it is, and whether anything was lost.",
    sections: ["overview", "explorer"],
  },
  data: {
    title: "All data",
    description: "Every metric this workspace holds. Select one to chart it.",
    sections: ["data"],
  },
  explore: {
    title: "Explore",
    description:
      "Chart any metric over minutes or a year, and read every value behind the line.",
    sections: ["explorer"],
  },
  activity: {
    title: "Live activity",
    description: "Changes to the selected metric, as they are committed.",
    sections: ["activity"],
  },
  deadletters: {
    title: "Dead letters",
    description: "Batches that were accepted but could not be stored.",
    sections: ["deadletters"],
  },
  saved: {
    title: "Saved views",
    description: "Queries you kept, ready to run again.",
    sections: ["saved"],
  },
};

const state = {
  mode: "demo",
  client: new DemoClient(),
  metrics: [],
  result: null,
  settings: {
    metric: "http.request.duration_ms",
    aggregation: "p95",
    range: "1h",
    filters: {},
  },
  // Which series are charted, and the colour slot each one holds. A series
  // keeps its slot for as long as it stays charted, so a filter or a refresh
  // never repaints the lines that survive it.
  slots: new Map(),
  // The series the last result held, so the next one can tell a series that
  // has just arrived from one the reader chose to hide.
  known: new Set(),
  view: "overview",
  page: 0,
  table: "series",
  live: false,
  events: [],
  saved: [],
  session: 0,
  chart: null,
  cards: [],
  // Every statistic of every window in the current result, once asked for.
  stats: null,
  catalog: { search: "", kind: "", sort: "metric", direction: 1 },
  deadLetters: { status: "idle" },
};
let queryController,
  catalogController,
  streamController,
  // The position of the last live frame received. Reconnects inside one live
  // session resume from it; a fresh start clears it.
  streamCursor = "",
  queryVersion = 0,
  liveTimer,
  refreshTimer,
  cardController,
  cardVersion = 0,
  statsController,
  statsVersion = 0,
  lastRefresh = 0,
  pendingSharedView = null;
try {
  state.saved = JSON.parse(localStorage.getItem("fluxgate.views.v1") || "[]")
    .filter(
      (view) =>
        view &&
        typeof view.name === "string" &&
        view.name.length <= 80 &&
        view.settings &&
        ["demo", "api"].includes(view.mode),
    )
    .slice(0, 30);
} catch {
  state.saved = [];
}

$$(".close-dialog").forEach((button) =>
  button.addEventListener("click", () => button.closest("dialog").close()),
);
$$("dialog").forEach((dialog) =>
  dialog.addEventListener("click", (event) => {
    if (event.target === dialog) dialog.close();
  }),
);
$("#connection-dialog").addEventListener("close", () => {
  $("#api-key").value = "";
});
if (/Mac|iPhone|iPad/.test(navigator.platform || ""))
  $("#command-button kbd").textContent = "⌘ K";

// --- Views ------------------------------------------------------------------

function setView(view) {
  if (!views[view]) view = "overview";
  const previous = state.view;
  state.view = view;
  $("#page-title").textContent = views[view].title;
  $("#page-description").textContent = views[view].description;
  document.title = `${views[view].title} · Fluxgate console`;
  $$("[data-view]").forEach((button) => {
    if (button.dataset.view === view)
      button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  });
  for (const section of [
    "overview",
    "explorer",
    "data",
    "activity",
    "deadletters",
    "saved",
  ])
    $(`#${section}-section`).hidden = !views[view].sections.includes(section);
  // The address remembers the view, so a reload or a shared link lands on it.
  try {
    history.replaceState(
      null,
      "",
      view === "overview"
        ? location.pathname + location.search
        : `#view=${view}`,
    );
  } catch {
    /* Some embedded contexts forbid it; the view still changes. */
  }
  if (view === "activity" && !state.live) startLive();
  if (view === "deadletters") deadLetters.show();
  else if (previous === "deadletters") deadLetters.hide();
  renderSaved();
  renderActivity();
  renderData();
  if (!$("#explorer-section").hidden) renderChart();
}
$$("[data-view]").forEach((button) =>
  button.addEventListener("click", () => setView(button.dataset.view)),
);
$("#theme").addEventListener("click", () => {
  const current =
    document.documentElement.dataset.theme ||
    (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  const theme = current === "dark" ? "light" : "dark";
  document.documentElement.dataset.theme = theme;
  try {
    localStorage.setItem("fluxgate.dashboard.theme", theme);
  } catch {
    /* The choice then lasts for this visit only. */
  }
});

// --- Connection -------------------------------------------------------------

function updateConnection() {
  const demo = state.mode === "demo",
    connected = state.mode === "api";
  $("#demo-banner").hidden = !demo;
  $("#workspace-name").textContent = demo
    ? "Demo workspace"
    : connected
      ? "Connected workspace"
      : "Disconnected";
  $("#workspace-description").textContent = demo
    ? "Synthetic telemetry"
    : connected
      ? new URL(state.client.origin).host
      : "Reconnect to read data";
  $("#connection-summary").textContent = demo
    ? "Demo · no server connected"
    : connected
      ? "API connected · tenant scoped"
      : "No connection";
  $("#connection-dot").className = demo
    ? "dot demo"
    : connected
      ? "dot on"
      : "dot";
  $("#footer-mode").textContent = demo
    ? "Synthetic demo data"
    : connected
      ? "Your tenant’s API data"
      : "Disconnected";
  $("#connect").textContent = connected ? "Manage connection" : "Connect API";
  $("#saved-count").textContent = state.saved.length;
}
function showConnection() {
  $("#api-url").value =
    state.mode === "api"
      ? state.client.origin
      : location.hostname.endsWith("vercel.app")
        ? ""
        : location.origin;
  $("#connection-error").textContent = "";
  openDialog("#connection-dialog");
}
["#connect", "#demo-connect", "#workspace-switch"].forEach((id) =>
  $(id).addEventListener("click", showConnection),
);

function resetSession(client, mode) {
  stopLive();
  queryController?.abort();
  catalogController?.abort();
  cardController?.abort();
  statsController?.abort();
  if (state.client instanceof APIClient) state.client.token = "";
  state.session++;
  queryVersion++;
  cardVersion++;
  statsVersion++;
  state.stats = null;
  document.body.classList.remove("loading");
  $("#query-form button[type=submit]").disabled = false;
  state.client = client;
  state.mode = mode;
  state.result = null;
  state.metrics = [];
  state.events = [];
  state.cards = [];
  state.slots.clear();
  state.known.clear();
  state.settings.filters = {};
  state.settings.metric = "";
  notice($("#global-notice"), "");
  notice($("#query-notice"), "");
  deadLetters.reset();
  updateConnection();
  renderChart();
  renderActivity();
  renderCards([]);
  renderHealth();
  renderData();
}
$("#connection-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = $("#connection-submit");
  button.disabled = true;
  button.textContent = "Connecting…";
  $("#connection-error").textContent = "";
  let candidate;
  try {
    const origin = endpoint($("#api-url").value.trim(), location.origin),
      token = $("#api-key").value.trim();
    if (!/^fxg_[^\s]+$/.test(token))
      throw new Error("Enter a Fluxgate API key beginning with fxg_.");
    candidate = new APIClient(origin, token);
    const catalog = await candidate.metrics();
    validateCatalog(catalog);
    if (!$("#connection-dialog").open) {
      candidate.token = "";
      return;
    }
    resetSession(candidate, "api");
    $("#connection-dialog").close();
    if (pendingSharedView) {
      state.settings = pendingSharedView;
      pendingSharedView = null;
    }
    applyCatalog(catalog);
    setView("overview");
    deadLetters.start();
    await runQuery();
    loadCards();
    toast("Connected. Queries are scoped to your API key’s tenant.");
  } catch (error) {
    if (candidate) candidate.token = "";
    $("#connection-error").textContent =
      error.name === "TypeError"
        ? "Connection failed. Check the URL, TLS, and QUERY_ALLOWED_ORIGINS on your query service."
        : error.message;
  } finally {
    button.disabled = false;
    button.textContent = "Connect workspace";
    $("#api-key").value = "";
  }
});
$("#use-demo").addEventListener("click", () => {
  $("#connection-dialog").close();
  resetSession(new DemoClient(), "demo");
  loadCatalog({ start: true });
});

// --- Catalog ----------------------------------------------------------------

function validateCatalog(data) {
  if (
    !data ||
    !Array.isArray(data.metrics) ||
    data.metrics.length > 1000 ||
    data.metrics.some(
      (item) =>
        typeof item.metric !== "string" ||
        item.metric.length > 200 ||
        !["gauge", "counter", "histogram"].includes(item.kind),
    )
  )
    throw new Error("The query API returned an invalid metric catalog.");
}
function defaultAggregation(metric) {
  return (
    metric?.aggregation ||
    (metric?.kind === "counter"
      ? "sum"
      : metric?.kind === "histogram"
        ? "p95"
        : "last")
  );
}
// Metrics in the order a reader most likely wants them: the ones reporting
// most recently first. The catalog arrives sorted by name, and a workspace's
// first names alphabetically are as likely to be last month's experiment as
// today's traffic. Ties keep the catalog's order.
function byRecency(metrics) {
  const newest = (metric) => {
    const at = Date.parse(metric.newest_window);
    return Number.isFinite(at) ? at : -Infinity;
  };
  return metrics
    .map((metric, index) => ({ metric, index }))
    .sort(
      (a, b) => newest(b.metric) - newest(a.metric) || a.index - b.index,
    )
    .map(({ metric }) => metric);
}
function applyCatalog(data) {
  validateCatalog(data);
  state.metrics = data.metrics;
  const names = [...new Set(data.metrics.map((metric) => metric.metric))];
  $("#metric").replaceChildren(...names.map((name) => new Option(name, name)));
  if (!names.includes(state.settings.metric)) {
    if (state.settings.metric && (pendingSharedView || state.mode === "api")) {
      $("#metric").add(
        new Option(state.settings.metric, state.settings.metric),
      );
    } else {
      const [first] = byRecency(data.metrics);
      state.settings.metric = first?.metric || "";
      state.settings.aggregation = defaultAggregation(first);
    }
  }
  syncControls();
  renderHealth();
  renderData();
  if (!names.length)
    notice(
      $("#global-notice"),
      "No retained metrics were found for this tenant. Ingest data, wait for an aggregation checkpoint, then refresh.",
    );
  else if (data.metrics.length >= 1000)
    notice(
      $("#global-notice"),
      "Catalog reached the 1,000-entry discovery limit. This is a bounded list, not a complete tenant inventory.",
    );
}
async function loadCatalog({ start = false } = {}) {
  if (!state.client) return showConnection();
  const client = state.client;
  catalogController?.abort();
  catalogController = new AbortController();
  try {
    const data = await client.metrics(catalogController.signal);
    if (client !== state.client) return;
    applyCatalog(data);
    if (start) deadLetters.start();
    else deadLetters.refresh();
    await runQuery();
    loadCards();
  } catch (error) {
    if (error.name !== "AbortError" && client === state.client) {
      rejectKey(error);
      notice(
        $("#global-notice"),
        `Catalog unavailable. ${error.message}`,
        true,
      );
    }
  }
}
function syncControls() {
  state.events = state.events.filter(
    (event) =>
      event.metric === state.settings.metric &&
      Object.entries(state.settings.filters).every(
        ([key, value]) => event.labels[key] === value,
      ),
  );
  renderActivity();
  $("#metric").value = state.settings.metric;
  $("#aggregation").value = state.settings.aggregation;
  $$("[data-range]").forEach((button) =>
    button.setAttribute(
      "aria-pressed",
      String(button.dataset.range === state.settings.range),
    ),
  );
  $("#custom-range").hidden = state.settings.range !== "custom";
  const localInput = (value) => {
    const date = new Date(value);
    return new Date(+date - date.getTimezoneOffset() * 60000)
      .toISOString()
      .slice(0, 16);
  };
  if (state.settings.from) $("#from").value = localInput(state.settings.from);
  if (state.settings.to) $("#to").value = localInput(state.settings.to);
  $("#filter-chips").innerHTML = Object.entries(state.settings.filters)
    .map(
      ([key, value]) =>
        `<span class="filter-chip">${escape(key)} = ${escape(value)}<button data-remove-filter="${escape(key)}" aria-label="Remove ${escape(key)} filter">×</button></span>`,
    )
    .join("");
}
function settingsFromControls() {
  return {
    ...state.settings,
    metric: $("#metric").value,
    aggregation: $("#aggregation").value,
    from: $("#from").value ? new Date($("#from").value).toISOString() : "",
    to: $("#to").value ? new Date($("#to").value).toISOString() : "",
  };
}
function rejectKey(error) {
  if (error.status !== 401) return false;
  resetSession(null, "disconnected");
  notice(
    $("#global-notice"),
    "Your key was rejected. Reconnect to resume reading data.",
    true,
  );
  return true;
}

// --- Query ------------------------------------------------------------------

function takeSlot(key) {
  const used = new Set(state.slots.values());
  for (let slot = 0; slot < MAX_CHARTED; slot++)
    if (!used.has(slot)) {
      state.slots.set(key, slot);
      return true;
    }
  return false;
}
// A metric with a handful of series shows them all; one with many starts
// with six, since eight lines is where a chart stops being readable.
const defaultCharted = (result) =>
  result.series.length <= MAX_CHARTED ? MAX_CHARTED : 6;
function chartDefaults(result) {
  for (const series of result.series.slice(0, defaultCharted(result)))
    takeSlot(series.key);
}
const slotClass = (key) =>
  state.slots.has(key) ? `s${state.slots.get(key) + 1}` : "";

// `background` marks a refresh the reader did not ask for: a live update
// reconciling the chart. It must not set off a dozen further reads.
async function runQuery({ background = false } = {}) {
  if (!state.client || !state.settings.metric) {
    renderChart();
    return;
  }
  let settings;
  try {
    settings = structuredClone(state.settings);
    queryParams(settings);
  } catch (error) {
    notice($("#query-notice"), error.message, true);
    return;
  }
  queryController?.abort();
  queryController = new AbortController();
  const controller = queryController,
    version = ++queryVersion,
    client = state.client;
  document.body.classList.add("loading");
  $("#query-form button[type=submit]").disabled = true;
  $("#refresh-status").textContent = "Querying…";
  const started = performance.now();
  try {
    const raw = await client.query(settings, controller.signal);
    if (version !== queryVersion || client !== state.client) return;
    const result = normalizeResult(raw);
    const sameMetric = state.result?.metric === result.metric;
    state.result = result;
    state.page = 0;
    if (!sameMetric || !state.known.size) {
      // A new metric, or one whose last result held no series at all: nothing
      // has been chosen or hidden yet, so this result starts afresh.
      state.slots.clear();
      chartDefaults(result);
    } else {
      const hadSelection = state.slots.size > 0;
      for (const key of [...state.slots.keys()])
        if (!result.series.some((series) => series.key === key))
          state.slots.delete(key);
      // A series the last result did not hold has just arrived: a filter was
      // removed, or it began reporting. It is charted while there is room.
      // One that was there and is not charted was hidden on purpose.
      for (const series of result.series)
        if (
          hadSelection &&
          !state.known.has(series.key) &&
          state.slots.size < defaultCharted(result)
        )
          takeSlot(series.key);
      if (hadSelection && !state.slots.size) chartDefaults(result);
    }
    state.known = new Set(result.series.map((series) => series.key));
    if (state.stats) {
      // The statistics describe the result they were read for. A refresh the
      // reader asked for reads them again; a live one only says they are old.
      if (background && !state.stats.loading) state.stats.stale = true;
      else {
        statsController?.abort();
        state.stats = null;
      }
    }
    const warnings = [
      result.truncated
        ? "Partial result: the API truncated this query. Narrow the time range or add labels before using totals."
        : "",
      ...(Array.isArray(raw.warnings) ? raw.warnings.map(String) : []),
    ].filter(Boolean);
    notice($("#query-notice"), warnings.join(" "));
    $("#query-duration").textContent =
      `${format(result.pointCount, 0)} ${result.pointCount === 1 ? "point" : "points"} in ${Math.round(performance.now() - started)} ms`;
    $("#refresh-status").textContent = `Updated ${shortTime(Date.now())} UTC`;
    lastRefresh = Date.now();
    renderChart();
    if (state.table === "stats" && !state.stats) loadStatistics();
    else renderTable();
  } catch (error) {
    if (
      version !== queryVersion ||
      client !== state.client ||
      error.name === "AbortError"
    )
      return;
    rejectKey(error);
    const message =
      error.name === "TimeoutError"
        ? "Query timed out. Narrow the range and retry."
        : error.name === "TypeError"
          ? "Unable to reach the query API. Check your connection and browser-origin configuration."
          : error.message;
    notice(
      $("#query-notice"),
      `${message}${state.result ? ` Showing the previous result for ${state.result.metric}; it is stale.` : ""}${error.requestId ? ` Request ID: ${error.requestId}` : ""}`,
      true,
    );
    $("#refresh-status").textContent = "Refresh failed";
    if (!state.result) renderChart();
    if (error.status === 429 || error.status === 503) {
      stopLive();
      toast(
        `Automatic refresh paused. ${error.retryAfter ? `Retry-After: ${error.retryAfter} seconds.` : "Retry after the service recovers."}`,
      );
    }
  } finally {
    if (version === queryVersion) {
      document.body.classList.remove("loading");
      $("#query-form button[type=submit]").disabled = false;
    }
  }
}
$("#query-form").addEventListener("submit", (event) => {
  event.preventDefault();
  state.settings = settingsFromControls();
  runQuery();
  restartLive();
});
$("#metric").addEventListener("change", () => {
  state.settings.metric = $("#metric").value;
  state.settings.aggregation = defaultAggregation(
    state.metrics.find((metric) => metric.metric === state.settings.metric),
  );
  state.settings.filters = {};
  syncControls();
  renderCards(state.cards);
  runQuery();
  restartLive();
});
$("#aggregation").addEventListener("change", () => {
  state.settings.aggregation = $("#aggregation").value;
  runQuery();
});
$$("[data-range]").forEach((button) =>
  button.addEventListener("click", () => {
    state.settings.range = button.dataset.range;
    if (state.settings.range === "custom") {
      state.settings.from ||= new Date(Date.now() - 3600000).toISOString();
      state.settings.to ||= new Date().toISOString();
    }
    // Live events describe stored windows; a merged or historical range has
    // nothing for them to update.
    if (!isLiveRange(state.settings.range)) stopLive();
    syncControls();
    if (state.settings.range !== "custom") runQuery();
  }),
);
$("#refresh").addEventListener("click", () => loadCatalog());

// --- Overview ---------------------------------------------------------------

function deadLetterTile() {
  const { status, summary } = state.deadLetters;
  const tile = (tone, name, value, note) =>
    `<button class="health-tile${tone ? ` tone-${tone}` : ""}${tone === "critical" || tone === "warning" ? " alarm" : ""}" data-goto="deadletters"><span class="tile-label">Dead letters</span><span class="tile-icon">${icon(name)}</span><strong class="tile-value">${value}</strong><span class="tile-note">${note}</span></button>`;
  if (status === "unavailable")
    return tile("", "info", "—", "Not listed by this query service");
  if (status === "error")
    return tile("warning", "warning", "Unknown", "Could not be checked");
  if (status !== "ready")
    return tile("", "clock", "…", "Checking the dead-letter queue");
  const verdict = deadLetterVerdict(summary);
  if (verdict.key === "open")
    return tile(
      "critical",
      "critical",
      `${formatCount(summary.open)}<small>open</small>`,
      `${formatCount(summary.openPoints)} ${summary.openPoints === 1 ? "point" : "points"} accepted but not stored`,
    );
  if (verdict.key === "unchecked")
    return tile(
      "warning",
      "warning",
      "Not checked",
      "The dead-letter queue is not being read",
    );
  return tile(
    "good",
    "good",
    "None",
    `Queue last read ${timeAgo(summary.checkedAt)}`,
  );
}
function renderHealth() {
  const metrics = state.metrics;
  const names = new Set(metrics.map((metric) => metric.metric));
  const newest = Math.max(
    ...metrics
      .map((metric) => Date.parse(metric.newest_window))
      .filter(Number.isFinite),
    -Infinity,
  );
  const series = metrics.reduce(
    (sum, metric) =>
      sum + (Number.isFinite(metric.series_count) ? metric.series_count : 0),
    0,
  );
  const kinds = ["counter", "gauge", "histogram"]
    .map((kind) => [kind, metrics.filter((m) => m.kind === kind).length])
    .filter(([, count]) => count)
    .map(([kind, count]) => `${count} ${kind}${count === 1 ? "" : "s"}`)
    .join(" · ");
  const tile = (label, name, value, note) =>
    `<button class="health-tile" data-goto="data"><span class="tile-label">${label}</span><span class="tile-icon">${icon(name)}</span><strong class="tile-value">${value}</strong><span class="tile-note">${note}</span></button>`;
  $("#health-grid").innerHTML = [
    deadLetterTile(),
    tile(
      "Latest data",
      "clock",
      Number.isFinite(newest) ? timeAgo(newest) : "No data",
      Number.isFinite(newest)
        ? `${utc(newest, { seconds: false })} UTC`
        : state.client
          ? "Nothing is stored for this workspace yet"
          : "Connect to read data",
    ),
    tile(
      "Metrics",
      "data",
      formatCount(names.size),
      kinds || "No metrics yet",
    ),
    tile(
      "Series",
      "series",
      formatCount(series),
      metrics.length >= 1000
        ? "At least: the list stops at 1,000 entries"
        : "Distinct label combinations",
    ),
  ].join("");
  // The badge beside “Dead letters” is the one count in the rail that is an
  // alarm. It shows only when there is something to act on.
  const badge = $("#deadletter-count");
  const { status, summary } = state.deadLetters;
  const verdict = status === "ready" ? deadLetterVerdict(summary) : null;
  badge.hidden = !verdict || verdict.key === "clear";
  badge.className = `count ${verdict?.key === "open" ? "alert" : "warn"}`;
  badge.textContent = verdict?.key === "open" ? formatCount(summary.open) : "!";
  badge.title =
    verdict?.key === "open"
      ? `${formatCount(summary.open)} need attention`
      : "The dead-letter queue is not being read";
  $("#data-count").textContent = formatCount(names.size);
}
$("#health-grid").addEventListener("click", (event) => {
  const tile = event.target.closest("[data-goto]");
  if (tile) setView(tile.dataset.goto);
});

// A ratio needs its third decimal; "duration" merely contains the word.
const digitsFor = (metric) => (/(^|[._])ratio($|[._])/.test(metric) ? 3 : 1);
function unitOf(metric) {
  return metric.endsWith("_ms")
    ? "ms"
    : metric.endsWith("_percent")
      ? "%"
      : metric.endsWith("_seconds")
        ? "s"
        : "";
}
function selectMetric(metric) {
  state.settings.metric = metric.metric;
  state.settings.aggregation = defaultAggregation(metric);
  state.settings.filters = {};
  if (
    ![...$("#metric").options].some((option) => option.value === metric.metric)
  )
    $("#metric").add(new Option(metric.metric, metric.metric));
  syncControls();
  renderCards(state.cards);
  setView("explore");
  runQuery();
  restartLive();
}
async function loadCards() {
  const client = state.client,
    version = ++cardVersion;
  if (!client) return;
  cardController?.abort();
  cardController = new AbortController();
  const signal = cardController.signal;
  const cards = [];
  // Sequential reads leave the query service's bounded request slots available
  // to the main chart and other users; cards never fan out unbounded requests.
  const recent = byRecency(state.metrics).filter(
    (metric, index, all) =>
      all.findIndex((other) => other.metric === metric.metric) === index,
  );
  for (const metric of recent.slice(0, 4)) {
    try {
      // A metric that stopped reporting is read at the hour it was last
      // heard from, so its card shows what it last said and how long ago.
      const data = normalizeResult(
        await client.query(
          {
            metric: metric.metric,
            aggregation: defaultAggregation(metric),
            filters: {},
            ...latestHour(metric.newest_window),
          },
          signal,
        ),
      );
      cards.push({ metric, data });
    } catch (error) {
      if (signal.aborted || client !== state.client || rejectKey(error)) return;
      cards.push({
        metric,
        error: error.status === 401 ? "Authentication required" : "Unavailable",
      });
    }
    if (version !== cardVersion || client !== state.client) return;
    renderCards(cards);
  }
}
function renderCards(cards) {
  state.cards = cards;
  $("#stat-grid").innerHTML = cards
    .map(({ metric, data, error }, i) => {
      const first = data?.series[0],
        points = first?.points || [],
        value = points.at(-1)?.v;
      const values = points.map((point) => point.v),
        min = Math.min(...values),
        max = Math.max(...values);
      const sampled = decimate(points, 60);
      const y = (v) => 40 - ((v - min) / (max - min || 1)) * 36;
      const coordinates = sampled
        .map(
          (point, index) =>
            `${((index / Math.max(1, sampled.length - 1)) * 240).toFixed(1)},${y(point.v).toFixed(1)}`,
        )
        .join(" ");
      const unit = unitOf(metric.metric);
      const others = (data?.series.length || 0) - 1;
      const caption = error
        ? error
        : !first
          ? Number.isFinite(Date.parse(metric.newest_window))
            ? "No data in its latest hour"
            : "No data yet"
          : `${labelOf(first)}${others > 0 ? ` · +${others} more series` : ""}`;
      // How old the value is, once it is old enough to matter.
      const at = points.at(-1)?.t;
      const age =
        Number.isFinite(at) && Date.now() - at > 5 * 60000
          ? `, ${timeAgo(at)}`
          : "";
      // The sparkline is context for the number, so it is drawn in grey; only
      // the latest point, the one the number reports, takes the accent.
      const spark = points.length
        ? `<span class="stat-spark" aria-hidden="true"><svg viewBox="0 0 240 44" preserveAspectRatio="none"><polyline points="${coordinates}" vector-effect="non-scaling-stroke"/></svg><i style="top:${((y(points.at(-1).v) / 44) * 100).toFixed(1)}%"></i></span>`
        : '<span class="stat-spark" aria-hidden="true"></span>';
      return `<button class="stat-card${state.settings.metric === metric.metric ? " selected" : ""}" data-card="${i}"><span class="stat-label"><span title="${escape(metric.metric)}">${escape(metric.title || metric.metric)}</span><span class="kind-badge">${escape(metric.kind)}</span></span><strong class="stat-number">${format(value, digitsFor(metric.metric))}${unit && Number.isFinite(value) ? `<small>${unit}</small>` : ""}</strong><span class="stat-meta">${escape(`${defaultAggregation(metric)} · latest window`)}${age}${data?.truncated ? " · partial result" : ""}</span><span class="stat-meta" title="${escape(caption)}">${escape(caption)}</span>${spark}</button>`;
    })
    .join("");
  $("#stat-grid")
    .querySelectorAll("[data-card]")
    .forEach((button) =>
      button.addEventListener("click", () =>
        selectMetric(cards[Number(button.dataset.card)].metric),
      ),
    );
}

// --- All data ---------------------------------------------------------------

function catalogRows() {
  const { search, kind, sort, direction } = state.catalog;
  const query = search.trim().toLowerCase();
  const value = (metric) => {
    const oldest = Date.parse(metric.oldest_window),
      newest = Date.parse(metric.newest_window);
    return {
      metric: metric.metric.toLowerCase(),
      kind: metric.kind,
      series: Number.isFinite(metric.series_count) ? metric.series_count : -1,
      oldest: Number.isFinite(oldest) ? oldest : -Infinity,
      newest: Number.isFinite(newest) ? newest : -Infinity,
      span:
        Number.isFinite(oldest) && Number.isFinite(newest)
          ? newest - oldest
          : -Infinity,
    }[sort];
  };
  return state.metrics
    .map((metric, index) => ({ metric, index }))
    .filter(
      ({ metric }) =>
        (!kind || metric.kind === kind) &&
        (!query || metric.metric.toLowerCase().includes(query)),
    )
    .sort((a, b) => {
      const left = value(a.metric),
        right = value(b.metric);
      const order =
        typeof left === "string" ? left.localeCompare(right) : left - right;
      return (
        (order || a.metric.metric.localeCompare(b.metric.metric)) * direction
      );
    });
}
function renderData() {
  if ($("#data-section").hidden) return;
  const rows = catalogRows(),
    all = state.metrics;
  const names = new Set(all.map((metric) => metric.metric)).size;
  const series = all.reduce(
    (sum, metric) =>
      sum + (Number.isFinite(metric.series_count) ? metric.series_count : 0),
    0,
  );
  const stamps = (field) =>
    all.map((metric) => Date.parse(metric[field])).filter(Number.isFinite);
  const oldest = Math.min(...stamps("oldest_window")),
    newest = Math.max(...stamps("newest_window"));
  $("#data-summary").innerHTML = all.length
    ? `<b>${formatCount(names)}</b> ${names === 1 ? "metric" : "metrics"} in <b>${formatCount(series)}</b> series${Number.isFinite(oldest) && Number.isFinite(newest) ? `, with data from <b>${utc(oldest, { seconds: false })} UTC</b> to <b>${timeAgo(newest)}</b>` : ""}.`
    : "";
  $$("#data-table th").forEach((header) => {
    const key = header.querySelector("[data-sort]")?.dataset.sort;
    if (!key) return;
    if (key === state.catalog.sort)
      header.setAttribute(
        "aria-sort",
        state.catalog.direction === 1 ? "ascending" : "descending",
      );
    else header.removeAttribute("aria-sort");
  });
  $$("#data-section [data-kind]").forEach((button) =>
    button.setAttribute(
      "aria-pressed",
      String(button.dataset.kind === state.catalog.kind),
    ),
  );
  $("#data-export").disabled = !rows.length;
  // The same order, in the control that stands in for the headings when the
  // table is drawn as records.
  $("#data-sort").value =
    `${state.catalog.sort}:${state.catalog.direction}`;
  const now = Date.now();
  $("#data-rows").innerHTML = rows.length
    ? rows
        .map(({ metric, index }) => {
          const first = Date.parse(metric.oldest_window),
            last = Date.parse(metric.newest_window);
          const known = Number.isFinite(first) && Number.isFinite(last);
          return `<tr class="row-link" data-metric-index="${index}"><td class="wide" data-label="Metric"><span class="metric-name">${escape(metric.metric)}</span></td><td data-label="Kind"><span class="kind-badge">${escape(metric.kind)}</span></td><td data-label="Series" class="num">${Number.isFinite(metric.series_count) ? formatCount(metric.series_count) : "—"}</td><td data-label="First window" class="nowrap">${Number.isFinite(first) ? `${utc(first, { seconds: false })}<span class="cell-sub">${escape(relativeTime(first, now))}</span>` : "—"}</td><td data-label="Latest window" class="nowrap">${Number.isFinite(last) ? `<span class="fresh${now - last < 300000 ? " now" : ""}">${timeAgo(last)}</span><span class="cell-sub">${utc(last, { seconds: false })} UTC</span>` : "—"}</td><td data-label="History kept" class="num">${known ? (last > first ? formatDuration(last - first) : "One window") : "—"}</td><td class="open-cell"><button type="button" class="row-open" aria-label="${escape(`Chart ${metric.metric} (${metric.kind})`)}">${icon("chevron")}</button></td></tr>`;
        })
        .join("")
    : `<tr><td colspan="7" class="empty-cell"><div class="empty-state">${icon("data")}<strong>${all.length ? "No metric matches" : "No metrics yet"}</strong><p>${all.length ? "Clear the filter to see every metric in this workspace." : state.client ? "Send points to the ingest API, wait for the aggregator to commit a window, then refresh." : "Connect a query API to list its metrics."}</p></div></td></tr>`;
  $("#data-note").textContent = all.length
    ? `${rows.length === all.length ? "" : `Showing ${formatCount(rows.length)} of ${formatCount(all.length)}. `}A metric recorded as more than one kind has a row for each. Times are in UTC; “first window” is the oldest still kept, not when the metric first existed.${all.length >= 1000 ? " The list stops at 1,000 entries." : ""}`
    : "";
  fitTable($("#data-table"));
}
$("#data-search").addEventListener("input", (event) => {
  state.catalog.search = event.target.value;
  renderData();
});
$$("#data-section [data-kind]").forEach((button) =>
  button.addEventListener("click", () => {
    state.catalog.kind = button.dataset.kind;
    renderData();
  }),
);
$$("#data-table [data-sort]").forEach((button) =>
  button.addEventListener("click", () => {
    const key = button.dataset.sort;
    if (state.catalog.sort === key) state.catalog.direction *= -1;
    else {
      state.catalog.sort = key;
      // Text reads best A to Z; quantities and dates are usually wanted
      // largest or newest first.
      state.catalog.direction = ["metric", "kind"].includes(key) ? 1 : -1;
    }
    renderData();
  }),
);
$("#data-sort").addEventListener("change", (event) => {
  const [key, direction] = event.target.value.split(":");
  state.catalog.sort = key;
  state.catalog.direction = Number(direction) === -1 ? -1 : 1;
  renderData();
});
function openMetricRow(row) {
  const metric = state.metrics[Number(row.dataset.metricIndex)];
  if (metric) selectMetric(metric);
}
$("#data-rows").addEventListener("click", (event) => {
  const row = event.target.closest("[data-metric-index]");
  if (row) openMetricRow(row);
});
$("#data-export").addEventListener("click", () => {
  const rows = catalogRows().map(({ metric }) => metric);
  if (!rows.length) return;
  download(`fluxgate-${state.mode}-metrics.csv`, catalogCSV(rows));
  toast(`Exported ${formatCount(rows.length)} rows of the metric list.`);
});

// --- Chart ------------------------------------------------------------------

function stepText(result) {
  return result.step
    ? `${result.step} steps`
    : state.settings.range === "custom"
      ? "stored windows"
      : "each stored window";
}
// What the catalog knows about a metric: its kind, and when it last reported.
function catalogOf(metric) {
  const entries = state.metrics.filter((item) => item.metric === metric);
  const kinds = new Set(entries.map((item) => item.kind));
  const newest = Math.max(
    ...entries
      .map((item) => Date.parse(item.newest_window))
      .filter(Number.isFinite),
  );
  return {
    kind: kinds.size === 1 ? [...kinds][0] : kinds.size ? "mixed" : "",
    newest,
  };
}
// A result with no series has no kind of its own; the catalog still knows.
const kindOf = (result) =>
  (result.series.length ? result.kind : catalogOf(result.metric).kind) ||
  result.kind ||
  "mixed";
// An empty range is rarely the whole answer. When the catalog knows when the
// metric last reported, the chart can say more: if that is outside the range,
// when it was and the shortest range that reaches it; if it is inside and
// label filters are set, that the filters are what excluded everything.
function emptyRange(result) {
  const { newest } = catalogOf(result.metric);
  const filtered = Object.keys(state.settings.filters).length > 0;
  if (Number.isFinite(newest)) {
    const inside =
      newest >= Date.parse(result.from) && newest < Date.parse(result.to);
    if (!inside) {
      const range = rangeById(rangeReaching(newest));
      return `<strong>No observations in this range</strong><p>The latest data for this metric is from ${utc(newest, { seconds: false })} UTC, ${timeAgo(newest)}.</p>${
        range
          ? `<button class="button" data-reach="${range.id}">Show the last ${escape(range.label)}</button>`
          : "<p>Choose a custom range that includes it.</p>"
      }`;
    }
    if (filtered)
      return '<strong>No series match these label filters</strong><p>The metric has data in this range, but none with these labels.</p><button class="button" data-clear-filters>Remove the filters</button>';
  }
  return `<strong>No observations in this range</strong><p>Try a wider time range${filtered ? ", remove label filters," : ""} or an aggregation supported by this metric kind.</p>`;
}
$("#chart-empty").addEventListener("click", (event) => {
  const reach = event.target.closest("[data-reach]");
  if (reach) return $(`[data-range="${reach.dataset.reach}"]`).click();
  if (!event.target.closest("[data-clear-filters]")) return;
  state.settings.filters = {};
  syncControls();
  runQuery();
});

function renderChart() {
  const result = state.result,
    chart = $("#chart");
  const reading =
    document.activeElement === chart && state.chart?.cursor >= 0
      ? state.chart.instants[state.chart.cursor]
      : null;
  hideHover();
  if (!result) {
    chart.replaceChildren();
    $("#legend").replaceChildren();
    $("#chart-empty").hidden = false;
    $("#chart-empty").innerHTML =
      "<strong>No query result yet</strong><p>Connect a query API or choose a metric from the demo workspace.</p>";
    $("#selected-value").textContent = "—";
    $("#series-summary").textContent = "";
    state.chart = null;
    renderTable();
    return;
  }
  const visible = result.series
    .filter((series) => state.slots.has(series.key))
    .sort((a, b) => state.slots.get(a.key) - state.slots.get(b.key));
  const all = visible.flatMap((series) => series.points);
  const width = Math.max(320, chart.clientWidth),
    height = width < 560 ? 250 : 320;
  const from = Date.parse(result.from),
    to = Date.parse(result.to);

  // The value axis starts at zero when the data sits in its lower half, so a
  // count is drawn at its true size; a signal that hovers far from zero keeps
  // its own range, or its movement would be a flat line.
  let low = 0,
    high = 1;
  if (all.length) {
    low = all.reduce((value, point) => Math.min(value, point.v), Infinity);
    high = all.reduce((value, point) => Math.max(value, point.v), -Infinity);
    if (low > 0 && low <= high * 0.5) low = 0;
    if (high < 0 && high >= low * 0.5) high = 0;
  }
  const yTicks = niceTicks(low, high, height < 300 ? 4 : 5),
    decimals = tickDecimals(yTicks),
    yLabels = yTicks.map((value) => format(value, decimals));
  const min = yTicks[0],
    max = yTicks.at(-1);
  const left =
      Math.max(...yLabels.map((label) => label.length), 3) * 7.6 + 18,
    right = width - 20,
    top = 12,
    bottom = height - 32;
  const x = (t) => left + ((t - from) / (to - from || 1)) * (right - left),
    y = (v) => bottom - ((v - min) / (max - min || 1)) * (bottom - top);

  chart.setAttribute("viewBox", `0 0 ${width} ${height}`);
  chart.setAttribute(
    "aria-label",
    `${result.metric}, ${result.aggregation}, ${visible.length} charted series from ${utc(from, { seconds: false })} to ${utc(to, { seconds: false })} UTC. Every value is in the table below; use the arrow keys to read the chart point by point.`,
  );
  const grid = yTicks
    .map((value, i) => {
      const py = y(value).toFixed(1);
      return `<line class="${i === 0 ? "axis-line" : "grid-line"}" x1="${left}" x2="${right}" y1="${py}" y2="${py}"/><text x="${left - 10}" y="${py}" dy="0.32em" text-anchor="end">${escape(yLabels[i])}</text>`;
    })
    .join("");
  const { step, ticks } = timeTicks(from, to, width < 560 ? 4 : 7);
  const timeAxis = ticks
    .map((t) => {
      const px = x(t);
      const anchor =
        px - left < 24 ? "start" : right - px < 24 ? "end" : "middle";
      return `<text x="${px.toFixed(1)}" y="${height - 10}" text-anchor="${anchor}">${escape(timeTickLabel(t, step))}</text>`;
    })
    .join("");
  const line = (points) =>
    points
      .map(
        (point, i) =>
          `${i ? "L" : "M"}${x(point.t).toFixed(2)},${y(point.v).toFixed(2)}`,
      )
      .join(" ");
  const paths = visible
    .map((series) => {
      const cls = slotClass(series.key),
        segments = chartSegments(series.points);
      const marks = segments
        .map((points) =>
          points.length === 1
            ? `<circle class="series-dot ${cls}" cx="${x(points[0].t).toFixed(2)}" cy="${y(points[0].v).toFixed(2)}" r="3.5"/>`
            : `${
                // A lone series gets a faint wash beneath it, when the axis
                // starts at zero: a wash measures distance from the baseline,
                // and from any other baseline it would overstate the change.
                // With several series, washes would only muddy the lines.
                visible.length === 1 && min === 0
                  ? `<path class="series-area ${cls}" d="${line(points)} L${x(points.at(-1).t).toFixed(2)},${bottom} L${x(points[0].t).toFixed(2)},${bottom} Z"/>`
                  : ""
              }<path class="series-path ${cls}" d="${line(points)}"/>`,
        )
        .join("");
      const last = series.points.at(-1);
      // The end of each line is marked: it is the value the reader came for.
      const end =
        last && segments.at(-1)?.length > 1
          ? `<circle class="series-dot ${cls}" cx="${x(last.t).toFixed(2)}" cy="${y(last.v).toFixed(2)}" r="4"/>`
          : "";
      return marks + end;
    })
    .join("");
  chart.innerHTML = `${grid}${timeAxis}${paths}<line id="crosshair" x1="0" x2="0" y1="${top}" y2="${bottom}" visibility="hidden"/><g id="hover-dots"></g>`;
  $("#chart-empty").hidden = all.length > 0;
  if (!all.length)
    $("#chart-empty").innerHTML = result.series.length
      ? "<strong>No series selected</strong><p>Turn a series on in the legend or the table to draw it.</p>"
      : emptyRange(result);
  $("#chart-title").textContent = result.metric;
  $("#metric-kind").textContent = kindOf(result);
  $("#chart-description").textContent =
    `${result.aggregation} · ${stepText(result)} · UTC`;
  const unit = unitOf(result.metric);
  const latest = visible[0]?.points.at(-1)?.v;
  $("#selected-value").textContent =
    format(latest, digitsFor(result.metric)) +
    (unit && Number.isFinite(latest) ? ` ${unit}` : "");
  $("#selected-value-label").textContent =
    visible.length > 1
      ? "Latest value · first charted series"
      : "Latest value";
  $("#series-summary").textContent =
    `${visible.length} charted / ${result.series.length} returned`;
  $("#chart-footnote").textContent =
    `${result.series.length > MAX_CHARTED ? `Up to ${MAX_CHARTED} series can be charted at once. ` : ""}${result.pointCount > 600 ? "The line is simplified for drawing; the table and exports keep every point. " : ""}Recent windows can still change as late data arrives.`;

  // The legend lists what is charted first, then what could be.
  const charted = visible.map((series) => series),
    uncharted = result.series
      .filter((series) => !state.slots.has(series.key))
      .slice(0, Math.max(0, 12 - charted.length));
  const single = result.series.length === 1;
  $("#legend").innerHTML = single
    ? ""
    : [...charted, ...uncharted]
        .map(
          (series) =>
            `<button class="${slotClass(series.key)}" data-series="${result.series.indexOf(series)}" aria-pressed="${state.slots.has(series.key)}"><span class="swatch"></span>${escape(labelOf(series))}${result.kind === "mixed" ? ` · ${escape(series.kind)}` : ""}</button>`,
        )
        .join("");
  $("#legend")
    .querySelectorAll("[data-series]")
    .forEach((button) =>
      button.addEventListener("click", () =>
        toggleSeries(Number(button.dataset.series)),
      ),
    );
  // Every instant any charted series has a point at, for the keyboard.
  const instants = [...new Set(all.map((point) => point.t))].sort(
    (a, b) => a - b,
  );
  state.chart = {
    x,
    y,
    left,
    right,
    from,
    to,
    width,
    height,
    visible,
    instants,
    instantPoints: instants.map((t, index) => ({ t, index })),
    cursor: -1,
  };
  if (reading !== null && instants.length) {
    const at = instants.indexOf(reading);
    state.chart.cursor = at < 0 ? instants.length - 1 : at;
    showHover(instants[state.chart.cursor]);
  }
}
function toggleSeries(index) {
  const series = state.result?.series[index];
  if (!series) return;
  if (state.slots.has(series.key)) state.slots.delete(series.key);
  else if (!takeSlot(series.key))
    return toast(
      `Up to ${MAX_CHARTED} series can be charted at once. Hide one first.`,
    );
  renderChart();
  renderTable();
}
function nearest(points, target) {
  let lo = 0,
    hi = points.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (points[mid].t < target) lo = mid + 1;
    else hi = mid;
  }
  const before = points[lo - 1],
    after = points[lo];
  return before && (!after || target - before.t < after.t - target)
    ? before
    : after;
}
function hideHover() {
  $("#chart-tooltip").hidden = true;
  $("#crosshair")?.setAttribute("visibility", "hidden");
  $("#hover-dots")?.replaceChildren();
}
// One readout for the pointer and the keyboard: the crosshair marks an
// instant, and the tooltip gives every charted series' value at it.
function showHover(t, clientX) {
  const data = state.chart;
  if (!data) return;
  const px = data.x(t);
  const crosshair = $("#crosshair");
  crosshair.setAttribute("x1", px);
  crosshair.setAttribute("x2", px);
  crosshair.setAttribute("visibility", "visible");
  const rows = data.visible.map((series) => {
    const point = nearest(series.points, t);
    return { series, point: point && point.t === t ? point : null };
  });
  $("#hover-dots").innerHTML = rows
    .filter((row) => row.point)
    .map(
      ({ series, point }) =>
        `<circle class="hover-dot ${slotClass(series.key)}" cx="${px.toFixed(2)}" cy="${data.y(point.v).toFixed(2)}" r="4.5"/>`,
    )
    .join("");
  const tooltip = $("#chart-tooltip");
  tooltip.innerHTML = `<strong>${utc(t)} UTC</strong>${rows
    .map(
      ({ series, point }) =>
        `<div class="tooltip-row ${slotClass(series.key)}"><i></i><span>${escape(labelOf(series))}</span><b>${point ? format(point.v, 3) : "No window"}</b></div>`,
    )
    .join("")}`;
  tooltip.hidden = false;
  const wrap = $("#chart-wrap").getBoundingClientRect(),
    rect = $("#chart").getBoundingClientRect();
  const at =
    clientX === undefined
      ? rect.left + (px / data.width) * rect.width
      : clientX;
  const room = wrap.right - at;
  tooltip.style.left =
    room > tooltip.offsetWidth + 24
      ? `${at - wrap.left + 16}px`
      : `${Math.max(8, at - wrap.left - tooltip.offsetWidth - 16)}px`;
  tooltip.style.top = "12px";
}
$("#chart").addEventListener("pointermove", (event) => {
  const data = state.chart;
  if (!data || !data.instants.length) return;
  const rect = $("#chart").getBoundingClientRect(),
    px = ((event.clientX - rect.left) / rect.width) * data.width;
  if (px < data.left - 6 || px > data.right + 6) return hideHover();
  const target =
    data.from +
    ((px - data.left) / (data.right - data.left)) * (data.to - data.from);
  const point = nearest(data.instantPoints, target);
  if (!point) return;
  data.cursor = point.index;
  showHover(point.t, event.clientX);
});
$("#chart").addEventListener("pointerleave", hideHover);
$("#chart").addEventListener("blur", hideHover);
// The same readout from the keyboard: arrows step through the instants.
$("#chart").addEventListener("keydown", (event) => {
  const data = state.chart;
  if (!data || !data.instants.length) return;
  const last = data.instants.length - 1;
  const moves = {
    ArrowLeft: -1,
    ArrowRight: 1,
    PageUp: -10,
    PageDown: 10,
    Home: -Infinity,
    End: Infinity,
  };
  if (event.key === "Escape") return hideHover();
  if (!(event.key in moves)) return;
  event.preventDefault();
  const base = data.cursor < 0 ? last + 1 : data.cursor;
  data.cursor = Math.max(0, Math.min(last, base + moves[event.key]));
  showHover(data.instants[data.cursor]);
});
$("#chart").addEventListener("focus", () => {
  const data = state.chart;
  if (!data || !data.instants.length || data.cursor >= 0) return;
  data.cursor = data.instants.length - 1;
  showHover(data.instants[data.cursor]);
});
new ResizeObserver(() => {
  if (!$("#explorer-section").hidden) renderChart();
}).observe($("#chart-wrap"));

// --- Table ------------------------------------------------------------------

// Reads every statistic of every window in the current result: one query
// per aggregation, one after another so they never crowd out the chart's own,
// over exactly the range the chart shows so that the columns line up.
async function loadStatistics() {
  const result = state.result,
    client = state.client;
  if (!result || !client) return;
  statsController?.abort();
  statsController = new AbortController();
  const signal = statsController.signal,
    version = ++statsVersion;
  const columns = statisticsFor(result.kind);
  const stats = (state.stats = {
    columns,
    rows: [],
    loading: true,
    done: 0,
    error: "",
    readAt: 0,
    stale: false,
  });
  renderTable();
  const settings = {
    metric: result.metric,
    range: "custom",
    from: result.from,
    to: result.to,
    filters: structuredClone(state.settings.filters),
  };
  const parts = [];
  try {
    for (const aggregation of columns) {
      // The chart's own aggregation is already here.
      const part =
        aggregation === result.aggregation
          ? result
          : normalizeResult(
              await client.query({ ...settings, aggregation }, signal),
            );
      if (version !== statsVersion || client !== state.client) return;
      parts.push({ aggregation, result: part });
      stats.done = parts.length;
      renderTable();
    }
    stats.rows = mergeStatistics(parts);
    stats.readAt = Date.now();
  } catch (error) {
    if (
      version !== statsVersion ||
      client !== state.client ||
      error.name === "AbortError"
    )
      return;
    if (rejectKey(error)) return;
    stats.error =
      error.name === "TimeoutError"
        ? "The query service did not answer in time."
        : error.name === "TypeError"
          ? "The query service could not be reached."
          : error.message;
  }
  stats.loading = false;
  renderTable();
}
function renderStatistics() {
  const stats = state.stats,
    filter = $("#series-search").value.toLowerCase();
  const message = (title, text, action = "") =>
    `<tr><td colspan="${(stats?.columns.length || 6) + 1}"><div class="empty-state"><strong>${escape(title)}</strong><p>${escape(text)}</p>${action}</div></td></tr>`;
  const columns = stats?.columns || statisticsFor(state.result?.kind);
  // What a row is, a window and a series, shares the first column, which
  // stays in view while the numbers scroll beneath it.
  $("#data-head").innerHTML =
    `<tr><th scope="col"><span class="row-id"><span>${state.result?.step ? "Step" : "Window"} start (UTC)</span> <span>Series labels</span></span></th>${columns.map((column) => `<th scope="col" class="num">${column}</th>`).join("")}</tr>`;
  // A dozen columns of numbers are read down their columns, so this table
  // scrolls sideways and is never redrawn as records.
  $("#data-head").closest("table").className = "dense";
  $("#previous").disabled = $("#next").disabled = true;
  $("#export").disabled = !stats?.rows.length;
  if (!state.result) {
    $("#data-body").innerHTML = message(
      "No matching data",
      "Run a query to read its statistics.",
    );
    $("#table-summary").textContent = "";
    return;
  }
  if (!stats || stats.loading) {
    $("#data-body").innerHTML = message(
      "Reading every statistic…",
      `${stats?.done || 0} of ${columns.length} read. Each is one query, made in turn.`,
    );
    $("#table-summary").textContent = "";
    return;
  }
  if (stats.error) {
    $("#data-body").innerHTML = message(
      "The statistics could not be read",
      stats.error,
      '<button class="button" data-reload-stats>Try again</button>',
    );
    $("#table-summary").textContent = "";
    return;
  }
  const rows = stats.rows.filter((row) =>
    `${row.kind} ${labelOf(row)}`.toLowerCase().includes(filter),
  );
  state.page = Math.max(
    0,
    Math.min(state.page, Math.ceil(rows.length / 25) - 1),
  );
  const page = rows.slice(state.page * 25, (state.page + 1) * 25);
  // Ten columns of numbers leave no room for a tag per label: the labels
  // are one line of text here, in full in the tooltip.
  const labels = (row) =>
    `<span class="label-line" title="${escape(labelOf(row))}">${escape(labelOf(row))}</span>`;
  $("#data-body").innerHTML =
    (stats.stale
      ? `<tr><td colspan="${columns.length + 1}"><span class="stale-note">Newer windows have arrived since these were read. <button class="add-filter" data-reload-stats>Read them again</button></span></td></tr>`
      : "") +
    (page.length
      ? page
          .map(
            (row) =>
              `<tr><td class="nowrap"><span class="row-id"><span class="mono">${utc(row.t)}</span> ${labels(row)}</span></td>${columns
                .map(
                  (column) =>
                    `<td class="num">${formatExact(row.values[column])}</td>`,
                )
                .join("")}</tr>`,
          )
          .join("")
      : message("No matching data", "Adjust the query or the table filter."));
  $("#table-summary").textContent =
    `${rows.length ? state.page * 25 + 1 : 0}–${Math.min((state.page + 1) * 25, rows.length)} of ${format(rows.length, 0)} windows · read ${time(stats.readAt)} UTC${state.result.truncated ? " · partial API result" : ""}`;
  $("#previous").disabled = state.page === 0;
  $("#next").disabled = (state.page + 1) * 25 >= rows.length;
}
$("#data-body").addEventListener("click", (event) => {
  if (event.target.closest("[data-reload-stats]")) loadStatistics();
});

function renderTable() {
  $("#series-count").textContent = state.result?.series.length || 0;
  if (state.table === "stats") return renderStatistics();
  const table = $("#data-head").closest("table");
  table.classList.remove("dense");
  table.classList.add("data-table");
  const result = state.result,
    filter = $("#series-search").value.toLowerCase();
  const series = (result?.series || [])
    .map((item, index) => ({ ...item, index }))
    .filter((item) =>
      `${item.kind} ${labelOf(item)}`.toLowerCase().includes(filter),
    );
  const rows =
    state.table === "series"
      ? series
      : series
          .flatMap((item) =>
            item.points.map((point) => ({ series: item, point })),
          )
          .sort((a, b) => b.point.t - a.point.t);
  state.page = Math.max(
    0,
    Math.min(state.page, Math.ceil(rows.length / 25) - 1),
  );
  const page = rows.slice(state.page * 25, (state.page + 1) * 25);
  $("#series-count").textContent = result?.series.length || 0;
  const start = `${result?.step ? "Step" : "Window"} start (UTC)`;
  $("#data-head").innerHTML =
    state.table === "series"
      ? '<tr><th scope="col">Charted · series labels</th><th scope="col">Kind</th><th scope="col" class="num">Latest value</th><th scope="col" class="num">Lowest</th><th scope="col" class="num">Highest</th><th scope="col" class="num">Points</th></tr>'
      : `<tr><th scope="col">${start}</th><th scope="col">Series labels</th><th scope="col">Kind</th><th scope="col" class="num">Value</th></tr>`;
  const labels = (item) =>
    Object.entries(item.labels)
      .map(
        ([k, v]) =>
          `<span class="label-tag" title="${escape(`${k}=${v}`)}">${escape(k)}=${escape(v)}</span>`,
      )
      .join("") || '<span class="cell-sub">No labels</span>';
  $("#data-body").innerHTML = page.length
    ? page
        .map((item) =>
          state.table === "series"
            ? `<tr><td class="wide"><input class="table-checkbox" type="checkbox" data-series="${item.index}" aria-label="Chart ${escape(labelOf(item))} ${escape(item.kind)}"${state.slots.has(item.key) ? " checked" : ""}><span class="series-key ${slotClass(item.key)}"></span>${labels(item)}</td><td data-label="Kind">${escape(item.kind)}</td><td class="num" data-label="Latest value">${formatExact(item.points.at(-1)?.v)}</td><td class="num" data-label="Lowest">${formatExact(
                item.points.reduce((v, p) => Math.min(v, p.v), Infinity),
              )}</td><td class="num" data-label="Highest">${formatExact(
                item.points.reduce((v, p) => Math.max(v, p.v), -Infinity),
              )}</td><td class="num" data-label="Points">${formatCount(item.points.length)}</td></tr>`
            : `<tr><td class="mono" data-label="${start}">${utc(item.point.t)}</td><td data-label="Series labels">${labels(item.series)}</td><td data-label="Kind">${escape(item.series.kind)}</td><td class="num" data-label="Value">${formatExact(item.point.v, 4)}</td></tr>`,
        )
        .join("")
    : '<tr><td colspan="6" class="empty-cell"><div class="empty-state"><strong>No matching data</strong><p>Adjust the query or the table filter.</p></div></td></tr>';
  fitTable(table);
  $("#data-body")
    .querySelectorAll("[data-series]")
    .forEach((input) =>
      input.addEventListener("change", () =>
        toggleSeries(Number(input.dataset.series)),
      ),
    );
  $("#table-summary").textContent =
    `${rows.length ? state.page * 25 + 1 : 0}–${Math.min((state.page + 1) * 25, rows.length)} of ${format(rows.length, 0)} ${state.table === "series" ? "series" : "observations"}${result?.truncated ? " · partial API result" : ""}`;
  $("#previous").disabled = state.page === 0;
  $("#next").disabled = (state.page + 1) * 25 >= rows.length;
  $("#export").disabled = !result?.pointCount;
}
$("#series-search").addEventListener("input", () => {
  state.page = 0;
  renderTable();
});
$("#previous").addEventListener("click", () => {
  state.page--;
  renderTable();
});
$("#next").addEventListener("click", () => {
  state.page++;
  renderTable();
});
["series", "points", "stats"].forEach((type) =>
  $(`#show-${type}`).addEventListener("click", () => {
    state.table = type;
    state.page = 0;
    for (const other of ["series", "points", "stats"])
      $(`#show-${other}`).setAttribute("aria-pressed", String(type === other));
    // Statistics are read when they are first asked for, not before.
    if (type === "stats" && state.result && !state.stats) loadStatistics();
    else renderTable();
  }),
);
$("#export").addEventListener("click", () => {
  if (!state.result) return;
  const name = `fluxgate-${state.mode}-${state.result.metric.replace(/[^\w.-]/g, "_")}${state.result.truncated ? "-partial" : ""}`;
  // The export is the table the reader is looking at.
  if (state.table === "stats" && state.stats?.rows.length) {
    download(
      `${name}-statistics.csv`,
      statisticsCSV(state.result.metric, state.stats.columns, state.stats.rows),
    );
    return toast(
      `Exported every statistic for ${formatCount(state.stats.rows.length)} windows.`,
    );
  }
  download(`${name}.csv`, csv(state.result));
  toast(
    "Exported all returned points. Chart selection does not limit the export.",
  );
});

// --- Label filters ----------------------------------------------------------

$("#add-filter").addEventListener("click", async () => {
  if (!state.client || !state.settings.metric) return;
  $("#filter-key").value = "";
  $("#filter-value").value = "";
  $("#filter-error").textContent = "";
  openDialog("#filter-dialog");
  const client = state.client,
    metric = state.settings.metric;
  try {
    const data = await client.labels(metric);
    if (client !== state.client || metric !== state.settings.metric) return;
    $("#label-keys").replaceChildren(
      ...(data.labels || []).slice(0, 500).map((label) => new Option(label)),
    );
  } catch (error) {
    if (client !== state.client) return;
    if (rejectKey(error)) $("#filter-dialog").close();
    else
      $("#filter-error").textContent =
        "Label suggestions are unavailable. You can enter a key and value manually.";
  }
});
$("#filter-key").addEventListener("change", async () => {
  if (!state.client) return;
  const label = $("#filter-key").value,
    client = state.client,
    metric = state.settings.metric;
  try {
    const data = await client.labels(metric, label);
    if (client !== state.client || label !== $("#filter-key").value) return;
    $("#label-values").replaceChildren(
      ...(data.values || []).slice(0, 1000).map((value) => new Option(value)),
    );
  } catch (error) {
    if (client === state.client && rejectKey(error))
      $("#filter-dialog").close();
  }
});
$("#filter-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const filters = {
    ...state.settings.filters,
    [$("#filter-key").value]: $("#filter-value").value,
  };
  try {
    if (Object.keys(filters).length > 20)
      throw new Error("Use at most 20 label filters.");
    queryParams({ ...state.settings, filters });
    state.settings.filters = filters;
    syncControls();
    $("#filter-dialog").close();
    runQuery();
  } catch (error) {
    $("#filter-error").textContent = error.message;
  }
});
$("#filter-chips").addEventListener("click", (event) => {
  const button = event.target.closest("[data-remove-filter]");
  if (!button) return;
  delete state.settings.filters[button.dataset.removeFilter];
  syncControls();
  runQuery();
});

// --- Live -------------------------------------------------------------------

function liveStatus(message, active = false) {
  $("#stream-status").textContent = message;
  $("#live-dot").className = active ? "dot on" : "dot";
  $("#nav-live-dot").hidden = !active;
  $("#live-toggle").setAttribute("aria-checked", String(state.live));
  $("#activity-status").textContent = `${state.settings.metric} · ${message}`;
  $("#activity-toggle").textContent = state.live ? "Pause live" : "Resume live";
}
function stopLive() {
  state.live = false;
  clearTimeout(liveTimer);
  clearTimeout(refreshTimer);
  refreshTimer = null;
  streamController?.abort();
  streamController = null;
  liveStatus("Live paused");
}
function restartLive() {
  const running = state.live;
  stopLive();
  if (running) startLive();
}
function scheduleReconcile() {
  if (refreshTimer || !state.live) return;
  refreshTimer = setTimeout(
    () => {
      refreshTimer = null;
      if (state.live) {
        if (document.body.classList.contains("loading")) scheduleReconcile();
        else runQuery({ background: true });
      }
    },
    Math.max(1000, 5000 - (Date.now() - lastRefresh)),
  );
}
function addEvent(event) {
  if (
    !event ||
    typeof event.metric !== "string" ||
    !["counter", "gauge", "histogram"].includes(event.kind) ||
    !event.labels ||
    typeof event.labels !== "object" ||
    Array.isArray(event.labels) ||
    !Number.isFinite(Date.parse(event.window_start))
  )
    return;
  if (
    event.metric !== state.settings.metric ||
    !Object.entries(state.settings.filters).every(
      ([k, v]) => event.labels[k] === v,
    )
  )
    return;
  state.events.unshift({ ...event, received: Date.now() });
  state.events.length = Math.min(state.events.length, 50);
  renderActivity();
  scheduleReconcile();
}
function startLive() {
  if (!state.client) return showConnection();
  if (!isLiveRange(state.settings.range)) {
    toast(
      "Live updates need a rolling time range of 24 hours or less. Choose 15m, 1h, 6h or 24h.",
    );
    return;
  }
  if (document.hidden) return;
  state.live = true;
  streamCursor = "";
  liveStatus(
    state.mode === "demo" ? "Demo live" : "Connecting…",
    state.mode === "demo",
  );
  if (state.mode === "demo") {
    const session = state.session;
    const tick = async () => {
      if (!state.live || state.mode !== "demo") return;
      const data = await state.client.query(state.settings);
      if (!state.live || state.mode !== "demo" || state.session !== session)
        return;
      const series = data.series[0],
        point = series?.points.at(-1);
      if (point)
        addEvent({
          metric: data.metric,
          kind: series.kind,
          labels: series.labels,
          window_start: point.t,
          count: 240,
          sum: point.v * 240,
          min: point.v * 0.5,
          max: point.v * 1.5,
          last: point.v,
        });
      if (state.live) liveTimer = setTimeout(tick, 5000);
    };
    liveTimer = setTimeout(tick, 1500);
    return;
  }
  streamLoop();
}
async function streamLoop(attempt = 0) {
  if (!state.live || state.mode !== "api") return;
  const client = state.client,
    session = state.session,
    controller = new AbortController();
  streamController = controller;
  let retry = 4000,
    idleTimer;
  const heartbeat = () => {
    clearTimeout(idleTimer);
    idleTimer = setTimeout(() => controller.abort("idle stream"), 45000);
  };
  heartbeat();
  try {
    const response = await fetch(
      `${client.origin}/v1/stream?${new URLSearchParams({ metric: state.settings.metric })}`,
      {
        headers: {
          Authorization: `Bearer ${client.token}`,
          Accept: "text/event-stream",
          ...(streamCursor ? { "Last-Event-ID": streamCursor } : {}),
        },
        credentials: "omit",
        redirect: "error",
        cache: "no-store",
        referrerPolicy: "no-referrer",
        signal: controller.signal,
      },
    );
    if (
      !state.live ||
      client !== state.client ||
      streamController !== controller
    ) {
      await response.body?.cancel();
      return;
    }
    if (!response.ok) {
      await response.body?.cancel();
      if (response.status === 401) {
        resetSession(null, "disconnected");
        notice(
          $("#global-notice"),
          "Your key was rejected. Reconnect to resume reading data.",
          true,
        );
        return;
      }
      const delay = response.headers.get("Retry-After");
      if (delay && /^\d+$/.test(delay))
        retry = Math.max(1000, Number(delay) * 1000);
      if (retry > 60000) {
        stopLive();
        notice(
          $("#global-notice"),
          `Live paused: server requested a ${delay}-second retry delay. Resume after that interval.`,
        );
        return;
      }
      if (![429, 500, 502, 503, 504].includes(response.status)) {
        stopLive();
        notice(
          $("#global-notice"),
          `Live stream returned HTTP ${response.status}.`,
          true,
        );
        return;
      }
      throw new Error(`HTTP ${response.status}`);
    }
    if (!response.headers.get("Content-Type")?.includes("text/event-stream")) {
      await response.body?.cancel();
      stopLive();
      notice(
        $("#global-notice"),
        "This endpoint did not return a Fluxgate event stream.",
        true,
      );
      return;
    }
    liveStatus("Live connected", true);
    attempt = 0;
    // A resumed stream delivers everything since its position, so only a
    // fresh one needs the REST view reconciled. A reset says the server could
    // not honour the position, and asks for exactly that.
    if (!streamCursor) scheduleReconcile();
    const reader = response.body.getReader(),
      decoder = new TextDecoder(),
      parser = new SSEParser(
        addEvent,
        (value) => {
          retry = value;
        },
        () => scheduleReconcile(),
      );
    try {
      while (state.live && session === state.session) {
        const { done, value } = await reader.read();
        if (
          done ||
          !state.live ||
          controller.signal.aborted ||
          session !== state.session ||
          streamController !== controller
        )
          break;
        heartbeat();
        parser.push(decoder.decode(value, { stream: true }));
        if (parser.lastEventId) streamCursor = parser.lastEventId;
      }
    } finally {
      await reader.cancel().catch(() => {});
    }
  } catch {
    /* Connection failures are visible and retried with bounded backoff. */
  } finally {
    clearTimeout(idleTimer);
  }
  if (
    state.live &&
    client === state.client &&
    streamController === controller
  ) {
    liveStatus("Reconnecting…");
    // With a position the reconnect resumes and loses nothing; without one,
    // the view may already be missing updates.
    if (!streamCursor) scheduleReconcile();
    liveTimer = setTimeout(
      () => streamLoop(attempt + 1),
      Math.max(retry, Math.min(30000, 1000 * 2 ** Math.min(attempt, 5))) +
        Math.random() * 700,
    );
  }
}
["#live-toggle", "#activity-toggle"].forEach((id) =>
  $(id).addEventListener("click", () =>
    state.live ? stopLive() : startLive(),
  ),
);
let resumeLive = false;
document.addEventListener("visibilitychange", () => {
  if (document.hidden) {
    resumeLive = state.live;
    stopLive();
  } else if (resumeLive) {
    resumeLive = false;
    runQuery();
    startLive();
  }
});
window.addEventListener("pagehide", () => {
  stopLive();
  queryController?.abort();
  catalogController?.abort();
  cardController?.abort();
  if (state.client instanceof APIClient) state.client.token = "";
});
function renderActivity() {
  $("#activity-feed").innerHTML = state.events.length
    ? state.events
        .map(
          (event) =>
            `<div class="activity-event"><span class="event-dot" aria-hidden="true"></span><div><h3>${escape(event.metric)} <span class="kind-badge">${escape(event.kind)}</span></h3><p>${escape(labelOf(event))}</p><p>Window starting ${utc(event.window_start)} UTC · new totals for the whole window</p><div class="event-values"><span>count <b>${format(event.count, 0)}</b></span><span>sum <b>${format(event.sum, 2)}</b></span><span>min <b>${format(event.min, 2)}</b></span><span>max <b>${format(event.max, 2)}</b></span></div></div><time>${time(event.received)} UTC</time></div>`,
        )
        .join("")
    : `<div class="empty-state">${icon("live")}<strong>Waiting for the next update</strong><p>Turn live updates on to follow the selected metric. Only changes from now on appear here.</p></div>`;
}
$("#activity-clear").addEventListener("click", () => {
  state.events = [];
  renderActivity();
});

// --- Saved views and sharing ------------------------------------------------

function persistViews() {
  try {
    localStorage.setItem("fluxgate.views.v1", JSON.stringify(state.saved));
  } catch {
    toast("Browser storage is unavailable. Views last only for this tab.");
  }
  $("#saved-count").textContent = state.saved.length;
}
$("#save-view").addEventListener("click", () => {
  if (!state.settings.metric) return;
  $("#view-name").value =
    `${state.settings.metric} · ${state.settings.aggregation}`;
  openDialog("#save-dialog");
});
$("#save-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (state.saved.length >= 30)
    return toast("Keep up to 30 saved views. Remove one to save another.");
  state.saved.unshift({
    id: crypto.randomUUID(),
    name: $("#view-name").value.trim(),
    settings: structuredClone(state.settings),
    mode: state.mode === "demo" ? "demo" : "api",
  });
  persistViews();
  renderSaved();
  $("#save-dialog").close();
  toast("View saved on this browser.");
});
function renderSaved() {
  const rangeLabel = (id) => rangeById(id)?.label || "custom range";
  $("#saved-views").innerHTML = state.saved.length
    ? state.saved
        .map((view, index) => {
          const filters = Object.keys(view.settings.filters || {}).length;
          return `<article class="saved-card"><span class="kind-badge">${view.mode === "demo" ? "Demo view" : "API view"}</span><h3>${escape(view.name)}</h3><p class="mono">${escape(view.settings.metric)}</p><p>${escape(view.settings.aggregation)} · ${escape(rangeLabel(view.settings.range))} · ${filters} ${filters === 1 ? "filter" : "filters"}</p><div><button class="button" data-open-view="${index}">Open view</button><button class="button quiet" data-delete-view="${index}" aria-label="Delete ${escape(view.name)}">Delete</button></div></article>`;
        })
        .join("")
    : `<div class="empty-state">${icon("saved")}<strong>Nothing saved yet</strong><p>Use “Save view” in the explorer to keep a metric, aggregation, range and filters here.</p></div>`;
  $("#saved-views")
    .querySelectorAll("[data-open-view]")
    .forEach((button) =>
      button.addEventListener("click", () => {
        const view = state.saved[Number(button.dataset.openView)];
        if (view.mode !== state.mode)
          return toast(
            `This is a ${view.mode === "api" ? "connected API" : "demo"} view. Switch workspace first.`,
          );
        try {
          queryParams(view.settings);
          state.settings = structuredClone(view.settings);
          if (
            !state.metrics.some(
              (metric) => metric.metric === state.settings.metric,
            )
          ) {
            $("#metric").add(
              new Option(state.settings.metric, state.settings.metric),
            );
          }
          syncControls();
          setView("explore");
          runQuery();
          restartLive();
        } catch {
          toast("This saved view is invalid. Delete it and save a new query.");
        }
      }),
    );
  $("#saved-views")
    .querySelectorAll("[data-delete-view]")
    .forEach((button) =>
      button.addEventListener("click", () => {
        state.saved.splice(Number(button.dataset.deleteView), 1);
        persistViews();
        renderSaved();
      }),
    );
}
$("#share").addEventListener("click", async () => {
  const url = new URL(location.href);
  url.search = "";
  url.hash = new URLSearchParams({
    metric: state.settings.metric,
    agg: state.settings.aggregation,
    range: state.settings.range,
    ...(state.settings.range === "custom"
      ? { from: state.settings.from, to: state.settings.to }
      : {}),
    filters: JSON.stringify(state.settings.filters),
  }).toString();
  try {
    await navigator.clipboard.writeText(url.href);
    toast(
      "Query link copied. It contains filters but no API URL, key, or data.",
    );
  } catch {
    toast("Clipboard unavailable. Save the view on this browser instead.");
  }
});
// The address can carry a view to open, a query to run, or both.
function applyAddress() {
  if (!location.hash || location.hash.length > 10000) return "overview";
  let params;
  try {
    params = new URLSearchParams(location.hash.slice(1));
  } catch {
    return "overview";
  }
  const view = views[params.get("view")] ? params.get("view") : "";
  if (!params.has("metric")) return view || "overview";
  try {
    const settings = {
      metric: params.get("metric"),
      aggregation: params.get("agg"),
      range: params.get("range"),
      from: params.get("from"),
      to: params.get("to"),
      filters: JSON.parse(params.get("filters") || "{}"),
    };
    queryParams(settings);
    state.settings = settings;
    pendingSharedView = structuredClone(settings);
    toast("Shared query loaded. Connect your API to read its data.");
  } catch {
    toast("The shared query link is invalid. Showing the default workspace.");
  }
  return view || "overview";
}

// --- Find a metric ----------------------------------------------------------

function renderCommand() {
  const query = $("#command-search").value.toLowerCase();
  const items = state.metrics
    .filter((metric) => metric.metric.toLowerCase().includes(query))
    .slice(0, 30);
  $("#command-results").innerHTML =
    items
      .map(
        (item, i) =>
          `<button data-command="${i}">${escape(item.metric)}<span>${escape(item.kind)}</span></button>`,
      )
      .join("") ||
    '<div class="empty-state"><strong>No matching metrics</strong></div>';
  $("#command-results")
    .querySelectorAll("button")
    .forEach((button) =>
      button.addEventListener("click", () => {
        $("#command-dialog").close();
        selectMetric(items[Number(button.dataset.command)]);
      }),
    );
}
function openCommand() {
  openDialog("#command-dialog");
  $("#command-search").value = "";
  renderCommand();
  $("#command-search").focus();
}
$("#command-button").addEventListener("click", openCommand);
$("#command-search").addEventListener("input", renderCommand);
$("#command-dialog").addEventListener("keydown", (event) => {
  const buttons = [...$("#command-results").querySelectorAll("button")],
    index = buttons.indexOf(document.activeElement);
  if (event.key === "ArrowDown" && buttons.length) {
    event.preventDefault();
    buttons[(index + 1) % buttons.length].focus();
  }
  if (event.key === "ArrowUp" && buttons.length) {
    event.preventDefault();
    buttons[(index - 1 + buttons.length) % buttons.length].focus();
  }
  if (event.key === "Enter" && event.target === $("#command-search")) {
    event.preventDefault();
    buttons[0]?.click();
  }
});
document.addEventListener("keydown", (event) => {
  if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
    event.preventDefault();
    openCommand();
  }
});

// --- Dead letters -----------------------------------------------------------

const deadLetters = createDeadLetters({
  getClient: () => state.client,
  onUnauthorized: rejectKey,
  onSummary(update) {
    state.deadLetters = update;
    renderHealth();
  },
  // From a dead letter to the chart of what it carried, around the time its
  // data belongs to.
  explore(metric, at) {
    if (!metric || !Number.isFinite(at)) return;
    const known = state.metrics.find((item) => item.metric === metric);
    state.settings = {
      metric,
      aggregation: defaultAggregation(known),
      range: "custom",
      from: new Date(at - 30 * 60000).toISOString(),
      to: new Date(at + 30 * 60000).toISOString(),
      filters: {},
    };
    if (![...$("#metric").options].some((option) => option.value === metric))
      $("#metric").add(new Option(metric, metric));
    stopLive();
    syncControls();
    setView("explore");
    runQuery();
  },
});

const initialView = applyAddress();
updateConnection();
renderSaved();
renderActivity();
renderHealth();
setView(initialView);
loadCatalog({ start: true });
