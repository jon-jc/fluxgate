// Logic with no DOM in it, so every rule here can be tested in Node.

// Categorical series colors, in a fixed order that is never cycled. The order
// is what keeps neighbours distinguishable under protanopia and deuteranopia:
// both lists pass lightness-band, chroma, colour-vision-deficiency and
// normal-vision separation checks against this dashboard's card surfaces.
// Three light-mode slots sit below 3:1 on white, which is why the legend and
// the data table are always present: a value is never readable by colour alone.
export const palette = {
  light: [
    "#2a78d6",
    "#eb6834",
    "#1baf7a",
    "#eda100",
    "#e87ba4",
    "#008300",
    "#6250d6",
    "#e34948",
  ],
  dark: [
    "#3987e5",
    "#d95926",
    "#199e70",
    "#c98500",
    "#d55181",
    "#0ca30c",
    "#9085e9",
    "#e66767",
  ],
};
// A ninth series is never given a generated colour; it waits for a free slot.
export const MAX_CHARTED = palette.light.length;

export const aggregations = [
  "sum",
  "count",
  "avg",
  "min",
  "max",
  "last",
  "p50",
  "p90",
  "p95",
  "p99",
];

// Rolling ranges. Up to a day the stored windows are read as they are; past
// that the API merges them into steps sized to the range, or a year of
// one-minute windows would exceed its read budget.
export const ranges = [
  { id: "15m", label: "15 min", from: "-15m", ms: 15 * 60000 },
  { id: "1h", label: "1 hour", from: "-1h", ms: 3600000 },
  { id: "6h", label: "6 hours", from: "-6h", ms: 6 * 3600000 },
  { id: "24h", label: "24 hours", from: "-24h", ms: 24 * 3600000 },
  { id: "7d", label: "7 days", from: "-168h", ms: 7 * 86400000, step: "auto" },
  {
    id: "30d",
    label: "30 days",
    from: "-720h",
    ms: 30 * 86400000,
    step: "auto",
  },
  {
    id: "90d",
    label: "90 days",
    from: "-2160h",
    ms: 90 * 86400000,
    step: "auto",
  },
  {
    id: "1y",
    label: "1 year",
    from: "-8760h",
    ms: 365 * 86400000,
    step: "auto",
  },
];
export const rangeById = (id) => ranges.find((range) => range.id === id);
// Live updates describe single stored windows, so they only make sense on a
// range that reads stored windows.
export const isLiveRange = (id) => {
  const range = rangeById(id);
  return !!range && !range.step;
};
// The API's widest range: 366 days.
const MAX_RANGE_MS = 8784 * 3600000;

// The hour a metric was last heard from, as query settings: the rolling hour
// while it is still reporting, otherwise the hour that ends just after its
// newest window. A metric that went quiet is then shown as it last was, with
// how long ago that was, instead of as nothing at all.
export function latestHour(newestWindow, now = Date.now()) {
  const newest = Date.parse(newestWindow);
  if (!Number.isFinite(newest) || now - newest < 50 * 60000)
    return { range: "1h" };
  // Past the newest window by more than any window is wide. That is still in
  // the past: a metric this close to now is read by the rolling hour above.
  const to = newest + 5 * 60000;
  return {
    range: "custom",
    from: new Date(to - 3600000).toISOString(),
    to: new Date(to).toISOString(),
  };
}

// The shortest rolling range that reaches back to an instant, with a little
// to spare; undefined when even the longest does not.
export function rangeReaching(at, now = Date.now()) {
  if (!Number.isFinite(at)) return undefined;
  return ranges.find((range) => now - at + 2 * 60000 < range.ms)?.id;
}

export const keyOf = (series) =>
  JSON.stringify([
    series.kind,
    Object.entries(series.labels || {}).sort(([a], [b]) => a.localeCompare(b)),
  ]);

export const format = (value, digits = 1) =>
  Number.isFinite(value)
    ? new Intl.NumberFormat("en-US", {
        maximumFractionDigits: digits,
        notation:
          Math.abs(value) >= 1e12 || (value !== 0 && Math.abs(value) < 0.001)
            ? "scientific"
            : Math.abs(value) >= 10000
              ? "compact"
              : "standard",
      }).format(value)
    : "—";

// A value written out in full for a table: 12,107.4 rather than 12.1K. A
// column that abbreviates some rows and not others cannot be compared by eye.
export const formatExact = (value, digits = 3) =>
  Number.isFinite(value)
    ? new Intl.NumberFormat("en-US", {
        maximumFractionDigits: digits,
        notation:
          Math.abs(value) >= 1e15 || (value !== 0 && Math.abs(value) < 1e-6)
            ? "scientific"
            : "standard",
      }).format(value)
    : "—";

// A whole count in full, with separators: 1,284 rather than 1.3K.
export const formatCount = (value) =>
  Number.isFinite(value)
    ? new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 }).format(value)
    : "—";

export const labelOf = (series) =>
  Object.entries(series.labels || {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, v]) => `${k}=${v}`)
    .join(" · ") || "No labels";

export function formatBytes(bytes) {
  if (!Number.isFinite(bytes) || bytes < 0) return "—";
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KB", "MB", "GB"];
  let value = bytes / 1024,
    unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit++;
  }
  return `${value >= 100 ? Math.round(value) : value.toFixed(1)} ${units[unit]}`;
}

// A length of time in the two largest units that matter: "850 ms", "42 s",
// "3 min", "2 h 5 min", "3 d 4 h".
export function formatDuration(ms) {
  if (!Number.isFinite(ms)) return "—";
  ms = Math.abs(ms);
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const seconds = Math.round(ms / 1000);
  if (seconds < 60) return `${seconds} s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24)
    return minutes % 60 ? `${hours} h ${minutes % 60} min` : `${hours} h`;
  const days = Math.floor(hours / 24);
  return hours % 24 ? `${days} d ${hours % 24} h` : `${days} d`;
}

// How long ago something happened, in words a glance can take in. Clocks
// disagree by a little, so a moment slightly in the future is "just now".
export function relativeTime(value, now = Date.now()) {
  const then = typeof value === "number" ? value : Date.parse(value);
  if (!Number.isFinite(then)) return "—";
  const elapsed = now - then;
  if (elapsed < 0)
    return elapsed > -5000 ? "just now" : `in ${formatDuration(-elapsed)}`;
  if (elapsed < 5000) return "just now";
  return `${formatDuration(Math.floor(elapsed / 1000) * 1000)} ago`;
}

// An instant in UTC, written the same way everywhere: 2026-12-01 22:44:02.
export function utc(value, { seconds = true } = {}) {
  const date = new Date(value);
  if (!Number.isFinite(+date)) return "—";
  return date
    .toISOString()
    .slice(0, seconds ? 19 : 16)
    .replace("T", " ");
}

// An identifier shortened in the middle, so both ends stay comparable.
export function shortId(id, head = 8, tail = 4) {
  const text = String(id ?? "");
  return text.length <= head + tail + 1
    ? text
    : `${text.slice(0, head)}…${text.slice(-tail)}`;
}

// Tick values for an axis: round numbers a reader can subtract in their head,
// covering [min, max] in about `count` steps.
export function niceTicks(min, max, count = 5) {
  if (!Number.isFinite(min) || !Number.isFinite(max)) return [];
  if (min === max) {
    const pad = Math.abs(min) || 1;
    min -= pad;
    max += pad;
  }
  const rough = (max - min) / Math.max(1, count - 1),
    power = 10 ** Math.floor(Math.log10(rough)),
    fraction = rough / power,
    step =
      (fraction <= 1
        ? 1
        : fraction <= 2
          ? 2
          : fraction <= 2.5
            ? 2.5
            : fraction <= 5
              ? 5
              : 10) * power;
  const first = Math.floor(min / step) * step,
    ticks = [];
  for (let value = first; value <= max + step * 1e-9; value += step)
    ticks.push(Number(value.toPrecision(12)));
  if (ticks.at(-1) < max) ticks.push(Number((ticks.at(-1) + step).toPrecision(12)));
  return ticks;
}

// Tick positions for a time axis: whole multiples of a round step in UTC, so
// labels read 12:00, 12:15 rather than 12:03:41, and no more than `max`.
const TIME_STEPS = [
  1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440, 2880, 10080, 20160, 43200,
  86400, 129600,
].map((minutes) => minutes * 60000);
export function timeTicks(from, to, max = 7) {
  const span = to - from;
  if (!(span > 0)) return { step: TIME_STEPS[0], ticks: [] };
  const step =
    TIME_STEPS.find((size) => span / size <= max) || TIME_STEPS.at(-1);
  const ticks = [];
  for (let t = Math.ceil(from / step) * step; t <= to; t += step) ticks.push(t);
  return { step, ticks };
}
const tickTime = new Intl.DateTimeFormat("en-GB", {
  hour: "2-digit",
  minute: "2-digit",
  timeZone: "UTC",
});
const tickDay = new Intl.DateTimeFormat("en-GB", {
  day: "numeric",
  month: "short",
  timeZone: "UTC",
});
// A day boundary is labelled with its date, so a range that crosses midnight
// says which day each time belongs to.
export function timeTickLabel(t, step) {
  return step >= 86400000 || t % 86400000 === 0
    ? tickDay.format(t)
    : tickTime.format(t);
}

// How many decimals an axis needs so that neighbouring ticks never round to
// the same label.
export function tickDecimals(ticks) {
  if (ticks.length < 2) return 0;
  const step = Math.abs(ticks[1] - ticks[0]);
  const [, fraction = ""] = String(Number(step.toPrecision(12))).split(".");
  return Math.min(6, fraction.length);
}

export function endpoint(value, currentOrigin) {
  const url = new URL(value || currentOrigin);
  const same = url.origin === currentOrigin;
  if (
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    !["http:", "https:"].includes(url.protocol) ||
    (url.pathname !== "/" && url.pathname !== "")
  )
    throw new Error(
      "Use a service origin, such as https://query.example.com, without a path or credentials.",
    );
  if (!same && url.protocol !== "https:")
    throw new Error(
      "Remote connections require HTTPS. For local data, open http://localhost:8082/dashboard/.",
    );
  return url.origin;
}

export function queryParams({
  metric,
  aggregation,
  range = "1h",
  from,
  to,
  filters = {},
}) {
  if (typeof metric !== "string" || !metric || metric.length > 200)
    throw new Error("Choose a metric.");
  if (!aggregations.includes(aggregation))
    throw new Error("Choose a supported aggregation.");
  const params = new URLSearchParams({ metric, agg: aggregation });
  if (range === "custom") {
    const start = new Date(from),
      end = new Date(to);
    if (!Number.isFinite(+start) || !Number.isFinite(+end) || +start >= +end)
      throw new Error("Choose a valid start and end time.");
    if (end - start > MAX_RANGE_MS)
      throw new Error("Keep the range within 366 days.");
    params.set("from", start.toISOString());
    params.set("to", end.toISOString());
    if (end - start > 24 * 3600000) params.set("step", "auto");
  } else {
    const preset = rangeById(range);
    if (!preset) throw new Error("Choose a supported time range.");
    params.set("from", preset.from);
    if (preset.step) params.set("step", preset.step);
  }
  if (
    !filters ||
    typeof filters !== "object" ||
    Array.isArray(filters) ||
    Object.keys(filters).length > 20
  )
    throw new Error("Use at most 20 label filters.");
  for (const [key, value] of Object.entries(filters)) {
    if (
      !/^[a-zA-Z_][a-zA-Z0-9_]{0,63}$/.test(key) ||
      key.startsWith("__") ||
      typeof value !== "string" ||
      value.length > 256
    )
      throw new Error("Invalid label filter.");
    params.set(`label.${key}`, value);
  }
  return params;
}

export function normalizeResult(data) {
  if (
    !data ||
    typeof data.metric !== "string" ||
    !data.metric ||
    data.metric.length > 200 ||
    !Array.isArray(data.series) ||
    data.series.length > 500 ||
    !Number.isFinite(Date.parse(data.from)) ||
    !Number.isFinite(Date.parse(data.to)) ||
    Date.parse(data.from) >= Date.parse(data.to)
  )
    throw new Error("The query API returned an invalid result.");
  let count = 0;
  const series = data.series.map((item) => {
    if (
      !["counter", "gauge", "histogram"].includes(item.kind) ||
      !item.labels ||
      typeof item.labels !== "object" ||
      Array.isArray(item.labels) ||
      Object.keys(item.labels).length > 20 ||
      Object.values(item.labels).some((value) => typeof value !== "string") ||
      !Array.isArray(item.points)
    )
      throw new Error("The query API returned an invalid series.");
    count += item.points.length;
    if (count > 50000)
      throw new Error(
        "The response exceeds the dashboard’s 50,000-point limit. Narrow your query.",
      );
    const points = item.points
      .map((point) => {
        const t = Date.parse(point.t);
        if (!Number.isFinite(t) || !Number.isFinite(point.v))
          throw new Error("The query API returned an invalid point.");
        return { t, v: point.v };
      })
      .sort((a, b) => a.t - b.t);
    return { ...item, points, key: keyOf(item) };
  });
  return {
    ...data,
    step: typeof data.step === "string" ? data.step.slice(0, 16) : "",
    series,
    pointCount: count,
  };
}

// Keep each bucket's extremes in event-time order. A narrow spike survives
// decimation; the original points remain available to inspection and export.
export function decimate(points, limit = 600) {
  if (points.length <= limit) return points;
  const output = [points[0]],
    width = Math.ceil(
      (points.length - 2) / Math.max(1, Math.floor((limit - 2) / 2)),
    );
  for (let start = 1; start < points.length - 1; start += width) {
    const bucket = points.slice(
      start,
      Math.min(points.length - 1, start + width),
    );
    let min = bucket[0],
      max = bucket[0];
    for (const point of bucket) {
      if (point.v < min.v) min = point;
      if (point.v > max.v) max = point;
    }
    output.push(
      ...(min === max ? [min] : [min, max].sort((a, b) => a.t - b.t)),
    );
  }
  output.push(points.at(-1));
  return output;
}

// Detect gaps before sampling, so removing points never bridges a missing
// interval. The rendering budget applies to the whole series, including gaps.
export function chartSegments(points, limit = 600) {
  const deltas = points
    .slice(1)
    .map((point, i) => point.t - points[i].t)
    .filter((delta) => delta > 0)
    .sort((a, b) => a - b);
  const interval = deltas[Math.floor(deltas.length / 2)] || Infinity;
  let segment = 0;
  const tagged = points.map((point, i) => {
    if (i && point.t - points[i - 1].t > interval * 1.5) segment++;
    return { ...point, segment };
  });
  const groups = [];
  for (const point of decimate(tagged, limit)) {
    if (!groups.length || groups.at(-1)[0].segment !== point.segment)
      groups.push([]);
    groups.at(-1).push(point);
  }
  return groups;
}

// Spreadsheet formula injection is possible even inside a quoted CSV field.
const csvCell = (value) =>
  `"${(typeof value === "string" ? value.replace(/^[=+\-@\t\r]/, (match) => `'${match}`) : String(value)).replaceAll('"', '""')}"`;

export function csv(result) {
  return [
    "metric,kind,labels,window_start,value,truncated",
    ...result.series.flatMap((series) =>
      series.points.map((point) =>
        [
          result.metric,
          series.kind,
          JSON.stringify(series.labels),
          new Date(point.t).toISOString(),
          point.v,
          !!result.truncated,
        ]
          .map(csvCell)
          .join(","),
      ),
    ),
  ].join("\r\n");
}

// Everything a window stores, read one aggregation at a time and laid side
// by side. Percentiles exist only where there is a histogram to estimate
// them from.
const scalarStatistics = ["count", "sum", "avg", "min", "max", "last"];
const percentileStatistics = ["p50", "p90", "p95", "p99"];
export const statisticsFor = (kind) =>
  kind === "histogram" || kind === "mixed"
    ? [...scalarStatistics, ...percentileStatistics]
    : scalarStatistics;

// One row per series per window, newest first, holding every statistic that
// was read for it. `parts` pairs an aggregation with its normalized result.
export function mergeStatistics(parts) {
  const rows = new Map();
  for (const { aggregation, result } of parts)
    for (const series of result.series)
      for (const point of series.points) {
        const key = `${series.key}|${point.t}`;
        let row = rows.get(key);
        if (!row)
          rows.set(
            key,
            (row = {
              t: point.t,
              key: series.key,
              kind: series.kind,
              labels: series.labels,
              values: {},
            }),
          );
        row.values[aggregation] = point.v;
      }
  return [...rows.values()].sort(
    (a, b) => b.t - a.t || a.key.localeCompare(b.key),
  );
}

export function statisticsCSV(metric, columns, rows) {
  return [
    ["metric", "kind", "labels", "window_start", ...columns].join(","),
    ...rows.map((row) =>
      [
        metric,
        row.kind,
        JSON.stringify(row.labels),
        new Date(row.t).toISOString(),
        ...columns.map((column) =>
          Number.isFinite(row.values[column]) ? row.values[column] : "",
        ),
      ]
        .map(csvCell)
        .join(","),
    ),
  ].join("\r\n");
}

// The metric catalog as a spreadsheet: one row per metric and kind.
export function catalogCSV(metrics) {
  return [
    "metric,kind,series,oldest_window,newest_window",
    ...metrics.map((metric) =>
      [
        metric.metric,
        metric.kind,
        Number.isFinite(metric.series_count) ? metric.series_count : "",
        metric.oldest_window || "",
        metric.newest_window || "",
      ]
        .map(csvCell)
        .join(","),
    ),
  ].join("\r\n");
}

// --- Dead letters -----------------------------------------------------------

const DEAD_LETTER_ID = /^[0-9a-f]{32}$/;
const text = (value, max) =>
  typeof value === "string" ? value.slice(0, max) : "";
const whole = (value) =>
  Number.isFinite(value) && value >= 0 ? Math.floor(value) : 0;
const instant = (value) =>
  typeof value === "string" && Number.isFinite(Date.parse(value))
    ? Date.parse(value)
    : null;
const kinds = ["counter", "gauge", "histogram"];

function normalizeDeadLetterFields(item) {
  if (
    !item ||
    typeof item !== "object" ||
    !DEAD_LETTER_ID.test(item.id) ||
    !["open", "resolved"].includes(item.state) ||
    !["invalid_envelope", "delivery_exhausted"].includes(item.reason) ||
    instant(item.dead_lettered_at) === null
  )
    throw new Error("The query API returned an invalid dead letter.");
  const windows = whole(item.windows);
  return {
    id: item.id,
    state: item.state,
    reason: item.reason,
    detail: text(item.detail, 1024),
    batchId: text(item.batch_id, 255),
    requestId: text(item.request_id, 255),
    deadLetteredAt: instant(item.dead_lettered_at),
    publishedAt: instant(item.published_at),
    receivedAt: instant(item.received_at),
    resolvedAt: instant(item.resolved_at),
    deliveryAttempts: whole(item.delivery_attempts),
    payloadBytes: whole(item.payload_bytes),
    points: whole(item.points),
    firstPointAt: instant(item.first_point_at),
    lastPointAt: instant(item.last_point_at),
    windows,
    windowsCommitted: Math.min(windows, whole(item.windows_committed)),
    metrics: (Array.isArray(item.metrics) ? item.metrics : [])
      .slice(0, 20)
      .filter((metric) => metric && typeof metric.metric === "string")
      .map((metric) => ({
        metric: text(metric.metric, 200),
        kind: kinds.includes(metric.kind) ? metric.kind : "",
        points: whole(metric.points),
      })),
    metricsTruncated: item.metrics_truncated === true,
  };
}

// The page of a dead-letter listing, checked before anything is drawn from it.
export function normalizeDeadLetterPage(data) {
  if (
    !data ||
    !Array.isArray(data.dead_letters) ||
    data.dead_letters.length > 200 ||
    !data.summary ||
    typeof data.summary !== "object"
  )
    throw new Error("The query API returned an invalid dead-letter list.");
  const summary = data.summary;
  return {
    items: data.dead_letters.map(normalizeDeadLetterFields),
    nextCursor: text(data.next_cursor, 128),
    summary: {
      open: whole(summary.open),
      resolved: whole(summary.resolved),
      openUnreadable: whole(summary.open_unreadable),
      openPoints: whole(summary.open_points),
      newestAt: instant(summary.newest_at),
      oldestOpenAt: instant(summary.oldest_open_at),
      checkedAt: instant(summary.checked_at),
    },
  };
}

export function normalizeDeadLetterDetail(data) {
  const item = normalizeDeadLetterFields(data);
  return {
    ...item,
    sample: (Array.isArray(data.sample) ? data.sample : [])
      .slice(0, 20)
      .filter(
        (point) =>
          point &&
          typeof point.metric === "string" &&
          Number.isFinite(point.value),
      )
      .map((point) => ({
        metric: text(point.metric, 200),
        kind: kinds.includes(point.kind) ? point.kind : "",
        value: point.value,
        timestamp: instant(point.timestamp),
        labels: Object.fromEntries(
          Object.entries(
            point.labels && typeof point.labels === "object"
              ? point.labels
              : {},
          )
            .slice(0, 20)
            .filter(([, value]) => typeof value === "string")
            .map(([key, value]) => [text(key, 64), text(value, 256)]),
        ),
      })),
    windowList: (Array.isArray(data.window_list) ? data.window_list : [])
      .slice(0, 2000)
      .filter((window) => window && instant(window.start) !== null)
      .map((window) => ({
        start: instant(window.start),
        committed: window.committed === true,
      })),
    rawPreview: text(data.raw_preview, 8192),
    rawTruncated: data.raw_truncated === true,
  };
}

// What a dead letter means for the reader's data, in one word and a tone.
// The API reports a state and a reason; this is the judgement a person makes
// from the two together with how many windows are stored.
export function deadLetterStatus(item) {
  if (item.state === "resolved")
    return {
      key: "recovered",
      label: "Recovered",
      tone: "good",
      summary: "Every window this batch feeds is stored. Nothing is missing.",
    };
  if (item.reason === "invalid_envelope")
    return {
      key: "unreadable",
      label: "Unreadable",
      tone: "critical",
      summary:
        "The payload could not be decoded, so its data was never stored and it cannot be replayed as it is.",
    };
  if (item.windowsCommitted > 0)
    return {
      key: "partial",
      label: "Partly stored",
      tone: "warning",
      summary: `${item.windowsCommitted} of ${item.windows} windows are stored. The rest of this batch is missing.`,
    };
  return {
    key: "missing",
    label: "Missing",
    tone: "critical",
    summary:
      "This batch was accepted but its data is not in your rollups. It can be replayed once the cause is fixed.",
  };
}

// Whether an empty dead-letter list can be believed. The pipeline reports when
// it last read the queue; past two minutes without a report, or with none at
// all, nothing is looking and "no dead letters" is not good news.
export const CHECK_STALE_MS = 120000;
export function queueCheck(checkedAt, now = Date.now()) {
  if (!Number.isFinite(checkedAt)) return "never";
  return now - checkedAt <= CHECK_STALE_MS ? "fresh" : "stale";
}

// The overall verdict for a tenant's dead letters: one of four situations,
// each with a headline a glance can act on.
export function deadLetterVerdict(summary, now = Date.now()) {
  const check = queueCheck(summary.checkedAt, now);
  if (summary.open > 0)
    return {
      tone: "critical",
      key: "open",
      headline:
        summary.open === 1
          ? "1 batch needs attention"
          : `${formatCount(summary.open)} batches need attention`,
      check,
    };
  if (check !== "fresh")
    return {
      tone: "warning",
      key: "unchecked",
      headline: "The dead-letter queue is not being read",
      check,
    };
  return {
    tone: "good",
    key: "clear",
    headline: "No dead letters",
    check,
  };
}

export function deadLettersCSV(items) {
  const iso = (value) => (value === null ? "" : new Date(value).toISOString());
  return [
    "id,status,reason,detail,batch_id,request_id,dead_lettered_at,published_at,received_at,resolved_at,delivery_attempts,payload_bytes,points,windows,windows_committed,metrics",
    ...items.map((item) =>
      [
        item.id,
        deadLetterStatus(item).label,
        item.reason,
        item.detail,
        item.batchId,
        item.requestId,
        iso(item.deadLetteredAt),
        iso(item.publishedAt),
        iso(item.receivedAt),
        iso(item.resolvedAt),
        item.deliveryAttempts || "",
        item.payloadBytes,
        item.points,
        item.windows,
        item.windowsCommitted,
        item.metrics.map((metric) => `${metric.metric} (${metric.points})`).join("; "),
      ]
        .map(csvCell)
        .join(","),
    ),
  ].join("\r\n");
}

// --- Server-sent events -----------------------------------------------------

export class SSEParser {
  buffer = "";
  data = [];
  type = "";
  size = 0;
  // Per the SSE specification the id buffer survives across events, and the
  // last event ID is updated whenever a frame ends -- including a frame with
  // an id and no data, which the server sends to hand over a position.
  idBuffer = "";
  lastEventId = "";
  constructor(onEvent, onRetry = () => {}, onReset = () => {}) {
    this.onEvent = onEvent;
    this.onRetry = onRetry;
    this.onReset = onReset;
  }
  push(chunk) {
    this.buffer += chunk;
    if (this.buffer.length > 262144)
      throw new Error("Live event exceeds the dashboard buffer limit.");
    let end;
    while ((end = this.buffer.indexOf("\n")) !== -1) {
      const line = this.buffer.slice(0, end).replace(/\r$/, "");
      this.buffer = this.buffer.slice(end + 1);
      if (!line) {
        this.lastEventId = this.idBuffer;
        if (this.type === "rollup" && this.data.length)
          this.onEvent(JSON.parse(this.data.join("\n")));
        if (this.type === "reset" && this.data.length)
          this.onReset(JSON.parse(this.data.join("\n")));
        this.data = [];
        this.type = "";
        this.size = 0;
        continue;
      }
      if (line.startsWith(":")) continue;
      const separator = line.indexOf(":");
      const field = separator < 0 ? line : line.slice(0, separator);
      const value =
        separator < 0 ? "" : line.slice(separator + 1).replace(/^ /, "");
      if (field === "event") this.type = value;
      if (field === "id" && !value.includes("\0") && value.length <= 512)
        this.idBuffer = value;
      if (field === "data") {
        this.size += value.length;
        if (this.size > 131072)
          throw new Error("Live event exceeds the dashboard buffer limit.");
        this.data.push(value);
      }
      if (field === "retry" && /^\d+$/.test(value))
        this.onRetry(Math.max(1000, Math.min(60000, Number(value))));
    }
  }
}

export async function readJSON(response, limit = 16 * 1024 * 1024) {
  const reader = response.body.getReader(),
    chunks = [];
  let size = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      if (size > limit)
        throw new Error("Response too large. Narrow the query.");
      chunks.push(value);
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
  const joined = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    joined.set(chunk, offset);
    offset += chunk.length;
  }
  return JSON.parse(new TextDecoder().decode(joined));
}

export class APIClient {
  constructor(origin, token) {
    this.origin = origin;
    this.token = token;
  }
  async get(path, params = new URLSearchParams(), signal) {
    const combined = signal
      ? AbortSignal.any([signal, AbortSignal.timeout(12000)])
      : AbortSignal.timeout(12000);
    const query = params.toString();
    const response = await fetch(
      `${this.origin}${path}${query ? `?${query}` : ""}`,
      {
        headers: {
          Authorization: `Bearer ${this.token}`,
          Accept: "application/json",
        },
        credentials: "omit",
        redirect: "error",
        cache: "no-store",
        referrerPolicy: "no-referrer",
        signal: combined,
      },
    );
    if (!response.ok) {
      const error = new Error(
        response.status === 401
          ? "Your API key was rejected. Reconnect with a valid tenant key."
          : response.status === 422
            ? "The query exceeds a limit or contains an invalid parameter. Narrow the range or add labels."
            : response.status === 429 || response.status === 503
              ? "The query service is busy. Wait before retrying."
              : `Query service returned HTTP ${response.status}.`,
      );
      error.status = response.status;
      error.retryAfter = response.headers.get("Retry-After");
      error.requestId = response.headers.get("X-Request-Id");
      await response.body?.cancel();
      throw error;
    }
    return readJSON(response);
  }
  metrics(signal) {
    return this.get(
      "/v1/metrics",
      new URLSearchParams({ limit: "1000" }),
      signal,
    );
  }
  labels(metric, label, signal) {
    return this.get(
      "/v1/labels",
      new URLSearchParams({ metric, ...(label ? { label } : {}) }),
      signal,
    );
  }
  query(settings, signal) {
    return this.get("/v1/query", queryParams(settings), signal);
  }
  // One page of the tenant's dead letters, newest first, with its summary.
  deadLetters({ state = "", cursor = "", limit = 50 } = {}, signal) {
    const params = new URLSearchParams({ limit: String(limit) });
    if (state) params.set("state", state);
    if (cursor) params.set("cursor", cursor);
    return this.get("/v1/dead-letters", params, signal);
  }
  // One dead letter in full. The ID is checked first: it becomes part of the
  // path, and only the form the API issues may be put there.
  deadLetter(id, signal) {
    if (!DEAD_LETTER_ID.test(id))
      return Promise.reject(new Error("That is not a dead-letter ID."));
    return this.get(`/v1/dead-letters/${id}`, undefined, signal);
  }
}
