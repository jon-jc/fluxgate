// Deterministic synthetic fixtures; no demo value is presented as production.
import { rangeById } from "./core.js";

const metrics = [
  ["http.requests", "counter", "Request volume", "sum"],
  ["http.request.duration_ms", "histogram", "Request latency", "p95"],
  ["queue.depth", "gauge", "Queue depth", "last"],
  ["worker.processing_ms", "histogram", "Processing time", "p95"],
  ["cache.hit_ratio", "gauge", "Cache hit ratio", "avg"],
  ["http.errors", "counter", "Request errors", "sum"],
  ["system.cpu_percent", "gauge", "CPU utilization", "avg"],
  ["db.query.duration_ms", "histogram", "Database latency", "p95"],
];
export const demoMetrics = metrics.map(
  ([metric, kind, title, aggregation]) => ({
    metric,
    kind,
    title,
    aggregation,
    series_count: 3,
  }),
);
const regions = ["us-central1", "us-east1", "europe-west1"];
const bases = {
  "http.requests": 38000,
  "http.request.duration_ms": 85,
  "queue.depth": 36,
  "worker.processing_ms": 24,
  "cache.hit_ratio": 0.96,
  "http.errors": 35,
  "system.cpu_percent": 48,
  "db.query.duration_ms": 12,
};
// How far back each demo metric reaches, so the catalog is not uniform.
const reach = [
  364, 364, 92, 30, 30, 364, 7, 30,
].map((days) => days * 86400000);

// The steps the real API chooses from for `step=auto`: the finest that keeps
// a series at or under 720 points.
const steps = [1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440].map(
  (minutes) => minutes * 60000,
);
const stepLabel = (ms) =>
  ms % 3600000 === 0 ? `${ms / 3600000}h` : `${ms / 60000}m`;

const MINUTE = 60000,
  HOUR = 3600000;

// Six dead letters covering every situation a reader can meet: data missing,
// partly stored, unreadable, and recovered three different ways.
function demoDeadLetters(now) {
  const minute = Math.floor(now / MINUTE) * MINUTE;
  const iso = (ms) => new Date(ms).toISOString();
  const windows = (start, count, committed) =>
    Array.from({ length: count }, (_, i) => ({
      start: iso(start + i * MINUTE),
      committed: i < committed,
    }));
  const sample = (metric, kind, start, values, labels) =>
    values.map((value, i) => ({
      metric,
      kind,
      value,
      timestamp: iso(start + i * 7000),
      labels,
    }));

  const missingAt = minute - 14 * MINUTE,
    partialAt = minute - 52 * MINUTE,
    unreadableAt = minute - 3 * HOUR - 11 * MINUTE,
    replayedAt = minute - 9 * HOUR,
    lostAckAt = minute - 26 * HOUR,
    oldAt = minute - 4 * 24 * HOUR;

  return [
    {
      id: "5f0c1d0a8a7b4c3e9d2f1a0b6c7d8e9f",
      state: "open",
      reason: "delivery_exhausted",
      detail:
        "The payload is valid; every delivery attempt failed before its data could be committed.",
      batch_id: "9f2c1a4be6d84f0fa1c3e7b25d908146",
      request_id: "6b1f0d2c9a3e4f5d",
      dead_lettered_at: iso(missingAt),
      published_at: iso(missingAt - 9 * MINUTE),
      received_at: iso(missingAt - 9 * MINUTE - 40),
      delivery_attempts: 20,
      payload_bytes: 18234,
      points: 200,
      first_point_at: iso(missingAt - 11 * MINUTE),
      last_point_at: iso(missingAt - 9 * MINUTE - 4000),
      windows: 2,
      windows_committed: 0,
      metrics: [
        { metric: "http.request.duration_ms", kind: "histogram", points: 180 },
        { metric: "http.requests", kind: "counter", points: 20 },
      ],
      sample: [
        ...sample(
          "http.request.duration_ms",
          "histogram",
          missingAt - 11 * MINUTE,
          [84.2, 91.7, 79.4, 412.9, 88.1],
          { region: "us-central1", service: "checkout" },
        ),
        ...sample("http.requests", "counter", missingAt - 10 * MINUTE, [1, 1], {
          region: "us-central1",
          service: "checkout",
          status: "200",
        }),
      ],
      window_list: windows(missingAt - 11 * MINUTE, 2, 0),
    },
    {
      id: "2ab47d91c05e4f18a3c6e0b9d7f15a42",
      state: "open",
      reason: "delivery_exhausted",
      detail:
        "The payload is valid; every delivery attempt failed before its data could be committed.",
      batch_id: "41d07c9e2f5a4b60b8e913a7c64d2f05",
      request_id: "0c8e7a1b5d2f4936",
      dead_lettered_at: iso(partialAt),
      published_at: iso(partialAt - 8 * MINUTE),
      received_at: iso(partialAt - 8 * MINUTE - 55),
      delivery_attempts: 20,
      payload_bytes: 46810,
      points: 500,
      first_point_at: iso(partialAt - 11 * MINUTE),
      last_point_at: iso(partialAt - 8 * MINUTE - 2000),
      windows: 3,
      windows_committed: 1,
      metrics: [
        { metric: "worker.processing_ms", kind: "histogram", points: 320 },
        { metric: "queue.depth", kind: "gauge", points: 120 },
        { metric: "http.errors", kind: "counter", points: 60 },
      ],
      sample: [
        ...sample(
          "worker.processing_ms",
          "histogram",
          partialAt - 11 * MINUTE,
          [22.4, 25.1, 19.8, 31.6],
          { region: "europe-west1", queue: "orders" },
        ),
        ...sample("queue.depth", "gauge", partialAt - 10 * MINUTE, [36, 41], {
          region: "europe-west1",
          queue: "orders",
        }),
      ],
      window_list: windows(partialAt - 11 * MINUTE, 3, 1),
    },
    {
      id: "7e3319bb04d24a6c8f51d0e2a9b3c764",
      state: "open",
      reason: "invalid_envelope",
      detail: 'unsupported schema version "2" (this build understands "1")',
      batch_id: "c7a2e15d90b34f8e8d16f0a39b7c4e21",
      request_id: "f31a9c7e04b6428d",
      dead_lettered_at: iso(unreadableAt),
      published_at: iso(unreadableAt - 2 * MINUTE),
      delivery_attempts: 20,
      payload_bytes: 11902,
      points: 120,
      windows: 0,
      windows_committed: 0,
      metrics: [],
      sample: [],
      window_list: [],
      raw_preview:
        '{"schema_version":"2","batch_id":"c7a2e15d90b34f8e8d16f0a39b7c4e21","tenant_id":"demo","received_at":"' +
        iso(unreadableAt - 2 * MINUTE) +
        '","encoding":"columnar","columns":{"metric":["system.cpu_percent","system.cpu_percent","system.cpu_percent"],"value":[47.2,51.9,49.4],"timestamp":[',
      raw_truncated: true,
    },
    {
      id: "19c8a05e7f3b4d92b6a4c1e8f0d75a31",
      state: "resolved",
      reason: "delivery_exhausted",
      detail:
        "The payload is valid; every delivery attempt failed before its data could be committed.",
      batch_id: "58e0b3f7a1c9426d9f4e2a80d7b513c6",
      request_id: "a94d2e6f8c017b35",
      dead_lettered_at: iso(replayedAt),
      published_at: iso(replayedAt - 12 * MINUTE),
      received_at: iso(replayedAt - 12 * MINUTE - 30),
      resolved_at: iso(replayedAt + 34 * MINUTE),
      delivery_attempts: 20,
      payload_bytes: 27455,
      points: 300,
      first_point_at: iso(replayedAt - 14 * MINUTE),
      last_point_at: iso(replayedAt - 12 * MINUTE - 3000),
      windows: 2,
      windows_committed: 2,
      metrics: [
        { metric: "db.query.duration_ms", kind: "histogram", points: 300 },
      ],
      sample: sample(
        "db.query.duration_ms",
        "histogram",
        replayedAt - 14 * MINUTE,
        [11.2, 13.8, 9.6, 12.4, 58.3],
        { region: "us-east1", database: "orders" },
      ),
      window_list: windows(replayedAt - 14 * MINUTE, 2, 2),
    },
    {
      id: "64f2d7a9038c4e51a9d3b7f0c2e68145",
      state: "resolved",
      reason: "delivery_exhausted",
      detail:
        "The payload is valid; every delivery attempt failed before its data could be committed.",
      batch_id: "0b96e4a2d7f14c38a5e0c1937f6d8b24",
      request_id: "3e7f1b9a6c02d584",
      dead_lettered_at: iso(lostAckAt),
      published_at: iso(lostAckAt - 15 * MINUTE),
      received_at: iso(lostAckAt - 15 * MINUTE - 20),
      // Stored before it was set aside: an acknowledgement that never arrived.
      resolved_at: iso(lostAckAt + 3000),
      delivery_attempts: 20,
      payload_bytes: 9120,
      points: 100,
      first_point_at: iso(lostAckAt - 16 * MINUTE),
      last_point_at: iso(lostAckAt - 15 * MINUTE - 1000),
      windows: 1,
      windows_committed: 1,
      metrics: [{ metric: "cache.hit_ratio", kind: "gauge", points: 100 }],
      sample: sample(
        "cache.hit_ratio",
        "gauge",
        lostAckAt - 16 * MINUTE,
        [0.962, 0.958, 0.971],
        { region: "us-central1", cache: "sessions" },
      ),
      window_list: windows(lostAckAt - 16 * MINUTE, 1, 1),
    },
    {
      id: "3d1f86c2e9a74b0795c4e1a8d6f2b3c0",
      state: "resolved",
      reason: "delivery_exhausted",
      detail:
        "The payload is valid; every delivery attempt failed before its data could be committed.",
      batch_id: "e25a7d0c64b94f13b7a8d2095c1e6f48",
      request_id: "7c4b0e2d9f5a1368",
      dead_lettered_at: iso(oldAt),
      published_at: iso(oldAt - 20 * MINUTE),
      received_at: iso(oldAt - 20 * MINUTE - 35),
      resolved_at: iso(oldAt + 2 * HOUR + 6 * MINUTE),
      delivery_attempts: 20,
      payload_bytes: 61240,
      points: 800,
      first_point_at: iso(oldAt - 23 * MINUTE),
      last_point_at: iso(oldAt - 20 * MINUTE - 1000),
      windows: 4,
      windows_committed: 4,
      metrics: [
        { metric: "http.requests", kind: "counter", points: 520 },
        { metric: "http.errors", kind: "counter", points: 180 },
        { metric: "system.cpu_percent", kind: "gauge", points: 100 },
      ],
      sample: sample(
        "http.requests",
        "counter",
        oldAt - 23 * MINUTE,
        [1, 1, 1, 1],
        { region: "us-east1", service: "search", status: "200" },
      ),
      window_list: windows(oldAt - 23 * MINUTE, 4, 4),
    },
  ];
}

const listFields = new Set([
  "sample",
  "window_list",
  "raw_preview",
  "raw_truncated",
]);

export class DemoClient {
  async metrics() {
    const now = Math.floor(Date.now() / MINUTE) * MINUTE;
    return {
      metrics: demoMetrics.map((metric, i) => ({
        ...metric,
        oldest_window: new Date(now - reach[i]).toISOString(),
        newest_window: new Date(now).toISOString(),
      })),
    };
  }
  async labels(metric, label) {
    return label
      ? { metric, label, values: label === "region" ? regions : ["checkout"] }
      : { metric, labels: ["region", "service"] };
  }
  async query(settings) {
    const custom = settings.range === "custom";
    const end = custom ? +new Date(settings.to) : Date.now();
    const duration = custom
      ? end - +new Date(settings.from)
      : rangeById(settings.range)?.ms || HOUR;
    const start = end - duration;
    const metric = demoMetrics.find((item) => item.metric === settings.metric);
    if (!metric)
      return {
        metric: settings.metric,
        kind: "mixed",
        aggregation: settings.aggregation,
        from: new Date(start).toISOString(),
        to: new Date(end).toISOString(),
        series: [],
        truncated: false,
        warnings: [
          "This metric is not in the synthetic demo. Connect your API to run the shared query.",
        ],
      };
    // Stored windows are a minute wide. Past a day they are merged into the
    // finest step that keeps a series at 720 points or fewer, as the API does.
    const merged = duration > 24 * HOUR;
    const step = merged
      ? steps.find((size) => duration / size <= 720) || steps.at(-1)
      : MINUTE;
    const perStep = step / MINUTE;
    const series = regions
      .map((region, i) => {
        const points = [];
        for (let t = Math.ceil(start / step) * step; t < end; t += step) {
          const n = Math.floor(t / MINUTE),
            day = (t / 86400000) * 2 * Math.PI;
          // Stored windows wobble minute to minute. Merged steps average that
          // away, leaving the daily and weekly rhythm and a slow drift.
          const wave = merged
            ? Math.sin(day + i * 0.6) * 0.16 +
              Math.sin(day / 7 + i) * 0.07 +
              Math.sin(day / 61 + i * 2) * 0.09
            : Math.sin(n / 9 + i) * 0.12 + Math.sin(n / 3.7 + i * 2) * 0.055;
          const burst = merged
            ? Math.max(0, Math.sin(day / 3.1 + i * 1.7)) ** 24 * 0.5
            : Math.max(0, Math.sin(n / 31 + i * 0.3)) ** 16;
          let v =
            bases[metric.metric] * (1 + wave + burst * 0.6) * (1 - i * 0.18);
          if (metric.metric === "cache.hit_ratio")
            v = Math.min(0.999, 0.965 + wave * 0.09 - burst * 0.03 - i * 0.004);
          if (
            ["counter"].includes(metric.kind) ||
            metric.metric === "queue.depth"
          )
            v = Math.round(v);
          if (settings.aggregation === "count")
            v =
              (metric.kind === "counter" ? Math.round(v) : 240 + i * 10) *
              perStep;
          else if (metric.kind === "histogram")
            v *=
              {
                p50: 0.6,
                p90: 0.9,
                p95: 1,
                p99: 1.3,
                avg: 0.65,
                min: 0.2,
                max: 1.5,
                sum: 156 * perStep,
                last: 0.8,
              }[settings.aggregation] || 1;
          else if (metric.kind === "counter")
            v = ["avg", "min", "max", "last"].includes(settings.aggregation)
              ? 1
              : v * perStep;
          points.push({ t: new Date(t).toISOString(), v });
        }
        return {
          kind: metric.kind,
          labels: { region, service: "checkout" },
          points,
        };
      })
      .filter((item) =>
        Object.entries(settings.filters || {}).every(
          ([key, value]) => item.labels[key] === value,
        ),
      );
    const percentile = settings.aggregation.startsWith("p");
    return {
      metric: metric.metric,
      kind: metric.kind,
      aggregation: settings.aggregation,
      from: new Date(start).toISOString(),
      to: new Date(end).toISOString(),
      ...(merged ? { step: stepLabel(step) } : {}),
      series: percentile && metric.kind !== "histogram" ? [] : series,
      truncated: false,
      warnings:
        percentile && metric.kind !== "histogram"
          ? ["Percentiles require histogram data."]
          : [],
    };
  }
  async deadLetters({ state = "", cursor = "", limit = 50 } = {}) {
    const now = Date.now(),
      all = demoDeadLetters(now);
    const matching = all.filter((item) => !state || item.state === state);
    const offset = Number(cursor) || 0;
    const page = matching.slice(offset, offset + limit);
    const open = all.filter((item) => item.state === "open");
    return {
      dead_letters: page.map((item) =>
        Object.fromEntries(
          Object.entries(item).filter(([key]) => !listFields.has(key)),
        ),
      ),
      ...(offset + limit < matching.length
        ? { next_cursor: String(offset + limit) }
        : {}),
      summary: {
        open: open.length,
        resolved: all.length - open.length,
        open_unreadable: open.filter(
          (item) => item.reason === "invalid_envelope",
        ).length,
        open_points: open.reduce((sum, item) => sum + item.points, 0),
        newest_at: all[0].dead_lettered_at,
        oldest_open_at: open.at(-1)?.dead_lettered_at,
        checked_at: new Date(now - 8000).toISOString(),
      },
    };
  }
  async deadLetter(id) {
    const item = demoDeadLetters(Date.now()).find((entry) => entry.id === id);
    if (item) return item;
    const error = new Error("No dead letter has that ID.");
    error.status = 404;
    throw error;
  }
}
