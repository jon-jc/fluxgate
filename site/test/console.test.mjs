// Rules the console's new views depend on, tested without a browser.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  APIClient,
  CHECK_STALE_MS,
  MAX_CHARTED,
  catalogCSV,
  deadLetterStatus,
  deadLetterVerdict,
  deadLettersCSV,
  formatBytes,
  formatCount,
  formatDuration,
  isLiveRange,
  latestHour,
  mergeStatistics,
  niceTicks,
  normalizeDeadLetterDetail,
  normalizeDeadLetterPage,
  normalizeResult,
  palette,
  queryParams,
  queueCheck,
  rangeReaching,
  ranges,
  relativeTime,
  shortId,
  statisticsCSV,
  statisticsFor,
  tickDecimals,
  timeTickLabel,
  timeTicks,
  utc,
} from "../../internal/dashboard/web/core.js";
import { DemoClient } from "../../internal/dashboard/web/demo.js";

const web = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../internal/dashboard/web",
);
const id = (n) => n.toString(16).padStart(32, "0");
const letter = (overrides = {}) => ({
  id: id(1),
  state: "open",
  reason: "delivery_exhausted",
  detail: "every delivery attempt failed",
  batch_id: "batch-1",
  request_id: "req-1",
  dead_lettered_at: "2026-11-03T12:05:00Z",
  published_at: "2026-11-03T12:04:00Z",
  received_at: "2026-11-03T12:03:59Z",
  delivery_attempts: 5,
  payload_bytes: 2048,
  points: 10,
  windows: 2,
  windows_committed: 0,
  metrics: [{ metric: "http.requests", kind: "counter", points: 10 }],
  ...overrides,
});
const summary = (overrides = {}) => ({
  open: 0,
  resolved: 0,
  open_unreadable: 0,
  open_points: 0,
  ...overrides,
});

test("ranges up to a day read stored windows; longer ones ask for merged steps", () => {
  const params = (settings) =>
    Object.fromEntries(
      queryParams({ metric: "m", aggregation: "sum", ...settings }),
    );
  assert.deepEqual(params({ range: "24h" }), {
    metric: "m",
    agg: "sum",
    from: "-24h",
  });
  // The API reads durations in hours at most; a day is not a unit it knows.
  for (const [range, from] of [
    ["7d", "-168h"],
    ["30d", "-720h"],
    ["90d", "-2160h"],
    ["1y", "-8760h"],
  ])
    assert.deepEqual(params({ range }), {
      metric: "m",
      agg: "sum",
      from,
      step: "auto",
    });
  assert.throws(() => params({ range: "2w" }), /supported time range/);

  // A custom range follows the same rule by its length.
  const day = { range: "custom", from: "2026-10-01T00:00:00Z" };
  assert.equal(params({ ...day, to: "2026-10-02T00:00:00Z" }).step, undefined);
  assert.equal(params({ ...day, to: "2026-10-02T00:00:01Z" }).step, "auto");
  // 366 days is the API's limit, and a leap year fits inside it.
  assert.equal(params({ ...day, to: "2027-10-02T00:00:00Z" }).step, "auto");
  assert.throws(
    () => params({ ...day, to: "2027-10-02T00:00:01Z" }),
    /366 days/,
  );

  assert.deepEqual(
    ranges.filter((range) => isLiveRange(range.id)).map((range) => range.id),
    ["15m", "1h", "6h", "24h"],
  );
  assert.equal(isLiveRange("custom"), false);
  // Every preset is as long as the range it asks the API for.
  for (const range of ranges)
    assert.equal(
      Number(range.from.slice(1, -1)) * (range.from.endsWith("m") ? 60000 : 3600000),
      range.ms,
      range.id,
    );
});

test("a metric is read at the hour it was last heard from", () => {
  const now = Date.parse("2026-12-02T12:00:00Z");
  const at = (minutes) => new Date(now - minutes * 60000).toISOString();
  // Still reporting, or only just quiet: the rolling hour holds its history.
  assert.deepEqual(latestHour(at(0), now), { range: "1h" });
  assert.deepEqual(latestHour(at(49), now), { range: "1h" });
  // Unknown, or not a time: nothing to anchor to.
  assert.deepEqual(latestHour(undefined, now), { range: "1h" });
  assert.deepEqual(latestHour("yesterday", now), { range: "1h" });
  // Quiet for three hours: the hour that ends just after its newest window.
  const quiet = latestHour(at(180), now);
  assert.equal(quiet.range, "custom");
  assert.equal(quiet.to, "2026-12-02T09:05:00.000Z");
  assert.equal(quiet.from, "2026-12-02T08:05:00.000Z");
  // The settings are ones the query accepts as they are, and the range
  // includes the newest window itself.
  const params = queryParams({ metric: "m", aggregation: "sum", ...quiet });
  assert.equal(params.get("from"), quiet.from);
  assert.equal(params.get("to"), quiet.to);
  assert.equal(params.has("step"), false);
  assert.ok(Date.parse(quiet.from) < now - 180 * 60000);
  assert.ok(Date.parse(quiet.to) > now - 180 * 60000);
  // It never reaches into the future: the quietest metric it applies to
  // stopped fifty minutes ago.
  assert.equal(latestHour(at(50), now).to, "2026-12-02T11:15:00.000Z");
  assert.ok(Date.parse(latestHour(at(50), now).to) <= now);
});

test("the shortest range that reaches an instant is the one offered", () => {
  const now = Date.parse("2026-12-02T12:00:00Z");
  const ago = (ms) => now - ms;
  const minute = 60000,
    hour = 3600000,
    day = 86400000;
  assert.equal(rangeReaching(ago(5 * minute), now), "15m");
  // With a little to spare: data exactly a range old is at its very edge.
  assert.equal(rangeReaching(ago(14 * minute), now), "1h");
  assert.equal(rangeReaching(ago(66 * minute), now), "6h");
  assert.equal(rangeReaching(ago(7 * hour), now), "24h");
  assert.equal(rangeReaching(ago(3 * day), now), "7d");
  assert.equal(rangeReaching(ago(200 * day), now), "1y");
  // Older than the longest range, or not a time at all: nothing to offer.
  assert.equal(rangeReaching(ago(400 * day), now), undefined);
  assert.equal(rangeReaching(NaN, now), undefined);
  // Every answer is a range the controls have.
  for (const age of [minute, hour, day, 40 * day])
    assert.ok(ranges.some((range) => range.id === rangeReaching(ago(age), now)));
});

test("a stepped result keeps its step; one that is not a string is dropped", () => {
  const base = {
    metric: "m",
    from: "2026-10-01T00:00:00Z",
    to: "2026-10-31T00:00:00Z",
    series: [],
  };
  assert.equal(normalizeResult({ ...base, step: "2h" }).step, "2h");
  assert.equal(normalizeResult(base).step, "");
  assert.equal(normalizeResult({ ...base, step: { toString: 1 } }).step, "");
});

test("lengths of time and sizes are written the way a person says them", () => {
  assert.deepEqual(
    [850, 42_000, 59_600, 3 * 60_000, 125 * 60_000, 2 * 3_600_000, 76 * 3_600_000, 72 * 3_600_000].map(
      formatDuration,
    ),
    ["850 ms", "42 s", "1 min", "3 min", "2 h 5 min", "2 h", "3 d 4 h", "3 d"],
  );
  assert.equal(formatDuration(NaN), "—");
  assert.deepEqual(
    [0, 512, 1024, 18_234, 5 * 1024 * 1024, 150 * 1024, 3 * 1024 ** 3].map(formatBytes),
    ["0 B", "512 B", "1.0 KB", "17.8 KB", "5.0 MB", "150 KB", "3.0 GB"],
  );
  assert.equal(formatBytes(-1), "—");
  assert.equal(formatCount(1284), "1,284");
  assert.equal(formatCount(41_100), "41,100");
  assert.equal(formatCount(undefined), "—");

  const now = Date.UTC(2026, 10, 3, 12, 0, 0);
  const ago = (ms) => relativeTime(now - ms, now);
  assert.deepEqual(
    [0, 4_000, 8_000, 61_000, 14 * 60_000, 3 * 3_600_000 + 11 * 60_000, 26 * 3_600_000].map(ago),
    ["just now", "just now", "8 s ago", "1 min ago", "14 min ago", "3 h 11 min ago", "1 d 2 h ago"],
  );
  // Clocks disagree by a little: slightly ahead is now, not the future.
  assert.equal(relativeTime(now + 2_000, now), "just now");
  assert.equal(relativeTime(now + 90_000, now), "in 1 min");
  assert.equal(relativeTime("2026-11-03T11:59:00Z", now), "1 min ago");
  assert.equal(relativeTime("not a date", now), "—");

  assert.equal(utc(now), "2026-11-03 12:00:00");
  assert.equal(utc("2026-11-03T12:34:56.789+02:00", { seconds: false }), "2026-11-03 10:34");
  assert.equal(utc("nope"), "—");
  assert.equal(shortId("9f2c1a4be6d84f0fa1c3e7b25d908146"), "9f2c1a4b…8146");
  assert.equal(shortId("short"), "short");
  assert.equal(shortId(null), "");
});

test("axis ticks are round numbers that never repeat a label", () => {
  assert.deepEqual(niceTicks(0, 97), [0, 25, 50, 75, 100]);
  assert.deepEqual(niceTicks(42.3, 97.8), [40, 60, 80, 100]);
  assert.deepEqual(niceTicks(0, 0.999), [0, 0.25, 0.5, 0.75, 1]);
  assert.deepEqual(niceTicks(-12, 30), [-20, 0, 20, 40]);
  // A flat series still gets an axis around it.
  assert.deepEqual(niceTicks(5, 5), [0, 2.5, 5, 7.5, 10]);
  assert.deepEqual(niceTicks(0, 0), [-1, -0.5, 0, 0.5, 1]);
  assert.deepEqual(niceTicks(NaN, 1), []);
  for (const [low, high] of [
    [0, 97],
    [0.951, 0.968],
    [1200, 48_000],
    [3, 1e9],
    [-0.004, 0.003],
  ]) {
    const ticks = niceTicks(low, high);
    assert(ticks[0] <= low && ticks.at(-1) >= high, `${low}..${high} is covered`);
    assert(ticks.length >= 3 && ticks.length <= 8, `${low}..${high}: ${ticks.length} ticks`);
    const labels = ticks.map((tick) => tick.toFixed(tickDecimals(ticks)));
    assert.equal(new Set(labels).size, labels.length, `labels repeat: ${labels}`);
  }
  assert.equal(tickDecimals([0, 0.25, 0.5]), 2);
  assert.equal(tickDecimals([0, 25, 50]), 0);
  assert.equal(tickDecimals([7]), 0);
});

test("time ticks fall on round UTC instants and name the day at midnight", () => {
  const to = Date.UTC(2026, 11, 1, 22, 44, 2);
  for (const [span, max] of [
    [15 * 60_000, 7],
    [3_600_000, 7],
    [86_400_000, 7],
    [7 * 86_400_000, 7],
    [365 * 86_400_000, 7],
    [3_600_000, 4],
  ]) {
    const { step, ticks } = timeTicks(to - span, to, max);
    assert(ticks.length >= 2 && ticks.length <= max + 1, `${span}: ${ticks.length} ticks`);
    for (const tick of ticks) {
      assert.equal(tick % step, 0, "ticks are whole multiples of the step");
      assert(tick >= to - span && tick <= to, "ticks stay inside the range");
    }
  }
  const { step, ticks } = timeTicks(to - 36 * 3_600_000, to, 7);
  assert.deepEqual(
    ticks.map((tick) => timeTickLabel(tick, step)),
    ["12:00", "18:00", "1 Dec", "06:00", "12:00", "18:00"],
  );
  assert.equal(timeTickLabel(Date.UTC(2026, 10, 25), 86_400_000), "25 Nov");
  assert.deepEqual(timeTicks(5, 5).ticks, []);
});

test("a dead-letter page is checked and bounded before anything is drawn from it", () => {
  const page = normalizeDeadLetterPage({
    dead_letters: [
      letter({
        detail: "d".repeat(5000),
        windows_committed: 9,
        metrics: Array.from({ length: 40 }, (_, n) => ({
          metric: `m${n}`,
          kind: n ? "gauge" : "nonsense",
          points: n === 1 ? -4 : n,
        })).concat([null, { metric: 7 }]),
        metrics_truncated: "yes",
        delivery_attempts: "many",
        resolved_at: "never",
      }),
    ],
    next_cursor: "c".repeat(500),
    summary: summary({ open: 1, open_points: 10.9, checked_at: "2026-11-03T12:06:00Z", newest_at: 5 }),
  });
  const [item] = page.items;
  assert.equal(item.detail.length, 1024);
  // More windows cannot be stored than the batch feeds.
  assert.equal(item.windowsCommitted, 2);
  assert.equal(item.metrics.length, 20);
  assert.equal(item.metrics[0].kind, "");
  assert.equal(item.metrics[1].points, 0);
  assert.equal(item.metricsTruncated, false);
  assert.equal(item.deliveryAttempts, 0);
  assert.equal(item.resolvedAt, null);
  assert.equal(item.deadLetteredAt, Date.parse("2026-11-03T12:05:00Z"));
  assert.equal(page.nextCursor.length, 128);
  assert.deepEqual(page.summary, {
    open: 1,
    resolved: 0,
    openUnreadable: 0,
    openPoints: 10,
    newestAt: null,
    oldestOpenAt: null,
    checkedAt: Date.parse("2026-11-03T12:06:00Z"),
  });

  for (const [name, broken] of Object.entries({
    "an id that is not one": letter({ id: "../../v1/query" }),
    "an uppercase id": letter({ id: id(0xabc).toUpperCase() }),
    "an unknown state": letter({ state: "lost" }),
    "an unknown reason": letter({ reason: "gremlins" }),
    "no time": letter({ dead_lettered_at: "soon" }),
    "not an object": "letter",
  }))
    assert.throws(
      () => normalizeDeadLetterPage({ dead_letters: [broken], summary: summary() }),
      /invalid dead letter/,
      name,
    );
  for (const broken of [
    null,
    {},
    { dead_letters: "all of them", summary: summary() },
    { dead_letters: [], summary: null },
    { dead_letters: Array.from({ length: 201 }, () => letter()), summary: summary() },
  ])
    assert.throws(() => normalizeDeadLetterPage(broken), /invalid dead-letter list/);
});

test("a dead letter's detail keeps only what can be shown", () => {
  const detail = normalizeDeadLetterDetail({
    ...letter(),
    sample: [
      { metric: "a", kind: "gauge", value: 1.5, timestamp: "2026-11-03T12:00:00Z", labels: { ok: "yes", bad: 7 } },
      { metric: "b", kind: "what", value: 2, timestamp: "junk", labels: null },
      { metric: "no value", kind: "gauge" },
      { metric: 5, value: 1 },
      ...Array.from({ length: 40 }, () => ({ metric: "c", kind: "counter", value: 1 })),
    ],
    window_list: [
      { start: "2026-11-03T12:00:00Z", committed: true },
      { start: "2026-11-03T12:01:00Z", committed: "true" },
      { start: "whenever", committed: true },
      null,
    ],
    raw_preview: "x".repeat(20_000),
    raw_truncated: 1,
  });
  // Bounded first, then checked: no more than twenty entries are ever read,
  // and the two of those that are not points are dropped.
  assert.equal(detail.sample.length, 18);
  assert.deepEqual(detail.sample[0].labels, { ok: "yes" });
  assert.deepEqual(detail.sample[1], { metric: "b", kind: "", value: 2, timestamp: null, labels: {} });
  assert.equal(detail.sample[2].metric, "c");
  // Stored means exactly true, never something truthy.
  assert.deepEqual(detail.windowList, [
    { start: Date.parse("2026-11-03T12:00:00Z"), committed: true },
    { start: Date.parse("2026-11-03T12:01:00Z"), committed: false },
  ]);
  assert.equal(detail.rawPreview.length, 8192);
  assert.equal(detail.rawTruncated, false);
  assert.deepEqual(normalizeDeadLetterDetail(letter()).sample, []);
  assert.deepEqual(normalizeDeadLetterDetail(letter()).windowList, []);
});

test("a dead letter's status is the judgement a person would make", () => {
  const status = (overrides) =>
    deadLetterStatus(
      normalizeDeadLetterPage({ dead_letters: [letter(overrides)], summary: summary() }).items[0],
    );
  assert.deepEqual(
    [
      status({}),
      status({ windows_committed: 1 }),
      status({ reason: "invalid_envelope", windows: 0 }),
      status({ state: "resolved", windows_committed: 2 }),
      // Resolved is the last word, whatever else the entry says.
      status({ state: "resolved", reason: "invalid_envelope" }),
    ].map(({ key, tone }) => `${key}:${tone}`),
    ["missing:critical", "partial:warning", "unreadable:critical", "recovered:good", "recovered:good"],
  );
  assert.match(status({ windows_committed: 1 }).summary, /1 of 2 windows/);
  for (const overrides of [{}, { windows_committed: 1 }, { reason: "invalid_envelope" }, { state: "resolved" }]) {
    const { label, summary: text } = status(overrides);
    assert(label && text.endsWith("."), "every status has a word and a sentence");
  }
});

test("an empty queue is only clear while something is reading it", () => {
  const now = Date.UTC(2026, 10, 3, 12, 0, 0);
  assert.equal(queueCheck(now - 5_000, now), "fresh");
  assert.equal(queueCheck(now - CHECK_STALE_MS, now), "fresh");
  assert.equal(queueCheck(now - CHECK_STALE_MS - 1, now), "stale");
  assert.equal(queueCheck(null, now), "never");
  assert.equal(queueCheck(undefined, now), "never");
  // A reader's clock that runs behind the server's is still fresh.
  assert.equal(queueCheck(now + 30_000, now), "fresh");

  const verdict = (overrides, checkedAt) =>
    deadLetterVerdict(
      { open: 0, resolved: 0, openUnreadable: 0, openPoints: 0, checkedAt, ...overrides },
      now,
    );
  assert.deepEqual(verdict({}, now - 5_000), {
    tone: "good",
    key: "clear",
    headline: "No dead letters",
    check: "fresh",
  });
  for (const [checkedAt, check] of [
    [null, "never"],
    [now - 10 * 60_000, "stale"],
  ]) {
    const result = verdict({ resolved: 4 }, checkedAt);
    assert.equal(result.key, "unchecked", check);
    assert.equal(result.tone, "warning");
    assert.equal(result.check, check);
  }
  // Something open is the alarm whether or not the queue is being read.
  for (const checkedAt of [now - 5_000, null]) {
    const result = verdict({ open: 3 }, checkedAt);
    assert.equal(result.key, "open");
    assert.equal(result.tone, "critical");
    assert.equal(result.headline, "3 batches need attention");
  }
  assert.equal(verdict({ open: 1 }, now).headline, "1 batch needs attention");
  assert.equal(verdict({ open: 1284 }, now).headline, "1,284 batches need attention");
});

test("exports cannot smuggle a formula into a spreadsheet", () => {
  const { items } = normalizeDeadLetterPage({
    dead_letters: [
      letter({ batch_id: "=HYPERLINK(\"x\")", detail: '+cmd|"calc"', request_id: "@sum" }),
      letter({ id: id(2), state: "resolved", windows_committed: 2, metrics: [], batch_id: undefined }),
    ],
    summary: summary(),
  });
  const lines = deadLettersCSV(items).split("\r\n");
  assert.equal(lines.length, 3);
  assert(lines[0].startsWith("id,status,reason,detail,batch_id,request_id,dead_lettered_at"));
  assert(lines[1].includes(`"'=HYPERLINK(""x"")"`));
  assert(lines[1].includes(`"'+cmd|""calc"""`));
  assert(lines[1].includes(`"'@sum"`));
  assert(lines[1].includes('"Missing"') && lines[1].includes('"http.requests (10)"'));
  assert(lines[2].includes('"Recovered"') && lines[2].includes('"2026-11-03T12:05:00.000Z"'));

  const catalog = catalogCSV([
    { metric: "=evil()", kind: "gauge", series_count: 3, oldest_window: "2026-11-01T00:00:00Z" },
    { metric: "plain", kind: "counter" },
  ]).split("\r\n");
  assert.equal(catalog[0], "metric,kind,series,oldest_window,newest_window");
  assert.equal(catalog[1], `"'=evil()","gauge","3","2026-11-01T00:00:00Z",""`);
  assert.equal(catalog[2], '"plain","counter","","",""');
});

test("the API client asks for dead letters by header, and only for IDs it could have been given", async () => {
  const original = globalThis.fetch;
  const calls = [];
  globalThis.fetch = async (url, init) => {
    calls.push({ url, init });
    return new Response('{"dead_letters":[],"summary":{}}');
  };
  try {
    const client = new APIClient("https://query.example.com", "fxg_test_secret");
    await client.deadLetters();
    await client.deadLetters({ state: "open", cursor: "a b&c=d", limit: 200 });
    await client.deadLetter(id(0xabc));
    assert.deepEqual(
      calls.map((call) => call.url),
      [
        "https://query.example.com/v1/dead-letters?limit=50",
        "https://query.example.com/v1/dead-letters?limit=200&state=open&cursor=a+b%26c%3Dd",
        `https://query.example.com/v1/dead-letters/${id(0xabc)}`,
      ],
    );
    for (const { url, init } of calls) {
      assert.equal(init.headers.Authorization, "Bearer fxg_test_secret");
      assert.equal(init.credentials, "omit");
      assert.equal(init.redirect, "error");
      assert(!url.includes("secret"));
    }
    // An ID becomes part of the path, so anything else never leaves the page.
    for (const hostile of ["../query?metric=x", "", id(1).toUpperCase() + "G", `${id(1)}/../../v1/query`, null])
      await assert.rejects(() => client.deadLetter(hostile), /not a dead-letter ID/);
    assert.equal(calls.length, 3);
  } finally {
    globalThis.fetch = original;
  }
});

test("the stylesheet draws series in the validated palette, in its order", async () => {
  const css = await readFile(path.join(web, "dashboard.css"), "utf8");
  const slots = (block) =>
    [...block.matchAll(/--series-(\d): (#[0-9a-f]{6});/g)].map(([, n, hex]) => [Number(n), hex]);
  const light = css.slice(css.indexOf(":root {"), css.indexOf("@media (prefers-color-scheme: dark)"));
  const system = css.slice(
    css.indexOf("@media (prefers-color-scheme: dark)"),
    css.indexOf(':root[data-theme="dark"] {'),
  );
  const chosen = css.slice(css.indexOf(':root[data-theme="dark"] {'), css.indexOf(".tone-good"));
  assert.equal(MAX_CHARTED, 8);
  assert.deepEqual(slots(light), palette.light.map((hex, i) => [i + 1, hex]));
  // Dark is defined twice, once for the system setting and once for the
  // toggle. They must not drift apart.
  assert.deepEqual(slots(system), palette.dark.map((hex, i) => [i + 1, hex]));
  assert.deepEqual(slots(chosen), palette.dark.map((hex, i) => [i + 1, hex]));
  const tokens = (block) =>
    Object.fromEntries([...block.matchAll(/(--[a-z0-9-]+): ([^;]+);/g)].map(([, name, value]) => [name, value]));
  assert.deepEqual(tokens(system), tokens(chosen));
  // Every slot has the class that paints with it.
  for (let slot = 1; slot <= MAX_CHARTED; slot++)
    assert(css.includes(`.s${slot} {\n  --series: var(--series-${slot});`), `slot ${slot}`);
});

test("every asset the page loads is one the server embeds", async () => {
  const html = await readFile(path.join(web, "index.html"), "utf8");
  const embed = (await readFile(path.join(web, "../dashboard.go"), "utf8")).match(/\/\/go:embed (.+)/)[1];
  const loaded = new Set(
    [...html.matchAll(/(?:src|href)="\.\/([^"]+)"/g)].map(([, file]) => file),
  );
  for (const file of ["app.js", "core.js", "demo.js", "ui.js", "deadletters.js"]) {
    const source = await readFile(path.join(web, file), "utf8");
    for (const [, imported] of source.matchAll(/from "\.\/([^"]+)"/g)) loaded.add(imported);
  }
  assert(loaded.has("theme.js") && loaded.has("deadletters.js") && loaded.has("ui.js"));
  for (const file of loaded) assert(embed.includes(`web/${file}`), `${file} is loaded but not embedded`);
  // Every icon used is defined in the sprite.
  const defined = new Set([...html.matchAll(/<symbol id="i-([a-z]+)"/g)].map(([, name]) => name));
  for (const file of ["index.html", "app.js", "deadletters.js", "ui.js"]) {
    const source = await readFile(path.join(web, file), "utf8");
    for (const [, name] of source.matchAll(/(?:href="#i-|icon\(")([a-z]+)/g))
      assert(defined.has(name), `${file} uses icon "${name}", which the sprite does not define`);
  }
});

test("the demo's dead letters and long ranges pass the same checks as a real service's", async () => {
  const demo = new DemoClient();
  const page = normalizeDeadLetterPage(await demo.deadLetters());
  assert.equal(page.items.length, 6);
  assert.deepEqual(
    page.items.map((item) => deadLetterStatus(item).key),
    ["missing", "partial", "unreadable", "recovered", "recovered", "recovered"],
  );
  // The summary is counted from the entries, not asserted beside them.
  const open = page.items.filter((item) => item.state === "open");
  assert.equal(page.summary.open, open.length);
  assert.equal(page.summary.resolved, page.items.length - open.length);
  assert.equal(page.summary.openPoints, open.reduce((sum, item) => sum + item.points, 0));
  assert.equal(page.summary.openUnreadable, 1);
  assert.equal(deadLetterVerdict(page.summary).key, "open");
  for (let i = 1; i < page.items.length; i++)
    assert(page.items[i - 1].deadLetteredAt > page.items[i].deadLetteredAt, "newest first");

  for (const item of page.items) {
    const detail = normalizeDeadLetterDetail(await demo.deadLetter(item.id));
    assert.equal(detail.windowList.length, item.windows);
    assert.equal(detail.windowList.filter((window) => window.committed).length, item.windowsCommitted);
    assert.equal(detail.rawPreview !== "", item.reason === "invalid_envelope");
    assert(detail.sample.length <= item.points);
  }
  await assert.rejects(() => demo.deadLetter(id(404)), (error) => error.status === 404);
  assert.deepEqual(
    normalizeDeadLetterPage(await demo.deadLetters({ state: "resolved", limit: 2 })).items.map((item) => item.state),
    ["resolved", "resolved"],
  );
  const paged = await demo.deadLetters({ limit: 4 });
  assert.equal(normalizeDeadLetterPage(await demo.deadLetters({ limit: 4, cursor: paged.next_cursor })).items.length, 2);

  for (const range of ranges) {
    const result = normalizeResult(
      await demo.query({ metric: "http.requests", aggregation: "sum", range: range.id, filters: {} }),
    );
    assert.equal(result.step !== "", !!range.step, `${range.id}: stepped exactly when asked to be`);
    for (const series of result.series)
      assert(series.points.length > 10 && series.points.length <= 1440, `${range.id}: ${series.points.length} points`);
    if (range.step)
      for (const series of result.series) assert(series.points.length <= 720, `${range.id} exceeds the API's step budget`);
  }
});

test("every statistic of a window lands in one row, whatever order the reads return in", () => {
  assert.deepEqual(statisticsFor("gauge"), ["count", "sum", "avg", "min", "max", "last"]);
  assert.deepEqual(statisticsFor("counter"), statisticsFor("gauge"));
  // Percentiles need a histogram to be estimated from.
  assert.deepEqual(statisticsFor("histogram").slice(-4), ["p50", "p90", "p95", "p99"]);
  assert.equal(statisticsFor("mixed").length, 10);

  const read = (aggregation, series) => ({
    aggregation,
    result: normalizeResult({
      metric: "m",
      from: "2026-11-03T12:00:00Z",
      to: "2026-11-03T12:03:00Z",
      series: series.map(([region, ...values]) => ({
        kind: "gauge",
        labels: { region },
        points: values.map((v, i) => ({ t: `2026-11-03T12:0${i}:00Z`, v })),
      })),
    }),
  });
  const rows = mergeStatistics([
    read("sum", [["west", 10, 20], ["east", 1]]),
    read("count", [["east", 4], ["west", 2, 3]]),
    // A statistic one series has no value for leaves its cell empty.
    read("max", [["west", 7]]),
  ]);
  assert.deepEqual(
    rows.map((row) => [new Date(row.t).toISOString().slice(14, 16), row.labels.region, row.values]),
    [
      ["01", "west", { sum: 20, count: 3 }],
      ["00", "east", { sum: 1, count: 4 }],
      ["00", "west", { sum: 10, count: 2, max: 7 }],
    ],
  );
  assert.deepEqual(mergeStatistics([]), []);

  const lines = statisticsCSV("=m", ["count", "sum", "max"], rows).split("\r\n");
  assert.equal(lines[0], "metric,kind,labels,window_start,count,sum,max");
  assert.equal(lines[1], `"'=m","gauge","{""region"":""west""}","2026-11-03T12:01:00.000Z","3","20",""`);
  assert.equal(lines.length, 4);
});
