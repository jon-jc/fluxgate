// A deterministic query API for the dashboard's browser tests. Every request
// it serves is checked for the credential in a header, never in the address,
// and never beside a cookie.
import { expect } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

export const key = "fxg_browser_fixture-secret";
export const catalog = {
  metrics: [
    { metric: "requests.total", kind: "counter", series_count: 2 },
    { metric: "queue.depth", kind: "gauge", series_count: 2 },
  ],
};

export function result(url, extra = {}) {
  const metric = url.searchParams.get("metric");
  const from = Date.now() - 3600000;
  return {
    metric,
    kind: metric === "requests.total" ? "counter" : "gauge",
    aggregation: url.searchParams.get("agg"),
    from: new Date(from).toISOString(),
    to: new Date().toISOString(),
    truncated: false,
    series: ["west", "east"]
      .filter(
        (region) =>
          !url.searchParams.has("label.region") ||
          url.searchParams.get("label.region") === region,
      )
      .map((region, index) => ({
        kind: metric === "requests.total" ? "counter" : "gauge",
        labels: { region, service: "checkout" },
        points: Array.from({ length: 60 }, (_, i) => ({
          t: new Date(from + i * 60000).toISOString(),
          v: i + index * 100,
        })),
      })),
    ...extra,
  };
}

const iso = (ms) => new Date(ms).toISOString();

// A readable, open dead letter set aside n minutes ago.
export function deadLetter(n, overrides = {}) {
  const at = Date.now() - n * 60000;
  return {
    id: n.toString(16).padStart(32, "0"),
    state: "open",
    reason: "delivery_exhausted",
    detail:
      "The payload is valid; every delivery attempt failed before its data could be committed.",
    batch_id: `ba7c${String(n).padStart(28, "0")}`,
    request_id: `req-${n}`,
    dead_lettered_at: iso(at),
    published_at: iso(at - 60000),
    received_at: iso(at - 61000),
    delivery_attempts: 5,
    payload_bytes: 2048,
    points: 10,
    first_point_at: iso(at - 180000),
    last_point_at: iso(at - 120000),
    windows: 2,
    windows_committed: 0,
    metrics: [{ metric: "requests.total", kind: "counter", points: 10 }],
    ...overrides,
  };
}

// A page of dead letters with a summary counted from them, read moments ago.
export function deadLetterPage(items = [], summary = {}, extra = {}) {
  const open = items.filter((item) => item.state === "open");
  return {
    dead_letters: items,
    summary: {
      open: open.length,
      resolved: items.length - open.length,
      open_unreadable: open.filter((item) => item.reason === "invalid_envelope")
        .length,
      open_points: open.reduce((sum, item) => sum + item.points, 0),
      ...(items.length ? { newest_at: items[0].dead_lettered_at } : {}),
      ...(open.length ? { oldest_open_at: open.at(-1).dead_lettered_at } : {}),
      checked_at: iso(Date.now() - 4000),
      ...summary,
    },
    ...extra,
  };
}

export function deadLetterDetail(item, extra = {}) {
  const start = Date.parse(item.dead_lettered_at) - 180000;
  return {
    ...item,
    sample: [
      {
        metric: "requests.total",
        kind: "counter",
        value: 3,
        timestamp: iso(start),
        labels: { region: "west" },
      },
    ],
    window_list: Array.from({ length: item.windows }, (_, i) => ({
      start: iso(Math.floor(start / 60000) * 60000 + i * 60000),
      committed: i < item.windows_committed,
    })),
    ...extra,
  };
}

// Serves the query API. `respond(route, url)` may answer a request itself and
// return true; anything it leaves is answered with ordinary data, including
// an empty dead-letter queue that was read a moment ago.
export async function apiFixture(page, respond) {
  const requests = [];
  await page.route("**/v1/**", async (route) => {
    const request = route.request(),
      url = new URL(request.url());
    requests.push(request);
    expect(request.headers().authorization).toBe(`Bearer ${key}`);
    expect(request.url()).not.toContain(key);
    expect(request.headers().cookie).toBeUndefined();
    if (respond && (await respond(route, url))) return;
    if (url.pathname === "/v1/dead-letters")
      return route.fulfill({ json: deadLetterPage() });
    if (url.pathname.startsWith("/v1/dead-letters/"))
      return route.fulfill({
        status: 404,
        contentType: "application/problem+json",
        json: { status: 404, code: "not_found" },
      });
    const data =
      url.pathname === "/v1/metrics"
        ? catalog
        : url.pathname === "/v1/labels"
          ? url.searchParams.has("label")
            ? { values: ["west", "east"] }
            : { labels: ["region", "service"] }
          : result(url);
    await route.fulfill({ json: data });
  });
  return requests;
}

export async function connect(page) {
  await page.locator("#connect").click();
  await page
    .getByLabel("Query API URL", { exact: true })
    .fill(new URL(page.url()).origin);
  await page.getByLabel("Tenant API key", { exact: true }).fill(key);
  await page.locator("#connection-submit").click();
  await expect(page.locator("#workspace-name")).toHaveText(
    "Connected workspace",
  );
  await expect(page.locator("#connection-dialog")).not.toBeVisible();
  await expect(page.locator("#refresh-status")).toContainText("Updated");
  await expect(page.locator("#metric")).toHaveValue("requests.total");
}

// The accessibility violations on the page as it stands: WCAG 2.1 A and AA.
export async function violations(page) {
  const audit = await new AxeBuilder({ page })
    .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
    .analyze();
  return audit.violations.map(
    (violation) =>
      `${violation.id}: ${violation.nodes
        .slice(0, 3)
        .map((node) => node.target.join(" "))
        .join(" | ")}`,
  );
}
