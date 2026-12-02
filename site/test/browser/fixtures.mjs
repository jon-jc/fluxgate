// A deterministic query API for the dashboard's browser tests. Every request
// it serves is checked for the credential in a header, never in the address,
// and never beside a cookie.
import { expect, test as base } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

// A system font a fifth wider than Segoe UI or San Francisco. Linux desktops,
// and the runners these tests are checked on, draw the console in DejaVu Sans;
// a layout that fits only the narrower fonts is broken there. Verdana and
// Lucida Console have the same proportions and exist where DejaVu does not.
const wideFont =
  ':root{--font:Verdana,"DejaVu Sans",sans-serif !important;--mono:"Lucida Console","DejaVu Sans Mono",Menlo,"Courier New",monospace !important}';

// Draws every page of a context in that font, from before its first paint.
export async function useWideFont(context) {
  await context.addInitScript((css) => {
    const style = document.createElement("style");
    style.textContent = css;
    const attach = () => !!document.documentElement?.appendChild(style);
    if (!attach())
      new MutationObserver((_, observer) => {
        if (attach()) observer.disconnect();
      }).observe(document, { childList: true });
  }, wideFont);
}

// WIDE_FONT=1 runs every browser test that way, to see on any machine what a
// wide system font does to them.
export const test = base.extend({
  browser: [
    async ({ browser }, use) => {
      if (process.env.WIDE_FONT) {
        const newContext = browser.newContext.bind(browser);
        browser.newContext = async (options) => {
          const context = await newContext(options);
          await useWideFont(context);
          return context;
        };
      }
      await use(browser);
    },
    { scope: "worker" },
  ],
});
export { expect };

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

// One animation frame after the next: time for a resize to be measured and
// the tables fitted again.
export const settled = (page) =>
  page.evaluate(
    () =>
      new Promise((done) =>
        requestAnimationFrame(() => requestAnimationFrame(done)),
      ),
  );

// What does not fit on the page as it stands (or in its open dialog): the
// page or a box inside it scrolling sideways, a table that is neither fitted
// nor stacked, content cut off by a box that hides its overflow, or content
// drawn outside the bordered or filled box that holds it. Two boxes are meant
// to scroll sideways and are not problems: the table of every statistic, and
// the navigation strip on a narrow screen. Nor is text that ends in an
// ellipsis on purpose.
export function layoutProblems(page) {
  return page.evaluate(() => {
    const problems = new Set();
    const name = (element) =>
      `${element.tagName.toLowerCase()}${element.id ? `#${element.id}` : ""}${
        typeof element.className === "string" && element.className
          ? `.${element.className.trim().split(/\s+/).join(".")}`
          : ""
      }`;
    const text = (element) =>
      (element.textContent || "").trim().replace(/\s+/g, " ").slice(0, 32);
    const page = document.documentElement;
    if (page.scrollWidth > page.clientWidth + 1)
      problems.add(
        `the page is ${page.scrollWidth}px wide in a ${page.clientWidth}px window`,
      );
    const root = document.querySelector("dialog[open]") || document.body;
    for (const table of root.querySelectorAll(".data-table")) {
      const panel = table.parentElement;
      if (panel.clientWidth && panel.scrollWidth > panel.clientWidth + 1)
        problems.add(
          `${name(table)} is ${panel.scrollWidth}px wide in a ${panel.clientWidth}px panel`,
        );
    }
    for (const element of root.querySelectorAll("*")) {
      if (element.closest("svg") && element.tagName.toLowerCase() !== "svg")
        continue;
      const box = element.getBoundingClientRect();
      // Nothing drawn, or a visually hidden helper.
      if (box.width <= 1 || box.height <= 1) continue;
      const style = getComputedStyle(element);
      if (style.visibility === "hidden" || style.position === "fixed") continue;
      let holder = null;
      for (
        let up = element.parentElement;
        up && up !== page;
        up = up.parentElement
      ) {
        const outer = getComputedStyle(up),
          bounds = up.getBoundingClientRect();
        if (!bounds.width) continue;
        if (outer.overflowX !== "visible") {
          const inner = bounds.right - parseFloat(outer.borderRightWidth || 0);
          const past = box.right > inner + 1.5 || box.left < bounds.left - 1.5;
          const scrolls =
            outer.overflowX === "auto" || outer.overflowX === "scroll";
          if (past && scrolls) {
            if (!up.matches(".table-scroll, .sheet-table, .rail nav"))
              problems.add(`${name(up)} scrolls sideways`);
          } else if (past && outer.textOverflow !== "ellipsis")
            problems.add(
              `${name(element)} "${text(element)}" is cut off by ${name(up)}`,
            );
          break;
        }
        if (holder) continue;
        const filled =
          outer.backgroundColor !== "rgba(0, 0, 0, 0)" &&
          outer.backgroundColor !== "transparent";
        const bordered =
          parseFloat(outer.borderRightWidth) > 0 &&
          outer.borderRightStyle !== "none";
        if (!filled && !bordered) continue;
        holder = up;
        if (box.right > bounds.right + 1.5 && style.position !== "absolute")
          problems.add(
            `${name(element)} "${text(element)}" is drawn outside ${name(up)}`,
          );
      }
    }
    return [...problems];
  });
}
