import { readFile } from "node:fs/promises";
import {
  apiFixture,
  connect,
  deadLetter,
  deadLetterDetail,
  deadLetterPage,
  expect,
  key,
  layoutProblems,
  result,
  settled,
  test,
  useWideFont,
  violations,
} from "./fixtures.mjs";

const rows = (page) => page.locator("#deadletter-rows tr[data-dead-letter]");
// A row answers a click anywhere but on its copy button. Where the middle of
// a row falls depends on the font the columns were sized in, so a test clicks
// the first cell, which holds no button in any of them.
const open = (row) => row.locator("td").first().click();
const verdict = (page) => page.locator("#deadletter-verdict");

// Answers the dead-letter routes from a function of the request, so one test
// can change what the queue holds between two reads.
function deadLetterRoutes(answer) {
  return async (route, url) => {
    if (!url.pathname.startsWith("/v1/dead-letters")) return false;
    const reply = await answer(url);
    if (reply === undefined) return false;
    await route.fulfill(
      reply.status ? reply : { json: reply },
    );
    return true;
  };
}

test("the demo raises the alarm on the overview and explains each dead letter", async ({
  page,
}) => {
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto("/dashboard/");

  // The one count in the navigation that is an alarm.
  const badge = page.locator("#deadletter-count");
  await expect(badge).toHaveText("3");
  await expect(badge).toHaveClass(/alert/);
  const tile = page.locator("[data-goto=deadletters]");
  await expect(tile).toContainText("3");
  await expect(tile).toContainText("820 points accepted but not stored");
  await tile.click();

  await expect(page.locator("#page-title")).toHaveText("Dead letters");
  await expect(verdict(page)).toContainText("3 batches need attention");
  await expect(verdict(page)).toContainText("820 points were accepted");
  await expect(verdict(page)).toContainText("Queue last read");
  await expect(page.locator("#deadletter-stats .health-tile")).toHaveCount(4);

  // What needs attention comes first; every state has a word, not a colour.
  await expect(rows(page)).toHaveCount(3);
  await expect(rows(page).locator(".status-pill")).toHaveText([
    "Missing",
    "Partly stored",
    "Unreadable",
  ]);
  await expect(rows(page).nth(1)).toContainText("1 of 3 windows");
  await page.locator("[data-dl-state='']").click();
  await expect(rows(page)).toHaveCount(6);
  await page.locator("[data-dl-state=resolved]").click();
  await expect(rows(page)).toHaveCount(3);
  await expect(rows(page).locator(".status-pill")).toHaveText([
    "Recovered",
    "Recovered",
    "Recovered",
  ]);

  // The filter searches what is listed: metrics, batches, requests.
  await page.locator("[data-dl-state='']").click();
  await page.locator("#deadletter-search").fill("cache.hit");
  await expect(rows(page)).toHaveCount(1);
  await page.locator("#deadletter-search").fill("9f2c1a4b");
  await expect(rows(page)).toHaveCount(1);
  await expect(rows(page)).toContainText("Missing");
  await page.locator("#deadletter-search").fill("nothing matches this");
  await expect(rows(page)).toHaveCount(0);
  await expect(page.locator("#deadletter-rows")).toContainText(
    "No dead letter matches your filter",
  );
  await page.locator("#deadletter-search").fill("");

  // One dead letter in full.
  await open(rows(page).first());
  const sheet = page.locator("#deadletter-dialog");
  await expect(sheet).toBeVisible();
  await expect(page.locator("#deadletter-heading")).toHaveText(
    "Batch 9f2c1a4b…8146",
  );
  await expect(sheet.locator(".callout")).toContainText(
    "Accepted, but not stored",
  );
  await expect(sheet.locator(".timeline li")).toHaveText([
    /Accepted by the ingest API/,
    /Published to the broker/,
    /Set aside after 20 delivery attempts.*9 min after it was published/,
    /Not stored yet/,
  ]);
  await expect(sheet.locator(".facts")).toContainText(
    "9f2c1a4be6d84f0fa1c3e7b25d908146",
  );
  await expect(sheet.locator(".window-list li")).toHaveText([
    /missing/,
    /missing/,
  ]);
  await expect(sheet.locator(".bar-list li")).toHaveCount(2);
  await expect(sheet.locator(".sheet-table tbody tr")).toHaveCount(7);
  await expect(sheet).toContainText("Showing the first 7 of 200 points");
  await page.keyboard.press("Escape");
  await expect(sheet).not.toBeVisible();

  // A row is reachable and openable without a pointer, through a control
  // that says what it opens.
  await page.locator("[data-dl-state=open]").click();
  await expect(rows(page)).toHaveCount(3);
  const control = rows(page).nth(2).getByRole("button", {
    name: /^Open details: Unreadable, batch c7a2e15d…4e21, set aside 3 h/,
  });
  await control.focus();
  await page.keyboard.press("Enter");
  await expect(sheet.locator(".callout")).toContainText(
    "This message could not be decoded",
  );
  await expect(sheet.locator(".callout")).toContainText(
    'unsupported schema version "2"',
  );
  await expect(sheet.locator(".raw-preview")).toContainText(
    '"schema_version":"2"',
  );
  await expect(sheet.locator(".window-list")).toHaveCount(0);
  await page.getByRole("button", { name: "Close dead letter" }).click();

  // A recovered batch says why nothing needs doing.
  await page.locator("[data-dl-state=resolved]").click();
  await open(rows(page).nth(1));
  await expect(sheet.locator(".callout")).toContainText("Nothing is missing");
  await expect(sheet.locator(".callout")).toContainText(
    "An acknowledgement was lost, not data",
  );
  expect(errors).toEqual([]);
});

test("an empty dead-letter list is good news only while the queue is being read", async ({
  page,
}) => {
  let summary = {};
  await apiFixture(
    page,
    deadLetterRoutes(() => deadLetterPage([], summary)),
  );
  await page.goto("/dashboard/");
  await connect(page);

  // Read a moment ago and empty: nothing to act on, and no badge.
  const badge = page.locator("#deadletter-count"),
    tile = page.locator("[data-goto=deadletters]");
  await expect(tile).toContainText("None");
  await expect(tile).toContainText("Queue last read");
  await expect(badge).toBeHidden();
  await page.locator("[data-view=deadletters]").click();
  await expect(verdict(page)).toContainText("No dead letters");
  await expect(verdict(page)).toHaveClass(/tone-good/);
  await expect(page.locator("#deadletter-rows")).toContainText(
    "No dead letters",
  );

  // The same empty list from an index nothing feeds is not good news.
  summary = { checked_at: undefined };
  await page.locator("#refresh").click();
  await expect(verdict(page)).toContainText(
    "The dead-letter queue is not being read",
  );
  await expect(verdict(page)).toContainText("Never");
  await expect(verdict(page)).toContainText("PUBSUB_SUBSCRIPTION_DLQ_INDEX");
  await expect(verdict(page)).toHaveClass(/tone-warning/);
  await expect(badge).toBeVisible();
  await expect(badge).toHaveText("!");
  await expect(badge).toHaveClass(/warn/);
  await page.locator("[data-view=overview]").click();
  await expect(tile).toContainText("Not checked");

  // Nor from one that stopped reading a while ago.
  summary = { checked_at: new Date(Date.now() - 15 * 60000).toISOString() };
  await page.locator("[data-view=deadletters]").click();
  await expect(verdict(page)).toContainText("It was last read 15 min ago");
  await expect(verdict(page)).toHaveClass(/tone-warning/);

  // With something open the verdict is the alarm, and still says the list
  // may be behind.
  summary = {
    open: 2,
    open_points: 20,
    checked_at: new Date(Date.now() - 15 * 60000).toISOString(),
  };
  await page.locator("#refresh").click();
  await expect(verdict(page)).toContainText("2 batches need attention");
  await expect(verdict(page)).toContainText(
    "The queue is not being read right now",
  );
  await expect(verdict(page)).toHaveClass(/tone-critical/);
  await expect(badge).toHaveText("2");
});

test("dead letters page, filter, open and export through the tenant's credential", async ({
  page,
}) => {
  const first = [1, 2, 3].map((n) => deadLetter(n)),
    second = [
      deadLetter(4, { windows_committed: 1 }),
      deadLetter(5, {
        reason: "invalid_envelope",
        detail: "decode envelope: unexpected end of JSON input",
        windows: 0,
        metrics: [],
        batch_id: undefined,
      }),
    ],
    recovered = [
      deadLetter(9, {
        state: "resolved",
        windows_committed: 2,
        resolved_at: new Date().toISOString(),
      }),
    ];
  const summary = { open: 5, resolved: 1, open_points: 50, open_unreadable: 1 };
  const asked = [];
  const requests = await apiFixture(
    page,
    deadLetterRoutes((url) => {
      if (url.pathname !== "/v1/dead-letters") {
        if (url.pathname.endsWith(first[0].id))
          return deadLetterDetail(first[0]);
        return undefined;
      }
      asked.push(Object.fromEntries(url.searchParams));
      if (url.searchParams.get("state") === "resolved")
        return deadLetterPage(recovered, summary);
      if (url.searchParams.get("cursor") === "next-page")
        return deadLetterPage(second, summary);
      return deadLetterPage(first, summary, { next_cursor: "next-page" });
    }),
  );
  await page.goto("/dashboard/");
  await connect(page);
  await expect(page.locator("#deadletter-count")).toHaveText("5");
  await page.locator("[data-view=deadletters]").click();

  await expect(rows(page)).toHaveCount(3);
  const more = page.locator("#deadletter-more");
  await expect(more).toBeVisible();
  await more.click();
  await expect(rows(page)).toHaveCount(5);
  await expect(more).toBeHidden();
  await expect(rows(page).nth(3)).toContainText("Partly stored");
  await expect(rows(page).nth(4)).toContainText("Unreadable");
  await expect(rows(page).nth(4)).toContainText("unexpected end of JSON input");
  await expect(rows(page).nth(4)).toContainText("No batch ID");
  await expect(page.locator("#deadletter-summary")).toContainText(
    "Showing 5 of 5",
  );

  // The first page asked for what needs attention; the next followed the
  // cursor it was given.
  const listed = asked.filter((query) => query.limit !== "1");
  expect(listed[0]).toMatchObject({ state: "open", limit: "50" });
  expect(listed.at(-1)).toMatchObject({ state: "open", cursor: "next-page" });

  await page.locator("[data-dl-state=resolved]").click();
  await expect(rows(page)).toHaveCount(1);
  await expect(rows(page)).toContainText("Recovered");
  await expect(rows(page)).toContainText("2 of 2 windows");
  expect(asked.at(-1)).toMatchObject({ state: "resolved" });

  // Exports describe what is listed, and say so.
  const download = page.waitForEvent("download");
  await page.locator("#deadletter-export").click();
  const exported = await readFile(await (await download).path(), "utf8");
  expect(exported.split("\r\n")).toHaveLength(2);
  expect(exported).toContain('"Recovered"');
  await expect(page.locator("#toast")).toContainText("not payloads");

  // The detail is fetched by ID with the same credential.
  await page.locator("[data-dl-state=open]").click();
  await expect(rows(page)).toHaveCount(3);
  await open(rows(page).first());
  const sheet = page.locator("#deadletter-dialog");
  await expect(sheet.locator(".callout")).toContainText(
    "Accepted, but not stored",
  );
  await expect(sheet.locator(".sheet-table tbody tr")).toHaveCount(1);
  await expect(sheet).toContainText("Showing the first 1 of 10 points");
  expect(
    requests.some((request) =>
      new URL(request.url()).pathname.endsWith(`/v1/dead-letters/${first[0].id}`),
    ),
  ).toBe(true);
  await page.keyboard.press("Escape");

  // One that expired between the list and the click says so.
  await open(rows(page).nth(1));
  await expect(sheet).toContainText("This dead letter is no longer listed");
});

test("a missing route, a malformed answer and a rejected key are each handled", async ({
  page,
}) => {
  let mode = "missing";
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await apiFixture(
    page,
    deadLetterRoutes((url) => {
      if (url.pathname !== "/v1/dead-letters") return undefined;
      if (mode === "missing") return { status: 404, json: { code: "not_found" } };
      if (mode === "malformed") return { dead_letters: "everything", summary: 7 };
      if (mode === "rejected") return { status: 401, json: {} };
      return deadLetterPage([deadLetter(1)]);
    }),
  );
  await page.goto("/dashboard/");
  await connect(page);

  // An older query service has no such route: say so, and carry on.
  const tile = page.locator("[data-goto=deadletters]");
  await expect(tile).toContainText("Not listed by this query service");
  await expect(page.locator("#deadletter-count")).toBeHidden();
  await expect(page.locator(".series-path")).toHaveCount(2);
  await page.locator("[data-view=deadletters]").click();
  await expect(verdict(page)).toContainText(
    "This query service does not list dead letters",
  );
  await expect(page.locator("#deadletter-search")).toBeDisabled();

  // A new connection asks again, and an answer of the wrong shape is refused
  // rather than drawn.
  mode = "malformed";
  await page.locator("#connect").click();
  await page.locator("#use-demo").click();
  await expect(page.locator("#workspace-name")).toHaveText("Demo workspace");
  await connect(page);
  await page.locator("[data-view=deadletters]").click();
  await expect(verdict(page)).toContainText("Could not check for dead letters");
  await expect(verdict(page)).toContainText("invalid dead-letter list");
  mode = "ok";
  await page.locator("#deadletter-retry").click();
  await expect(verdict(page)).toContainText("1 batch needs attention");
  await expect(rows(page)).toHaveCount(1);

  // A key that stops being accepted ends the session, here as everywhere.
  mode = "rejected";
  await page.locator("#refresh").click();
  await expect(page.locator("#workspace-name")).toHaveText("Disconnected");
  await expect(page.locator("#global-notice")).toContainText("rejected");
  await expect(rows(page)).toHaveCount(0);
  expect(errors).toEqual([]);
});

test("hostile metric names, batch IDs and payloads are shown as text", async ({
  page,
}) => {
  const mark = "window.__pwned = 1";
  const hostile = deadLetter(1, {
    reason: "invalid_envelope",
    detail: `"><img src=x onerror="${mark}">`,
    batch_id: `<img src=x onerror="${mark}">`,
    request_id: `<svg onload="${mark}">`,
    windows: 0,
    metrics: [{ metric: `<script>${mark}</script>`, kind: "counter", points: 1 }],
  });
  await apiFixture(
    page,
    deadLetterRoutes((url) =>
      url.pathname === "/v1/dead-letters"
        ? deadLetterPage([hostile])
        : deadLetterDetail(hostile, {
            raw_preview: `</pre><img src=x onerror="${mark}"><script>${mark}</script>`,
            sample: [
              {
                metric: `<img src=x onerror="${mark}">`,
                kind: "counter",
                value: 1,
                timestamp: new Date().toISOString(),
                labels: { [`<b onmouseover="${mark}">`]: `<img src=x onerror="${mark}">` },
              },
            ],
          }),
    ),
  );
  await page.goto("/dashboard/");
  await connect(page);
  await page.locator("[data-view=deadletters]").click();
  await expect(rows(page)).toHaveCount(1);
  await expect(rows(page)).toContainText('"><img src=x onerror=');
  await open(rows(page));
  const sheet = page.locator("#deadletter-dialog");
  await expect(sheet.locator(".raw-preview")).toContainText("</pre><img src=x");
  await expect(sheet.locator(".facts")).toContainText('<img src=x onerror="');
  await expect(sheet.locator(".sheet-table")).toContainText("<img src=x");

  // Nothing above became an element, and nothing ran.
  expect(
    await page.locator("#deadletters-section img, #deadletter-dialog img").count(),
  ).toBe(0);
  expect(
    await page
      .locator("#deadletters-section script, #deadletter-dialog script")
      .count(),
  ).toBe(0);
  expect(await page.evaluate(() => window.__pwned)).toBeUndefined();
});

test("All data lists every metric and can be searched, sorted, exported and opened", async ({
  page,
}) => {
  await page.goto("/dashboard/");
  await expect(page.locator("#data-count")).toHaveText("8");
  await page.locator("[data-view=data]").click();
  await expect(page.locator("#page-title")).toHaveText("All data");
  const metricRows = page.locator("#data-rows tr[data-metric-index]"),
    names = metricRows.locator(".metric-name");
  await expect(metricRows).toHaveCount(8);
  await expect(page.locator("#data-summary")).toContainText(
    "8 metrics in 24 series",
  );

  // A to Z to begin with.
  await expect(names.first()).toHaveText("cache.hit_ratio");
  await expect(
    page.locator("#data-table th", { hasText: "Metric" }),
  ).toHaveAttribute("aria-sort", "ascending");

  await page.locator("#data-search").fill("http");
  await expect(names).toHaveText([
    "http.errors",
    "http.request.duration_ms",
    "http.requests",
  ]);
  await page.locator("#data-section [data-kind=counter]").click();
  await expect(names).toHaveText(["http.errors", "http.requests"]);
  await page.locator("#data-search").fill("");
  await page.locator("#data-section [data-kind=histogram]").click();
  await expect(metricRows).toHaveCount(3);
  await page.locator("#data-search").fill("no such metric");
  await expect(metricRows).toHaveCount(0);
  await expect(page.locator("#data-rows")).toContainText("No metric matches");
  await page.locator("#data-search").fill("");
  await page.locator("#data-section [data-kind='']").click();
  await expect(metricRows).toHaveCount(8);

  // A quantity sorts largest first, and the header says which way.
  const history = page.locator("#data-table th", { hasText: "History kept" });
  await history.locator("button").click();
  await expect(history).toHaveAttribute("aria-sort", "descending");
  await expect(metricRows.first()).toContainText("364 d");
  await expect(metricRows.last()).toContainText("7 d");
  await history.locator("button").click();
  await expect(history).toHaveAttribute("aria-sort", "ascending");
  await expect(metricRows.first()).toContainText("7 d");
  await expect(
    page.locator("#data-table th", { hasText: "Metric" }),
  ).not.toHaveAttribute("aria-sort", /.+/);

  const download = page.waitForEvent("download");
  await page.locator("#data-export").click();
  const exported = (await readFile(await (await download).path(), "utf8")).split(
    "\r\n",
  );
  expect(exported[0]).toBe("metric,kind,series,oldest_window,newest_window");
  expect(exported).toHaveLength(9);

  // A row opens the metric in the explorer, by pointer or by keyboard.
  await open(metricRows.filter({ hasText: "queue.depth" }));
  await expect(page.locator("#page-title")).toHaveText("Explore");
  await expect(page.locator("#chart-title")).toHaveText("queue.depth");
  await expect(page.locator("#aggregation")).toHaveValue("last");
  await page.locator("[data-view=data]").click();
  await page.getByRole("button", { name: "Chart http.errors (counter)" }).focus();
  await page.keyboard.press("Enter");
  await expect(page.locator("#chart-title")).toHaveText("http.errors");
});

test("the catalog can be put in order when it is drawn as records", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/dashboard/#view=data");
  const table = page.locator("#data-table"),
    names = page.locator("#data-rows .metric-name"),
    order = page.getByLabel("Sort by");
  await expect(names).toHaveCount(8);
  // As records the table has no headings on screen, and with them would go
  // the only way to sort it. A control beside the records stands in.
  await expect(table).toHaveClass(/stacked/);
  await expect(table.locator("thead")).toBeHidden();
  await expect(order).toBeVisible();
  await expect(order).toHaveValue("metric:1");
  await expect(names.first()).toHaveText("cache.hit_ratio");

  await order.selectOption({ label: "Name, Z to A" });
  await expect(names.first()).toHaveText("worker.processing_ms");
  await expect(names.last()).toHaveText("cache.hit_ratio");
  await order.selectOption({ label: "History kept, longest first" });
  await expect(page.locator("#data-rows tr").first()).toContainText("364 d");
  await expect(page.locator("#data-rows tr").last()).toContainText("7 d");
  await order.selectOption({ label: "History kept, shortest first" });
  await expect(page.locator("#data-rows tr").first()).toContainText("7 d");
  // The order survives a filter, and the export follows it.
  await page.locator("#data-search").fill("http");
  await expect(names).toHaveText([
    "http.errors",
    "http.request.duration_ms",
    "http.requests",
  ]);
  await page.locator("#data-search").fill("");
  await expect(names).toHaveCount(8);

  // With room for the table, its headings say the same order and the
  // control, which would repeat them, is gone.
  await page.setViewportSize({ width: 1440, height: 900 });
  await settled(page);
  await expect(table).not.toHaveClass(/stacked/);
  await expect(order).toBeHidden();
  await expect(
    page.locator("#data-table th", { hasText: "History kept" }),
  ).toHaveAttribute("aria-sort", "ascending");
  // What is broken across two lines: a name, a date, or the line beneath a
  // date. (A date cell holds two lines by design; each is looked at alone.)
  const broken = () =>
    page
      .locator(
        [
          "#data-rows .metric-name",
          '#data-rows td[data-label="First window"]',
          '#data-rows td[data-label="First window"] .cell-sub',
          '#data-rows td[data-label="Latest window"]',
          '#data-rows td[data-label="Latest window"] .cell-sub',
        ].join(", "),
      )
      .evaluateAll((nodes) =>
        nodes
          .filter((node) => {
            const range = document.createRange();
            if (node.matches("td")) range.selectNode(node.firstChild);
            else range.selectNodeContents(node);
            // Boxes that overlap vertically are on one line, whatever
            // their heights; a box that starts below the last one ends is
            // on the next.
            const boxes = [...range.getClientRects()]
              .filter((box) => box.width > 0)
              .sort((a, b) => a.top - b.top);
            let lines = 0,
              bottom = -Infinity;
            for (const box of boxes) {
              if (box.top >= bottom - 2) lines++;
              bottom = Math.max(bottom, box.bottom);
            }
            return lines > 1;
          })
          .map((node) => node.textContent),
      );
  expect(await broken()).toEqual([]);
  // A heading sets the order, and the control agrees when it comes back.
  await page.locator("#data-table [data-sort=metric]").click();
  await expect(names.first()).toHaveText("cache.hit_ratio");
  // At no width is the catalog a table with a name or a date broken in two:
  // where there is not room for them on one line, it is records instead.
  let tables = 0;
  for (let width = 1100; width >= 720; width -= 20) {
    await page.setViewportSize({ width, height: 900 });
    await settled(page);
    expect(await layoutProblems(page), `${width}px`).toEqual([]);
    if (await table.evaluate((node) => node.classList.contains("stacked")))
      continue;
    tables++;
    expect(await broken(), `as a table at ${width}px`).toEqual([]);
  }
  expect(tables).toBeGreaterThan(0);
  await expect(table).toHaveClass(/stacked/);
  await expect(order).toBeVisible();
  await expect(order).toHaveValue("metric:1");
});

test("the table of every statistic keeps its first column in view when scrolled", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/dashboard/#view=explore");
  await page.locator("#show-stats").click();
  await expect(page.locator("#data-head th")).toHaveCount(11);
  const panel = page.locator("#data-head").locator("xpath=ancestor::div[1]"),
    first = page.locator("#data-body tr").first().locator("td").first(),
    last = page.locator("#data-head th").last();
  // A dozen columns do not fit a phone; this table scrolls, by design.
  expect(
    await panel.evaluate((node) => node.scrollWidth > node.clientWidth),
  ).toBe(true);
  const before = { window: await first.boundingBox(), p99: await last.boundingBox() };
  await panel.evaluate((node) => node.scrollTo({ left: 240 }));
  await expect
    .poll(async () => (await last.boundingBox()).x)
    .toBeLessThan(before.p99.x - 200);
  // The column that says what a row is has not moved, and what scrolls
  // beneath it does not show through.
  expect((await first.boundingBox()).x).toBeCloseTo(before.window.x, 0);
  expect(
    await first.evaluate((cell) => {
      const style = getComputedStyle(cell);
      return [style.position, style.backgroundColor !== "rgba(0, 0, 0, 0)"];
    }),
  ).toEqual(["sticky", true]);
  // A row is a window and a series. Three series share each window, so the
  // window alone would leave three rows that look the same.
  await expect(first).toHaveText(
    /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} region=[\w-]+ · service=checkout$/,
  );
  const identities = await page
    .locator("#data-body tr td:first-child")
    .evaluateAll((cells) => cells.map((cell) => cell.textContent));
  expect(new Set(identities).size).toBe(identities.length);
  // On a phone the series is under the window, no wider than it, with the
  // whole of it in a tooltip; the room goes to the numbers.
  const series = first.locator(".label-line");
  await expect(series).toHaveAttribute("title", /^region=[\w-]+ · service=checkout$/);
  const boxes = { cell: await first.boundingBox(), series: await series.boundingBox(), time: await first.locator(".mono").boundingBox() };
  expect(boxes.series.y).toBeGreaterThan(boxes.time.y);
  expect(boxes.series.width).toBeLessThanOrEqual(boxes.time.width + 1);
  expect(boxes.cell.width).toBeLessThan(200);

  // With room, they are side by side on one line.
  await page.setViewportSize({ width: 1600, height: 900 });
  await settled(page);
  const wide = { series: await series.boundingBox(), time: await first.locator(".mono").boundingBox() };
  expect(wide.series.x).toBeGreaterThan(wide.time.x + wide.time.width);
  expect(Math.abs(wide.series.y - wide.time.y)).toBeLessThan(6);
});

test("a long range asks the API to merge windows, and live stays with stored ones", async ({
  page,
}) => {
  const queries = [];
  let streams = 0;
  await apiFixture(page, async (route, url) => {
    // Going live needs an event stream to connect to. This one says nothing
    // and asks not to be retried soon; without it live would start and then
    // stop on its own, in whichever order the browser got to them.
    if (url.pathname === "/v1/stream") {
      streams++;
      await route.fulfill({
        contentType: "text/event-stream",
        body: "retry: 60000\r\n\r\n: heartbeat\r\n\r\n",
      });
      return true;
    }
    if (url.pathname !== "/v1/query") return false;
    queries.push(Object.fromEntries(url.searchParams));
    await route.fulfill({
      json: result(url, url.searchParams.has("step") ? { step: "1h" } : {}),
    });
    return true;
  });
  await page.goto("/dashboard/");
  await connect(page);
  await page.locator("[data-view=explore]").click();

  await page.locator("[data-range='30d']").click();
  await expect(page.locator("#chart-description")).toContainText("1h steps");
  expect(queries.at(-1)).toMatchObject({ from: "-720h", step: "auto" });
  await page.locator("#show-points").click();
  await expect(page.locator("#data-head")).toContainText("Step start");

  // Live events describe single stored windows; a merged range has none.
  await page.locator("#live-toggle").click();
  await expect(page.locator("#toast")).toContainText("rolling time range");
  await expect(page.locator("#live-toggle")).toHaveAttribute(
    "aria-checked",
    "false",
  );
  expect(streams).toBe(0);

  await page.locator("[data-range='1y']").click();
  await expect.poll(() => queries.at(-1).from).toBe("-8760h");
  expect(queries.at(-1).step).toBe("auto");

  // Up to a day, stored windows are read as they are.
  await page.locator("[data-range='24h']").click();
  await expect.poll(() => queries.at(-1).from).toBe("-24h");
  expect(queries.at(-1).step).toBeUndefined();
  await expect(page.locator("#chart-description")).toContainText(
    "each stored window",
  );
  await expect(page.locator("#data-head")).toContainText("Window start");

  // Going live and then choosing a merged range turns live off.
  await page.locator("#live-toggle").click();
  await expect(page.locator("#live-toggle")).toHaveAttribute(
    "aria-checked",
    "true",
  );
  await expect.poll(() => streams).toBe(1);
  await expect(page.locator("#global-notice")).toBeHidden();
  await page.locator("[data-range='7d']").click();
  await expect(page.locator("#live-toggle")).toHaveAttribute(
    "aria-checked",
    "false",
  );
  expect(queries.at(-1)).toMatchObject({ from: "-168h", step: "auto" });
});

test("the chart reads from the keyboard and a series keeps its colour through a filter", async ({
  page,
}) => {
  await page.goto("/dashboard/#view=explore");
  await expect(page.locator(".series-path")).toHaveCount(3);
  const classes = () =>
    page
      .locator(".series-path")
      .evaluateAll((paths) =>
        paths.map((path) => path.getAttribute("class").match(/s\d/)[0]),
      );
  expect(await classes()).toEqual(["s1", "s2", "s3"]);
  await expect(page.locator("#legend button")).toHaveCount(3);

  // Focus reads the latest instant; arrows step back through the rest.
  const tooltip = page.locator("#chart-tooltip");
  await page.locator("#chart").focus();
  await expect(tooltip).toBeVisible();
  // The readout is announced as it changes, not only drawn.
  await expect(tooltip).toHaveAttribute("aria-live", "polite");
  await expect(page.getByRole("application", { name: /http\.request\.duration_ms, p95, 3 charted series/ })).toBeFocused();
  await expect(tooltip.locator(".tooltip-row")).toHaveCount(3);
  const latest = await tooltip.locator("strong").textContent();
  await page.keyboard.press("ArrowLeft");
  await page.keyboard.press("ArrowLeft");
  const earlier = await tooltip.locator("strong").textContent();
  expect(earlier).not.toBe(latest);
  expect(Date.parse(earlier.replace(" UTC", "Z").replace(" ", "T"))).toBe(
    Date.parse(latest.replace(" UTC", "Z").replace(" ", "T")) - 120000,
  );
  await expect(tooltip.locator(".tooltip-row b").first()).toHaveText(/\d/);
  await expect(page.locator("#hover-dots circle")).toHaveCount(3);
  // The chart is drawn again when its width changes. That does not take the
  // reading away from someone in the middle of it.
  await page.setViewportSize({ width: 1100, height: 720 });
  await settled(page);
  await expect(page.locator("#chart")).toBeFocused();
  await expect(tooltip).toBeVisible();
  expect(await tooltip.locator("strong").textContent()).toBe(earlier);
  await expect(page.locator("#hover-dots circle")).toHaveCount(3);
  await page.keyboard.press("Home");
  expect(await tooltip.locator("strong").textContent()).not.toBe(earlier);
  await page.keyboard.press("Escape");
  await expect(tooltip).toBeHidden();

  // The middle series alone is still the colour it was among three.
  await page.locator("#add-filter").click();
  await page.locator("#filter-key").fill("region");
  await page.locator("#filter-value").fill("us-east1");
  await page.getByRole("button", { name: "Apply filter" }).click();
  await expect(page.locator(".series-path")).toHaveCount(1);
  expect(await classes()).toEqual(["s2"]);
  // One series needs no legend: the title already names it.
  await expect(page.locator("#legend button")).toHaveCount(0);

  await page.locator("[data-remove-filter=region]").click();
  await expect(page.locator(".series-path")).toHaveCount(3);
  expect(await classes()).toEqual(["s1", "s2", "s3"]);

  // Hiding a series and showing it again does not disturb its neighbours.
  await page.locator("#legend button").first().click();
  expect(await classes()).toEqual(["s2", "s3"]);
  await expect(page.locator("#series-summary")).toHaveText(
    "2 charted / 3 returned",
  );
});

test("the theme follows the system until the reader chooses one", async ({
  browser,
  baseURL,
}) => {
  const background = (page) =>
    page.evaluate(() => getComputedStyle(document.body).backgroundColor);
  for (const [scheme, own, other] of [
    ["dark", "rgb(14, 14, 16)", "rgb(245, 245, 243)"],
    ["light", "rgb(245, 245, 243)", "rgb(14, 14, 16)"],
  ]) {
    const context = await browser.newContext({ colorScheme: scheme });
    const page = await context.newPage();
    await page.goto(`${baseURL}/dashboard/`);
    await expect(page.locator(".stat-card")).toHaveCount(4);
    expect(await background(page), scheme).toBe(own);
    expect(
      await page.evaluate(() => document.documentElement.dataset.theme),
    ).toBeUndefined();

    // The choice outlives a reload and wins over the system setting.
    await page.locator("#theme").click();
    expect(await background(page), `${scheme} toggled`).toBe(other);
    await page.reload();
    await expect(page.locator(".stat-card")).toHaveCount(4);
    expect(await background(page), `${scheme} reloaded`).toBe(other);
    await page.locator("#theme").click();
    expect(await background(page), `${scheme} toggled back`).toBe(own);
    await context.close();
  }
});

test("an address can open a view, and an unknown one falls back", async ({
  page,
}) => {
  await page.goto("/dashboard/#view=deadletters");
  await expect(page.locator("#page-title")).toHaveText("Dead letters");
  await expect(rows(page)).toHaveCount(3);
  await page.locator("[data-view=data]").click();
  expect(new URL(page.url()).hash).toBe("#view=data");
  await page.reload();
  await expect(page.locator("#page-title")).toHaveText("All data");
  await page.locator("[data-view=overview]").click();
  expect(new URL(page.url()).hash).toBe("");

  await page.goto("/dashboard/#view=nonsense");
  await page.reload();
  await expect(page.locator("#page-title")).toHaveText("Overview");
});

test("from a dead letter to the chart of what it carried", async ({ page }) => {
  await page.goto("/dashboard/#view=deadletters");
  await open(rows(page).first());
  await page.locator("#deadletter-explore").click();
  await expect(page.locator("#deadletter-dialog")).not.toBeVisible();
  await expect(page.locator("#page-title")).toHaveText("Explore");
  await expect(page.locator("#chart-title")).toHaveText(
    "http.request.duration_ms",
  );
  // An hour around the first window that is missing.
  await expect(
    page.locator("[data-range=custom]"),
  ).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("#custom-range")).toBeVisible();
  await expect(page.locator(".series-path")).toHaveCount(3);
});

test("the new views are accessible in both themes, open and closed", async ({
  browser,
  baseURL,
}) => {
  test.setTimeout(90000);
  for (const scheme of ["light", "dark"]) {
    const context = await browser.newContext({ colorScheme: scheme });
    const page = await context.newPage();
    await page.goto(`${baseURL}/dashboard/`);
    await expect(page.locator(".stat-card")).toHaveCount(4);
    for (const view of ["overview", "data", "explore", "deadletters"]) {
      await page.locator(`[data-view=${view}]`).click();
      if (view === "deadletters") await expect(rows(page)).toHaveCount(3);
      expect(await violations(page), `${scheme} ${view}`).toEqual([]);
    }
    // Every state of a dead letter, and the explanation beneath them.
    await page.locator("[data-dl-state='']").click();
    await expect(rows(page)).toHaveCount(6);
    await page.locator("#deadletter-explainer summary").click();
    expect(await violations(page), `${scheme} all dead letters`).toEqual([]);
    for (const index of [0, 1, 2, 3]) {
      await open(rows(page).nth(index));
      await expect(page.locator("#deadletter-dialog .callout")).toBeVisible();
      expect(await violations(page), `${scheme} detail ${index}`).toEqual([]);
      await page.keyboard.press("Escape");
    }
    // The chart with its readout open.
    await page.locator("[data-view=explore]").click();
    await page.locator("#chart").focus();
    await expect(page.locator("#chart-tooltip")).toBeVisible();
    expect(await violations(page), `${scheme} chart readout`).toEqual([]);
    await context.close();
  }
});

test("copying an ID from a row copies all of it and leaves the row closed", async ({
  page,
  context,
}) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await page.goto("/dashboard/#view=deadletters");
  await expect(rows(page)).toHaveCount(3);
  const sheet = page.locator("#deadletter-dialog"),
    copied = () => page.evaluate(() => navigator.clipboard.readText());
  // The row shows a shortened ID; what is copied is the whole one.
  await expect(rows(page).first()).toContainText("9f2c1a4b…8146");
  await rows(page).first().getByRole("button", { name: "Copy batch ID" }).click();
  await expect(page.locator("#toast")).toHaveText("Copied batch ID.");
  expect(await copied()).toBe("9f2c1a4be6d84f0fa1c3e7b25d908146");
  // A row opens from anywhere else on it, not from its copy button.
  await expect(sheet).not.toBeVisible();

  // In the detail every identifier has the same control, and using one
  // leaves the detail open.
  await open(rows(page).first());
  await expect(sheet.locator(".callout")).toBeVisible();
  await sheet.getByRole("button", { name: "Copy request ID" }).click();
  await expect(page.locator("#toast")).toHaveText("Copied request ID.");
  expect(await copied()).toBe("6b1f0d2c9a3e4f5d");
  await sheet.getByRole("button", { name: "Copy dead-letter ID" }).click();
  expect(await copied()).toMatch(/^[0-9a-f]{32}$/);
  await expect(sheet).toBeVisible();
});

// Segoe UI, San Francisco and DejaVu Sans differ in width by a fifth, so a
// layout checked in one of them says little about the others. Every view is
// checked at every width in the font the tests run in and in a wide one.
for (const font of ["the system font", "a wide font"])
  test(`every view fits its window, from a phone to a desktop, in ${font}`, async ({
    page,
    context,
  }) => {
    test.setTimeout(120000);
    if (font === "a wide font") await useWideFont(context);
    const errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.goto("/dashboard/");
    await expect(page.locator(".stat-card")).toHaveCount(4);
    const table = page.locator("#deadletter-table");

    // 1200 is the narrowest window that still has four cards to a row.
    for (const width of [360, 600, 820, 1024, 1200, 1280, 1600]) {
      await page.setViewportSize({ width, height: 900 });
      const fits = async (what) => {
        await settled(page);
        expect(
          await layoutProblems(page),
          `${what} at ${width}px in ${font}`,
        ).toEqual([]);
      };
      await page.locator("[data-view=overview]").click();
      await fits("the overview");
      // A card's name is whole at every width: its kind gives way first.
      expect(
        await page
          .locator(".stat-label > span:first-child")
          .evaluateAll((names) =>
            names
              .filter((name) => name.scrollWidth > name.clientWidth)
              .map((name) => name.textContent),
          ),
        `card names cut short at ${width}px in ${font}`,
      ).toEqual([]);
      await page.locator("[data-view=data]").click();
      await fits("all data");

      await page.locator("[data-view=explore]").click();
      await fits("the series table");
      await page.locator("#show-points").click();
      await fits("the data points");
      await page.locator("#show-stats").click();
      await expect(page.locator("#data-head th")).toHaveCount(11);
      // A dozen columns are compared down their length: this one table
      // keeps its headings and scrolls, at every width.
      await expect(page.locator("#data-head")).toBeVisible();
      await fits("every statistic");
      await page.locator("#show-series").click();

      await page.locator("[data-view=activity]").click();
      await fits("live activity");

      await page.locator("[data-view=deadletters]").click();
      await page.locator("[data-dl-state='']").click();
      await expect(rows(page)).toHaveCount(6);
      await fits("the dead letters");
      // What opens a row is on screen, never past the edge of the panel.
      for (const control of await rows(page).locator(".row-open").all()) {
        const box = await control.boundingBox();
        expect(box.x, `open control at ${width}px`).toBeGreaterThanOrEqual(0);
        expect(
          box.x + box.width,
          `open control at ${width}px`,
        ).toBeLessThanOrEqual(width);
      }
      await open(rows(page).first());
      await expect(page.locator("#deadletter-detail .callout")).toBeVisible();
      await fits("a dead letter");
      await page.keyboard.press("Escape");
      await open(rows(page).nth(2));
      await expect(
        page.locator("#deadletter-detail .raw-preview"),
      ).toBeVisible();
      await fits("an unreadable dead letter");
      await page.keyboard.press("Escape");

      // A phone or a tablet reads records; a laptop reads the table, in
      // either font.
      if (width <= 820) await expect(table).toHaveClass(/stacked/);
      if (width >= 1280) await expect(table).not.toHaveClass(/stacked/);
    }
    expect(errors).toEqual([]);
  });

// The navigation has three forms: a rail at the side of a wide window, a line
// under the header of a narrower one, and a bar along the bottom of a phone.
// In each, every view is on screen by its full name and none is behind a
// scroll.
for (const font of ["the system font", "a wide font"])
  test(`every view is one step away at every width, in ${font}`, async ({
    page,
    context,
  }) => {
    if (font === "a wide font") await useWideFont(context);
    await page.goto("/dashboard/");
    await expect(page.locator(".stat-card")).toHaveCount(4);
    const nav = page.getByRole("navigation", { name: "Dashboard" });
    const names = [
      "Overview",
      "All data",
      "Explore",
      "Live activity",
      "Dead letters",
      "Saved views",
    ];
    const height = 800;
    for (const width of [360, 390, 600, 720, 721, 820, 1024, 1259, 1260, 1600]) {
      await page.setViewportSize({ width, height });
      await settled(page);
      const where = `at ${width}px in ${font}`;
      const tops = new Set();
      for (const name of names) {
        // By its whole name, even where only its first word is drawn.
        const button = nav.getByRole("button", {
          name: new RegExp(`^${name}`),
        });
        await expect(button, `${name} ${where}`).toBeVisible();
        const box = await button.boundingBox();
        expect(box.x, `${name} ${where}`).toBeGreaterThanOrEqual(0);
        expect(box.x + box.width, `${name} ${where}`).toBeLessThanOrEqual(width);
        expect(box.y, `${name} ${where}`).toBeGreaterThanOrEqual(0);
        expect(box.y + box.height, `${name} ${where}`).toBeLessThanOrEqual(height);
        // What is drawn of the label fits inside its button.
        expect(
          await button.evaluate((node) => {
            const label = node.querySelector("span");
            return (
              label.getBoundingClientRect().right <=
              node.getBoundingClientRect().right + 1
            );
          }),
          `${name} ${where}`,
        ).toBe(true);
        tops.add(Math.round(box.y));
      }
      // On one line the labels keep clear of each other: text that touches
      // its neighbour is one long word.
      if (width < 1260) {
        const gaps = await nav.evaluate((node) => {
          const labels = [...node.querySelectorAll("button > span:first-of-type")]
            .map((label) => {
              // The drawn text only: the part that is read out but not drawn
              // has no width to speak of.
              const range = document.createRange();
              range.selectNodeContents(label.firstChild);
              return range.getBoundingClientRect();
            })
            .sort((a, b) => a.left - b.left);
          return labels.slice(1).map((box, i) => Math.round(box.left - labels[i].right));
        });
        expect(Math.min(...gaps), `between labels ${where}`).toBeGreaterThanOrEqual(8);
      }
      expect(
        await nav.evaluate((node) => node.scrollWidth <= node.clientWidth + 1),
        where,
      ).toBe(true);
      const placed = await nav.evaluate((node) => ({
        position: getComputedStyle(node).position,
        bottom: Math.round(node.getBoundingClientRect().bottom),
        left: Math.round(node.getBoundingClientRect().left),
      }));
      if (width <= 720) {
        // A bar along the bottom, all six on one line.
        expect(placed.position, where).toBe("fixed");
        expect(placed.bottom, where).toBe(height);
        expect(tops.size, where).toBe(1);
      } else if (width < 1260) {
        // A line under the header, in the flow of the page.
        expect(placed.position, where).not.toBe("fixed");
        expect(tops.size, where).toBe(1);
      } else {
        // A rail: one above another.
        expect(tops.size, where).toBe(6);
      }
      // The one count that is an alarm is in sight in all three.
      const alarm = page.locator("#deadletter-count");
      await expect(alarm, where).toBeVisible();
      await expect(alarm, where).toHaveText("3");
      expect(await layoutProblems(page), where).toEqual([]);
    }

    // On a phone the bar stays put while the page scrolls, and the foot of
    // the page clears it.
    await page.setViewportSize({ width: 390, height });
    await page.locator("[data-view=deadletters]").click();
    await expect(page.locator("#page-title")).toHaveText("Dead letters");
    await page.evaluate(() => scrollTo(0, document.documentElement.scrollHeight));
    const bar = await nav.boundingBox(),
      foot = await page.locator("footer").boundingBox();
    expect(Math.round(bar.y + bar.height)).toBe(height);
    expect(foot.y + foot.height).toBeLessThanOrEqual(bar.y);
    await expect(
      nav.getByRole("button", { name: /^Dead letters/ }),
    ).toHaveAttribute("aria-current", "page");
    // A message that pops up from the foot of the page clears it too.
    await page.locator("[data-view=explore]").click();
    await page.locator("#share").click();
    const toast = page.locator("#toast");
    await expect(toast).toHaveClass(/visible/);
    const message = await toast.boundingBox(),
      barNow = await nav.boundingBox();
    expect(message.y + message.height).toBeLessThanOrEqual(barNow.y);
  });

test("the navigation is accessible as a line under the header and as a bar", async ({
  page,
}) => {
  await page.goto("/dashboard/#view=deadletters");
  await expect(rows(page)).toHaveCount(3);
  for (const width of [820, 390]) {
    await page.setViewportSize({ width, height: 800 });
    await settled(page);
    // The page keeps its landmarks when the rail stops being a box.
    await expect(page.getByRole("navigation", { name: "Dashboard" })).toBeVisible();
    await expect(page.getByRole("main")).toBeVisible();
    await expect(page.getByRole("banner")).toBeVisible();
    expect(await violations(page), `${width}px`).toEqual([]);
    // The keyboard reaches every view in order.
    await page.locator("[data-view=overview]").focus();
    for (const view of ["data", "explore", "activity", "deadletters", "saved"]) {
      await page.keyboard.press("Tab");
      await expect(page.locator(`[data-view=${view}]`)).toBeFocused();
    }
    await page.keyboard.press("Enter");
    await expect(page.locator("#page-title")).toHaveText("Saved views");
    await page.locator("[data-view=deadletters]").click();
  }
});

test("a table too wide for its panel is drawn as records, and as a table again when there is room", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/dashboard/#view=deadletters");
  await page.locator("[data-dl-state='']").click();
  await expect(rows(page)).toHaveCount(6);
  const table = page.locator("#deadletter-table"),
    head = table.locator("thead");
  await expect(table).toHaveClass(/stacked/);
  await expect(head).toBeHidden();
  // Each value of a record is named by its cell.
  const cell = rows(page).first().locator("td[data-label=Stored]");
  expect(
    await cell.evaluate((node) => getComputedStyle(node, "::before").content),
  ).toBe('"Stored"');
  await expect(cell).toContainText("0 of 2 windows");
  // A record opens from anywhere on it and from its own control.
  await open(rows(page).first());
  const sheet = page.locator("#deadletter-dialog");
  await expect(sheet.locator(".callout")).toBeVisible();
  expect((await sheet.boundingBox()).width).toBeLessThanOrEqual(390);
  // The sampled points are records too, not a table scrolled sideways, and
  // the sheet around them does not scroll sideways either.
  const sample = sheet.locator("#deadletter-sample");
  await expect(sample).toHaveClass(/stacked/);
  expect(
    await sheet
      .locator("#deadletter-detail")
      .evaluate((node) => node.scrollWidth <= node.clientWidth),
  ).toBe(true);
  // A name is set in the reading font even where its value is fixed-width.
  expect(
    await sample
      .locator("td.mono")
      .first()
      .evaluate((node) => [
        getComputedStyle(node, "::before").content,
        getComputedStyle(node, "::before").fontFamily ===
          getComputedStyle(document.body).fontFamily,
      ]),
  ).toEqual(['"Time (UTC)"', true]);
  await page.keyboard.press("Escape");
  await rows(page).nth(1).locator(".row-open").click();
  await expect(page.locator("#deadletter-heading")).toHaveText(
    "Batch 41d07c9e…2f05",
  );
  await page.keyboard.press("Escape");

  // Room returns: the same rows are a table with its headings again.
  await page.setViewportSize({ width: 1600, height: 900 });
  await settled(page);
  await expect(table).not.toHaveClass(/stacked/);
  await expect(head).toBeVisible();
  await expect(table.locator("thead th")).toHaveText([
    "Status",
    "Set aside",
    "Batch",
    "What it carried",
    "Stored",
    "Open",
  ]);
  await page.setViewportSize({ width: 700, height: 900 });
  await settled(page);
  await expect(table).toHaveClass(/stacked/);
  expect(await layoutProblems(page)).toEqual([]);
  // A record uses the room its panel has: several values to a line here,
  // one to a line on a phone.
  const tops = () =>
    rows(page)
      .first()
      .evaluate((row) =>
        ["Status", "Set aside"].map((label) =>
          Math.round(
            row
              .querySelector(`td[data-label="${label}"]`)
              .getBoundingClientRect().top,
          ),
        ),
      );
  let [status, setAside] = await tops();
  expect(setAside).toBe(status);
  await page.setViewportSize({ width: 390, height: 844 });
  await settled(page);
  [status, setAside] = await tops();
  expect(setAside).toBeGreaterThan(status);

  // Options that do not fit a narrow screen wrap; none is hidden.
  await page.setViewportSize({ width: 360, height: 800 });
  await page.locator("[data-view=explore]").click();
  const custom = page.locator("[data-range=custom]");
  await custom.scrollIntoViewIfNeeded();
  await expect(custom).toBeInViewport({ ratio: 1 });
  expect(await layoutProblems(page)).toEqual([]);
});

test("a long metric name is cut short in its column instead of widening the table", async ({
  page,
}) => {
  const long = `service.${"very_long_segment.".repeat(8)}latency_ms`;
  const item = deadLetter(4, {
    metrics: [{ metric: long, kind: "histogram", points: 30 }],
  });
  await apiFixture(
    page,
    deadLetterRoutes((url) =>
      url.pathname === "/v1/dead-letters"
        ? deadLetterPage([item], { open: 1, open_points: 30 })
        : deadLetterDetail(item),
    ),
  );
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.goto("/dashboard/");
  await connect(page);
  await page.locator("[data-view=deadletters]").click();
  await expect(rows(page)).toHaveCount(1);
  const table = page.locator("#deadletter-table"),
    chip = rows(page).locator(".chip").first();
  await settled(page);
  // The table keeps its form and its panel does not scroll.
  await expect(table).not.toHaveClass(/stacked/);
  expect(await layoutProblems(page)).toEqual([]);
  // The name ends in an ellipsis, and is whole in its tooltip.
  expect(
    await chip.evaluate((node) => node.scrollWidth > node.clientWidth),
  ).toBe(true);
  await expect(chip).toHaveAttribute("title", `${long} · 30 points`);
  // In the detail, where there is room to wrap, it is shown in full.
  await open(rows(page));
  await expect(page.locator("#deadletter-detail .bar-list")).toContainText(
    long,
  );
  expect(await layoutProblems(page)).toEqual([]);
});

test("a metric that stopped reporting is shown as it last was, and the chart says where its data is", async ({
  page,
}) => {
  // Both metrics last reported three hours ago. A rolling hour holds nothing;
  // a range that reaches back three hours holds an hour of points.
  const newest = Date.now() - 180 * 60000;
  const stale = {
    metrics: [
      {
        metric: "requests.total",
        kind: "counter",
        series_count: 2,
        oldest_window: new Date(newest - 86400000).toISOString(),
        newest_window: new Date(newest).toISOString(),
      },
      {
        metric: "queue.depth",
        kind: "gauge",
        series_count: 2,
        oldest_window: new Date(newest - 86400000).toISOString(),
        newest_window: new Date(newest).toISOString(),
      },
    ],
  };
  const queries = [];
  const span = (url) => {
    const from = url.searchParams.get("from"),
      to = url.searchParams.get("to");
    const rolling = /^-(\d+)(m|h)$/.exec(from);
    const end = to ? Date.parse(to) : Date.now();
    const start = rolling
      ? end - Number(rolling[1]) * (rolling[2] === "h" ? 3600000 : 60000)
      : Date.parse(from);
    return [start, end];
  };
  await apiFixture(page, async (route, url) => {
    if (url.pathname === "/v1/metrics") {
      await route.fulfill({ json: stale });
      return true;
    }
    if (url.pathname !== "/v1/query") return false;
    queries.push(Object.fromEntries(url.searchParams));
    const [start, end] = span(url);
    const metric = url.searchParams.get("metric"),
      kind = metric === "requests.total" ? "counter" : "gauge";
    const inside = [];
    for (let t = newest - 59 * 60000; t <= newest; t += 60000)
      if (t >= start && t < end) inside.push(t);
    await route.fulfill({
      json: {
        metric,
        aggregation: url.searchParams.get("agg"),
        from: new Date(start).toISOString(),
        to: new Date(end).toISOString(),
        truncated: false,
        // Like the service, a result with no series names no kind.
        kind: inside.length ? kind : "",
        series: inside.length
          ? ["west", "east"]
              .filter(
                (region) =>
                  !url.searchParams.has("label.region") ||
                  url.searchParams.get("label.region") === region,
              )
              .map((region, index) => ({
                kind,
                labels: { region },
                // A value that depends on the instant alone: 159 at the
                // newest window, whichever range it is read through.
                points: inside.map((t) => ({
                  t: new Date(t).toISOString(),
                  v: 159 - (newest - t) / 60000 + index * 50,
                })),
              }))
          : [],
      },
    });
    return true;
  });
  await page.goto("/dashboard/");
  await connect(page);

  // The overview does not go blank: each card reads the hour its metric was
  // last heard from, and says how long ago that was.
  const cards = page.locator(".stat-card");
  await expect(cards).toHaveCount(2);
  await expect(cards.first().locator(".stat-number")).toHaveText("159");
  await expect(cards.first()).toContainText("sum · latest window, 3 h ago");
  await expect(cards.first().locator("polyline")).toHaveCount(1);
  await expect(cards.nth(1)).toContainText("last · latest window, 3 h ago");
  const card = queries.find((query) => query.to);
  expect(Date.parse(card.to)).toBeGreaterThan(newest);
  expect(Date.parse(card.to)).toBeLessThanOrEqual(newest + 5 * 60000);
  expect(Date.parse(card.to) - Date.parse(card.from)).toBe(3600000);
  await expect(page.locator("#health-grid")).toContainText("3 h ago");

  // The explorer's hour is empty. It says where the data is, keeps the kind
  // the catalog knows, and offers the shortest range that reaches the data.
  await page.locator("[data-view=explore]").click();
  const empty = page.locator("#chart-empty");
  await expect(empty).toContainText("No observations in this range");
  await expect(empty).toContainText("The latest data for this metric is from");
  await expect(empty).toContainText("UTC, 3 h ago.");
  await expect(page.locator("#metric-kind")).toHaveText("counter");
  await expect(page.locator("#series-summary")).toHaveText(
    "0 charted / 0 returned",
  );
  const reach = empty.getByRole("button", { name: "Show the last 6 hours" });
  await reach.click();
  await expect(page.locator("[data-range='6h']")).toHaveAttribute(
    "aria-pressed",
    "true",
  );
  expect(queries.at(-1)).toMatchObject({ from: "-6h" });
  // Series that arrive after an empty result are charted, not just returned.
  await expect(page.locator("#series-summary")).toHaveText(
    "2 charted / 2 returned",
  );
  await expect(page.locator(".series-path")).toHaveCount(2);
  await expect(empty).toBeHidden();
  await expect(page.locator("#query-duration")).toContainText("120 points in");

  // A filter that excludes everything is named as the cause, and one click
  // removes it.
  await page.locator("#add-filter").click();
  await page.locator("#filter-key").fill("region");
  await page.locator("#filter-value").fill("north");
  await page.getByRole("button", { name: "Apply filter" }).click();
  await expect(empty).toContainText("No series match these label filters");
  await empty.getByRole("button", { name: "Remove the filters" }).click();
  await expect(page.locator(".series-path")).toHaveCount(2);
  await expect(page.locator("#filter-chips .filter-chip")).toHaveCount(0);

  // Series the reader hid stay hidden through a refresh: only an empty
  // result resets the choice.
  const charted = page.locator("#data-body input[data-series]");
  await charted.nth(0).uncheck();
  await charted.nth(1).uncheck();
  await expect(page.locator("#series-summary")).toHaveText(
    "0 charted / 2 returned",
  );
  await page.getByRole("button", { name: "Run query" }).click();
  await expect(page.locator("#query-duration")).toContainText("120 points in");
  await expect(page.locator("#series-summary")).toHaveText(
    "0 charted / 2 returned",
  );
  await expect(empty).toContainText("No series selected");
});

test("an empty chart claims nothing about a metric the catalog does not list", async ({
  page,
}) => {
  // A shared link can name a metric that has since expired, or that this
  // tenant never had. Nothing is known about where its data might be.
  await apiFixture(page, async (route, url) => {
    if (
      url.pathname !== "/v1/query" ||
      url.searchParams.get("metric") !== "gone.metric"
    )
      return false;
    await route.fulfill({
      json: {
        metric: "gone.metric",
        kind: "",
        aggregation: "sum",
        from: new Date(Date.now() - 3600000).toISOString(),
        to: new Date().toISOString(),
        truncated: false,
        series: [],
      },
    });
    return true;
  });
  const shared = new URLSearchParams({
    metric: "gone.metric",
    agg: "sum",
    range: "1h",
    filters: JSON.stringify({ region: "east" }),
  });
  await page.goto(`/dashboard/#${shared}`);
  await page.locator("#connect").click();
  await page
    .getByLabel("Query API URL", { exact: true })
    .fill(new URL(page.url()).origin);
  await page.getByLabel("Tenant API key", { exact: true }).fill(key);
  await page.locator("#connection-submit").click();
  await expect(page.locator("#workspace-name")).toHaveText(
    "Connected workspace",
  );
  await page.locator("[data-view=explore]").click();
  await expect(page.locator("#chart-title")).toHaveText("gone.metric");
  const empty = page.locator("#chart-empty");
  await expect(empty).toContainText("No observations in this range");
  await expect(empty).toContainText(
    "Try a wider time range, remove label filters, or an aggregation",
  );
  await expect(empty).not.toContainText("latest data");
  await expect(empty).not.toContainText("Invalid");
  await expect(empty.getByRole("button")).toHaveCount(0);
});

test("the overview leads with the metrics reporting now, not the first by name", async ({
  page,
}) => {
  const at = (minutes) => new Date(Date.now() - minutes * 60000).toISOString();
  await apiFixture(page, async (route, url) => {
    if (url.pathname !== "/v1/metrics") return false;
    await route.fulfill({
      json: {
        metrics: [
          { metric: "a.abandoned", kind: "gauge", series_count: 1, newest_window: at(6000) },
          { metric: "b.busy", kind: "counter", series_count: 3, newest_window: at(1) },
          { metric: "c.current", kind: "gauge", series_count: 2, newest_window: at(0) },
          { metric: "d.dated", kind: "gauge", series_count: 1, newest_window: at(900) },
          { metric: "e.unknown", kind: "gauge", series_count: 1 },
        ],
      },
    });
    return true;
  });
  await page.goto("/dashboard/");
  await page.locator("#connect").click();
  await page.getByLabel("Query API URL", { exact: true }).fill(new URL(page.url()).origin);
  await page.getByLabel("Tenant API key", { exact: true }).fill("fxg_browser_fixture-secret");
  await page.locator("#connection-submit").click();
  await expect(page.locator("#workspace-name")).toHaveText("Connected workspace");

  // The chart opens on the freshest metric, and the tiles follow in order.
  await expect(page.locator("#metric")).toHaveValue("c.current");
  await expect(page.locator("#chart-title")).toHaveText("c.current");
  await expect(page.locator(".stat-card .stat-label > span:first-child")).toHaveText([
    "c.current",
    "b.busy",
    "d.dated",
    "a.abandoned",
  ]);
  // The list of everything stays in name order until asked otherwise.
  await page.locator("[data-view=data]").click();
  await expect(page.locator("#data-rows .metric-name").first()).toHaveText("a.abandoned");
  await expect(page.locator("#data-rows tr").nth(4)).toContainText("—");
});

test("every statistic of every window can be read side by side and exported", async ({
  page,
}) => {
  await page.goto("/dashboard/#view=explore");
  await expect(page.locator(".series-path")).toHaveCount(3);
  await page.locator("#show-stats").click();
  await expect(page.locator("#show-stats")).toHaveAttribute("aria-pressed", "true");
  // A histogram has percentiles as well as the six scalar statistics.
  // What a row is, a window and a series, is the first column.
  await expect(page.locator("#data-head th")).toHaveText([
    "Window start (UTC) Series labels",
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "last",
    "p50",
    "p90",
    "p95",
    "p99",
  ]);
  const body = page.locator("#data-body tr");
  await expect(body).toHaveCount(25);
  await expect(page.locator("#table-summary")).toContainText("1–25 of 180 windows");
  // No cell is left unread.
  expect(
    await page.locator("#data-body td.num").evaluateAll((cells) => cells.filter((cell) => cell.textContent === "—").length),
  ).toBe(0);
  await page.locator("#next").click();
  await expect(page.locator("#table-summary")).toContainText("26–50 of 180");
  await page.locator("#series-search").fill("us-east1");
  await expect(page.locator("#table-summary")).toContainText("of 60 windows");

  const download = page.waitForEvent("download");
  await page.locator("#export").click();
  const exported = (await readFile(await (await download).path(), "utf8")).split("\r\n");
  expect(exported[0]).toBe("metric,kind,labels,window_start,count,sum,avg,min,max,last,p50,p90,p95,p99");
  expect(exported).toHaveLength(181);
  await expect(page.locator("#toast")).toContainText("every statistic for 180 windows");

  // A gauge has no histogram to estimate percentiles from.
  await page.locator("#series-search").fill("");
  await page.locator("#metric").selectOption("queue.depth");
  await expect(page.locator("#data-head th")).toHaveCount(7);
  await expect(page.locator("#data-head")).not.toContainText("p95");
  await expect(body).toHaveCount(25);
});

test("statistics are read once for the range on screen, in turn, and a failure can be retried", async ({
  page,
}) => {
  const queries = [];
  let fail = "";
  await apiFixture(page, async (route, url) => {
    if (url.pathname !== "/v1/query") return false;
    const agg = url.searchParams.get("agg");
    queries.push(Object.fromEntries(url.searchParams));
    if (agg === fail) {
      await route.fulfill({ status: 503, headers: { "Retry-After": "2" } });
      return true;
    }
    return false;
  });
  await page.goto("/dashboard/");
  await connect(page);
  await page.locator("[data-view=explore]").click();
  await page.locator("#add-filter").click();
  await page.locator("#filter-key").fill("region");
  await page.locator("#filter-value").fill("west");
  await page.getByRole("button", { name: "Apply filter" }).click();
  await expect(page.locator("#series-summary")).toHaveText("1 charted / 1 returned");

  fail = "max";
  const before = queries.length;
  await page.locator("#show-stats").click();
  await expect(page.locator("#data-body")).toContainText("The statistics could not be read");
  // It stopped at the failure rather than pressing on.
  const read = queries.slice(before).map((query) => query.agg);
  expect(read).toEqual(["count", "avg", "min", "max"]);

  fail = "";
  const retried = queries.length;
  await page.locator("[data-reload-stats]").click();
  await expect(page.locator("#data-body tr")).toHaveCount(25);
  const again = queries.slice(retried);
  // The chart's own aggregation, sum, is already on the page and is not asked
  // for again. Every other read covers the chart's exact range and filter.
  expect(again.map((query) => query.agg)).toEqual(["count", "avg", "min", "max", "last"]);
  for (const query of again) {
    expect(query["label.region"]).toBe("west");
    expect(Date.parse(query.to) - Date.parse(query.from)).toBe(3600000);
    expect(query.from).toMatch(/^\d{4}-/);
  }
  await expect(page.locator("#data-head th")).toHaveCount(7);

  // Looking at the series and coming back does not read everything again.
  await page.locator("#show-series").click();
  await page.locator("#show-stats").click();
  await expect(page.locator("#data-body tr")).toHaveCount(25);
  expect(queries.length).toBe(retried + 5);

  // A new query the reader asked for does.
  await page.locator("[data-range='15m']").click();
  await expect.poll(() => queries.length).toBe(retried + 5 + 1 + 5);
});

test("a lone series is filled beneath only when its axis starts at zero", async ({
  page,
}) => {
  // West runs from 0 to 59 and east from 100 to 159, whichever are returned.
  await apiFixture(page, async (route, url) => {
    if (url.pathname !== "/v1/query") return false;
    const data = result(url);
    for (const series of data.series)
      series.points = series.points.map((point, i) => ({
        ...point,
        v: i + (series.labels.region === "east" ? 100 : 0),
      }));
    await route.fulfill({ json: data });
    return true;
  });
  await page.goto("/dashboard/");
  await connect(page);
  await page.locator("[data-view=explore]").click();
  const only = async (region) => {
    await page.locator("#add-filter").click();
    await page.locator("#filter-key").fill("region");
    await page.locator("#filter-value").fill(region);
    await page.getByRole("button", { name: "Apply filter" }).click();
    await expect(page.locator("#series-summary")).toHaveText("1 charted / 1 returned");
  };
  const baseline = page.locator("#chart text").first();

  // Two series: lines only. Fills would overlap and say nothing.
  await expect(page.locator(".series-path")).toHaveCount(2);
  await expect(page.locator(".series-area")).toHaveCount(0);

  // West's axis starts at zero, so a fill is the distance it claims to be.
  await only("west");
  await expect(baseline).toHaveText("0");
  await expect(page.locator(".series-area")).toHaveCount(1);

  // East's axis starts at 100, where a fill would make a rise of a half look
  // like a rise from nothing.
  await page.locator("[data-remove-filter=region]").click();
  await expect(page.locator("#series-summary")).toHaveText("2 charted / 2 returned");
  await only("east");
  await expect(baseline).toHaveText("100");
  await expect(page.locator(".series-path")).toHaveCount(1);
  await expect(page.locator(".series-area")).toHaveCount(0);
});
