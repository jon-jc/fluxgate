// The dead-letter view: batches that were accepted and could not be stored.
//
// It answers three questions in order. Is anything wrong, and can the answer
// be trusted? Which batches, and what did each carry? What happened to this
// one, and what should be done about it?
import {
  deadLetterStatus,
  deadLetterVerdict,
  deadLettersCSV,
  formatBytes,
  formatCount,
  formatDuration,
  formatExact,
  normalizeDeadLetterDetail,
  normalizeDeadLetterPage,
  relativeTime,
  shortId,
  utc,
} from "./core.js";
import {
  $,
  $$,
  copyButton,
  download,
  escape,
  fitTable,
  icon,
  openDialog,
  timeAgo,
  timeExact,
  toast,
} from "./ui.js";

const PAGE = 50;
const VIEW_REFRESH_MS = 20000;
const SUMMARY_REFRESH_MS = 60000;
const RUNBOOK =
  "https://fluxgate-docs.vercel.app/guides/recovery/#dead-letter-replay";
const toneIcon = { good: "good", warning: "warning", critical: "critical" };
const statusIcon = {
  recovered: "good",
  partial: "partial",
  missing: "critical",
  unreadable: "critical",
};

export const statusPill = (status) =>
  `<span class="status-pill tone-${status.tone}">${icon(statusIcon[status.key])}${escape(status.label)}</span>`;

// How much of a batch is stored: one segment per window while they fit, so
// "1 of 3" can be seen as well as read.
function storedMeter(item, status) {
  if (!item.windows) return '<span class="cell-sub">Not known</span>';
  const tone = item.windowsCommitted === item.windows ? "good" : status.tone;
  const segments =
    item.windows <= 12
      ? Array.from(
          { length: item.windows },
          (_, i) => `<i${i < item.windowsCommitted ? ' class="on"' : ""}></i>`,
        ).join("")
      : `<i class="on" style="flex:${item.windowsCommitted}"></i><i style="flex:${item.windows - item.windowsCommitted}"></i>`;
  return `<div class="meter tone-${tone}"><div class="meter-track" aria-hidden="true">${segments}</div><span class="meter-text">${formatCount(item.windowsCommitted)} of ${formatCount(item.windows)} ${item.windows === 1 ? "window" : "windows"}</span></div>`;
}

function carried(item) {
  const shown = item.metrics.slice(0, 2),
    more = item.metrics.length - shown.length;
  const chips = shown
    .map(
      (metric) =>
        `<span class="chip" title="${escape(`${metric.metric} · ${formatCount(metric.points)} points`)}">${escape(metric.metric)}</span>`,
    )
    .join("");
  const extra =
    more > 0 || item.metricsTruncated
      ? `<span class="chip more">+${more}${item.metricsTruncated ? " or more" : ""}</span>`
      : "";
  const size = `${formatCount(item.points)} ${item.points === 1 ? "point" : "points"} · ${formatBytes(item.payloadBytes)}`;
  // "fill" takes the width the table gives the column and never widens it: a
  // long metric name is cut short here and shown whole in its tooltip.
  if (item.reason === "invalid_envelope")
    return `<div class="fill"><span>${escape(item.detail || "The payload could not be decoded.")}</span><span class="cell-sub">${item.points ? `${formatCount(item.points)} points declared · ` : ""}${formatBytes(item.payloadBytes)}</span></div>`;
  return `<div class="fill"><div class="chip-list">${chips}${extra}</div><span class="cell-sub">${size}</span></div>`;
}

export function createDeadLetters({
  getClient,
  onUnauthorized,
  onSummary,
  explore,
}) {
  const view = {
    // "idle" until first asked; "loading"; "ready"; "unavailable" when the
    // service has no such route; "error" otherwise.
    status: "idle",
    error: "",
    filter: "open",
    chosen: false,
    search: "",
    items: [],
    nextCursor: "",
    summary: null,
    loadedAt: 0,
    visible: false,
  };
  let controller,
    sequence = 0,
    viewTimer,
    summaryTimer,
    detailController;

  const section = $("#deadletters-section");

  function matches(item) {
    const query = view.search.trim().toLowerCase();
    if (!query) return true;
    return [
      item.id,
      item.batchId,
      item.requestId,
      item.reason,
      item.detail,
      deadLetterStatus(item).label,
      ...item.metrics.map((metric) => metric.metric),
    ].some((value) => value.toLowerCase().includes(query));
  }

  function renderVerdict() {
    const target = $("#deadletter-verdict");
    const set = (tone, name, headline, detail, check = "") => {
      target.className = `verdict tone-${tone}`;
      target.innerHTML = `${icon(name)}<div class="verdict-headline">${escape(headline)}</div><div class="verdict-detail">${detail}</div>${check}`;
    };
    if (view.status === "idle" || (view.status === "loading" && !view.summary))
      return set(
        "neutral",
        "clock",
        "Checking the dead-letter queue…",
        "Asking the query service what the pipeline could not deliver.",
      );
    if (view.status === "unavailable")
      return set(
        "info",
        "info",
        "This query service does not list dead letters",
        "It predates the dead-letter index. Upgrade the query service and the aggregator to see undelivered batches here.",
      );
    if (view.status === "error" && !view.summary)
      return set(
        "warning",
        "warning",
        "Could not check for dead letters",
        `${escape(view.error)} <button class="button" id="deadletter-retry">Try again</button>`,
      );

    const summary = view.summary,
      verdict = deadLetterVerdict(summary);
    const check =
      verdict.check === "never"
        ? '<div class="verdict-check"><span>Queue last read</span><b>Never</b></div>'
        : `<div class="verdict-check"><span>Queue last read</span><b>${timeAgo(summary.checkedAt)}</b></div>`;
    let detail;
    if (verdict.key === "open") {
      const parts = [];
      if (summary.openPoints)
        parts.push(
          `${formatCount(summary.openPoints)} ${summary.openPoints === 1 ? "point was" : "points were"} accepted and ${summary.openPoints === 1 ? "is" : "are"} not fully stored.`,
        );
      if (summary.openUnreadable)
        parts.push(
          `${formatCount(summary.openUnreadable)} could not be decoded and cannot be replayed as ${summary.openUnreadable === 1 ? "it is" : "they are"}.`,
        );
      if (Number.isFinite(summary.oldestOpenAt))
        parts.push(
          `The oldest has been waiting ${formatDuration(Date.now() - summary.oldestOpenAt)}.`,
        );
      if (verdict.check !== "fresh")
        parts.push(
          "The queue is not being read right now, so newer ones may be missing from this list.",
        );
      detail = parts.map(escape).join(" ");
    } else if (verdict.key === "unchecked") {
      detail =
        verdict.check === "never"
          ? "Nothing has reported reading it, so an empty list here does not mean there are none. The aggregator indexes dead letters only when <code>PUBSUB_SUBSCRIPTION_DLQ_INDEX</code> names its subscription."
          : `It was last read ${escape(relativeTime(summary.checkedAt))}. Until that resumes, new dead letters will not appear here, and an empty list does not mean there are none.`;
    } else {
      detail = summary.resolved
        ? `Every batch the broker set aside has been recovered: ${formatCount(summary.resolved)} in the retention period, none missing.`
        : "Nothing is waiting in the dead-letter queue for this workspace.";
    }
    set(verdict.tone, toneIcon[verdict.tone], verdict.headline, detail, check);
  }

  function renderStats() {
    const target = $("#deadletter-stats");
    const summary = view.summary;
    if (!summary) {
      target.replaceChildren();
      return;
    }
    const tile = (label, value, note, tone, name) =>
      `<div class="health-tile${tone ? ` tone-${tone}` : ""}"><span class="tile-label">${escape(label)}</span><span class="tile-icon">${icon(name)}</span><strong class="tile-value">${escape(value)}</strong><span class="tile-note">${note}</span></div>`;
    target.innerHTML = [
      tile(
        "Need attention",
        formatCount(summary.open),
        summary.open
          ? `Oldest ${timeAgo(summary.oldestOpenAt)}`
          : "No batch is missing data",
        summary.open ? "critical" : "",
        summary.open ? "critical" : "good",
      ),
      tile(
        "Points not stored",
        formatCount(summary.openPoints),
        "Carried by the batches that need attention",
        summary.openPoints ? "critical" : "",
        "series",
      ),
      tile(
        "Unreadable",
        formatCount(summary.openUnreadable),
        "Could not be decoded; cannot be replayed as they are",
        summary.openUnreadable ? "warning" : "",
        "warning",
      ),
      tile(
        "Recovered",
        formatCount(summary.resolved),
        "Set aside, then stored in full",
        "",
        "good",
      ),
    ].join("");
  }

  function renderRows() {
    const body = $("#deadletter-rows");
    const summary = view.summary;
    $("#deadletter-open-count").textContent = summary
      ? formatCount(summary.open)
      : "0";
    $("#deadletter-resolved-count").textContent = summary
      ? formatCount(summary.resolved)
      : "0";
    $$("[data-dl-state]", section).forEach((button) =>
      button.setAttribute(
        "aria-pressed",
        String(button.dataset.dlState === view.filter),
      ),
    );
    const usable = view.status === "ready" || !!view.summary;
    $("#deadletter-search").disabled = !usable;
    $$("[data-dl-state]", section).forEach(
      (button) => (button.disabled = !usable),
    );

    const rows = view.items.filter(matches);
    $("#deadletter-export").disabled = !rows.length;
    $("#deadletter-more").hidden = !view.nextCursor;

    const empty = (name, tone, title, text) =>
      `<tr><td colspan="6" class="empty-cell"><div class="empty-state tone-${tone}">${icon(name)}<strong>${escape(title)}</strong><p>${escape(text)}</p></div></td></tr>`;
    if (!usable) {
      body.innerHTML =
        view.status === "loading" || view.status === "idle"
          ? empty("clock", "neutral", "Loading dead letters…", "")
          : empty(
              "info",
              "neutral",
              "Nothing to list",
              "Dead letters cannot be listed for this workspace right now.",
            );
      $("#deadletter-summary").textContent = "";
      fitTable($("#deadletter-table"));
      return;
    }
    if (!rows.length) {
      const what =
        view.filter === "open"
          ? ["good", "good", "Nothing needs attention", view.search ? "No dead letter that needs attention matches your filter." : "No batch is missing data. Recovered ones are under “Recovered”."]
          : view.filter === "resolved"
            ? ["info", "neutral", "No recovered dead letters", view.search ? "No recovered dead letter matches your filter." : "Nothing has been set aside and then stored in the retention period."]
            : ["good", "good", "No dead letters", view.search ? "No dead letter matches your filter." : "Nothing has been set aside in the retention period."];
      body.innerHTML = empty(...what);
    } else {
      body.innerHTML = rows
        .map((item) => {
          const status = deadLetterStatus(item);
          const batch = item.batchId
            ? `<span class="id" title="${escape(item.batchId)}">${escape(shortId(item.batchId))}${copyButton(item.batchId, "batch ID")}</span>`
            : '<span class="cell-sub">No batch ID</span>';
          // The row answers a click anywhere; the button in its last cell
          // is what the keyboard and a screen reader reach, and says what it
          // opens.
          const opens = `Open details: ${status.label}, ${item.batchId ? `batch ${shortId(item.batchId)}` : "no batch ID"}, set aside ${relativeTime(item.deadLetteredAt)}`;
          return `<tr class="row-link" data-dead-letter="${item.id}"><td data-label="Status">${statusPill(status)}</td><td data-label="Set aside" class="nowrap">${timeAgo(item.deadLetteredAt)}<span class="cell-sub">${utc(item.deadLetteredAt, { seconds: false })} UTC</span></td><td data-label="Batch">${batch}</td><td data-label="Carried">${carried(item)}</td><td data-label="Stored">${storedMeter(item, status)}</td><td class="open-cell"><button type="button" class="row-open" aria-label="${escape(opens)}">${icon("chevron")}</button></td></tr>`;
        })
        .join("");
    }
    const total =
      view.filter === "open"
        ? summary.open
        : view.filter === "resolved"
          ? summary.resolved
          : summary.open + summary.resolved;
    $("#deadletter-summary").innerHTML =
      `Showing ${formatCount(rows.length)} of ${formatCount(Math.max(total, view.items.length))}${view.search ? " · filtered" : ""} · updated ${timeAgo(view.loadedAt)}`;
    fitTable($("#deadletter-table"));
  }

  function render() {
    renderVerdict();
    renderStats();
    renderRows();
  }

  function fail(error, client) {
    if (client !== getClient() || error.name === "AbortError") return true;
    if (onUnauthorized(error)) return true;
    return false;
  }

  // Loads the first page (or the next one) of the current filter.
  async function load({ more = false, quiet = false } = {}) {
    const client = getClient();
    if (!client) return;
    controller?.abort();
    controller = new AbortController();
    const current = ++sequence,
      signal = controller.signal;
    if (!quiet && !more) {
      view.status = view.summary ? view.status : "loading";
      render();
    }
    try {
      const page = normalizeDeadLetterPage(
        await client.deadLetters(
          {
            state: view.filter,
            cursor: more ? view.nextCursor : "",
            // A refresh keeps as many rows as the reader had loaded.
            limit: more ? PAGE : Math.min(200, Math.max(PAGE, view.items.length)),
          },
          signal,
        ),
      );
      if (current !== sequence || client !== getClient()) return;
      // With nothing needing attention, the first look shows everything
      // instead of an empty tab.
      if (!view.chosen && !more && view.filter === "open" && !page.summary.open) {
        view.filter = "";
        view.chosen = true;
        return load({ quiet: true });
      }
      view.items = more ? [...view.items, ...page.items] : page.items;
      view.nextCursor = page.nextCursor;
      view.summary = page.summary;
      view.status = "ready";
      view.error = "";
      view.loadedAt = Date.now();
      onSummary({ status: "ready", summary: page.summary });
      render();
    } catch (error) {
      if (current !== sequence || fail(error, client)) return;
      if (error.status === 404) {
        view.status = "unavailable";
        view.items = [];
        view.summary = null;
        onSummary({ status: "unavailable" });
      } else {
        view.status = "error";
        view.error =
          error.name === "TimeoutError"
            ? "The query service did not answer in time."
            : error.name === "TypeError"
              ? "The query service could not be reached."
              : error.message;
        if (!view.summary) onSummary({ status: "error" });
        else if (!quiet) toast(`Dead letters could not be refreshed. ${view.error}`);
      }
      render();
    }
  }

  // The count for the navigation badge and the overview, without the rows.
  async function loadSummary() {
    const client = getClient();
    if (!client || view.visible || view.status === "unavailable") return;
    try {
      const page = normalizeDeadLetterPage(
        await client.deadLetters({ limit: 1 }),
      );
      if (client !== getClient()) return;
      view.summary = page.summary;
      onSummary({ status: "ready", summary: page.summary });
    } catch (error) {
      if (fail(error, client)) return;
      if (error.status === 404) {
        view.status = "unavailable";
        onSummary({ status: "unavailable" });
      } else if (!view.summary) onSummary({ status: "error" });
    }
  }

  function schedule() {
    clearInterval(viewTimer);
    clearInterval(summaryTimer);
    viewTimer = setInterval(() => {
      if (view.visible && !document.hidden && !$("#deadletter-dialog").open)
        load({ quiet: true });
    }, VIEW_REFRESH_MS);
    summaryTimer = setInterval(() => {
      if (!document.hidden) loadSummary();
    }, SUMMARY_REFRESH_MS);
  }

  // --- Detail ---------------------------------------------------------------

  function timeline(item, status) {
    const steps = [];
    if (item.receivedAt !== null)
      steps.push([
        "done",
        "Accepted by the ingest API",
        `${utc(item.receivedAt)} UTC`,
      ]);
    if (item.publishedAt !== null)
      steps.push([
        "done",
        "Published to the broker",
        `${utc(item.publishedAt)} UTC`,
      ]);
    const waited =
      item.publishedAt !== null && item.deadLetteredAt > item.publishedAt
        ? ` · ${formatDuration(item.deadLetteredAt - item.publishedAt)} after it was published`
        : "";
    steps.push([
      "done tone-critical",
      item.deliveryAttempts
        ? `Set aside after ${formatCount(item.deliveryAttempts)} delivery attempts`
        : "Set aside by the broker",
      `${utc(item.deadLetteredAt)} UTC${waited}`,
    ]);
    if (item.resolvedAt !== null)
      steps.push([
        "done tone-good",
        "Stored in full",
        `${utc(item.resolvedAt)} UTC`,
      ]);
    else
      steps.push([
        `tone-${status.tone}`,
        status.key === "unreadable" ? "Never stored" : "Not stored yet",
        status.key === "partial"
          ? `${item.windowsCommitted} of ${item.windows} windows are stored`
          : status.key === "unreadable"
            ? "The payload cannot be read"
            : "Waiting for a replay",
      ]);
    return `<ol class="timeline">${steps.map(([cls, title, text]) => `<li class="${cls}"><div><strong>${escape(title)}</strong><span>${escape(text)}</span></div></li>`).join("")}</ol>`;
  }

  function advice(item, status) {
    const runbook = `<a href="${RUNBOOK}">How a replay is done</a>`;
    if (status.key === "recovered") {
      const early =
        item.resolvedAt !== null &&
        item.resolvedAt - item.deadLetteredAt < 60000;
      return [
        "Nothing is missing",
        early
          ? "Every window this batch feeds was already stored when the broker set the message aside. An acknowledgement was lost, not data. No action is needed."
          : "Every window this batch feeds is stored. It was replayed, or a later delivery succeeded. No action is needed.",
      ];
    }
    if (status.key === "unreadable")
      return [
        "This message could not be decoded",
        `It was rejected on every delivery, and replaying it unchanged would fail the same way. The decoder said: <code>${escape(item.detail || "no detail")}</code>. Find what published it; the start of the payload is shown below.`,
      ];
    if (status.key === "partial")
      return [
        "Part of this batch is stored",
        `${item.windowsCommitted} of ${item.windows} windows were stored before delivery gave out. An operator can replay it once the cause is fixed: only the missing windows are added, and nothing is counted twice. ${runbook}`,
      ];
    return [
      "Accepted, but not stored",
      `The payload is valid. Storage or the aggregator was failing each time the broker tried to deliver it. An operator can replay it from the dead-letter queue once the cause is fixed, and this entry turns to Recovered by itself when the data is stored. ${runbook}`,
    ];
  }

  function renderDetail(item) {
    const status = deadLetterStatus(item);
    $("#deadletter-pill").innerHTML = statusPill(status);
    $("#deadletter-heading").textContent = item.batchId
      ? `Batch ${shortId(item.batchId)}`
      : "Unreadable message";
    const [title, text] = advice(item, status);
    const fact = (label, value) =>
      `<div><dt>${escape(label)}</dt><dd>${value}</dd></div>`;
    const idFact = (label, value, what) =>
      value
        ? fact(
            label,
            `<span class="id">${escape(value)}${copyButton(value, what)}</span>`,
          )
        : "";
    const span =
      item.firstPointAt !== null && item.lastPointAt !== null
        ? fact(
            "Point timestamps",
            item.firstPointAt === item.lastPointAt
              ? timeExact(item.firstPointAt)
              : `${utc(item.firstPointAt)} to ${utc(item.lastPointAt)} UTC`,
          )
        : "";

    const sections = [
      `<div class="callout tone-${status.tone}">${icon(statusIcon[status.key])}<strong>${escape(title)}</strong><p>${text}</p></div>`,
      `<section class="sheet-section"><h3>What happened</h3>${timeline(item, status)}</section>`,
      `<section class="sheet-section"><h3>Details</h3><dl class="facts">${idFact("Batch ID", item.batchId, "batch ID")}${idFact("Request ID", item.requestId, "request ID")}${idFact("Dead-letter ID", item.id, "dead-letter ID")}${fact("Points", `${formatCount(item.points)}${item.reason === "invalid_envelope" && item.points ? " (declared by the publisher)" : ""}`)}${fact("Payload size", formatBytes(item.payloadBytes))}${fact("Delivery attempts", item.deliveryAttempts ? formatCount(item.deliveryAttempts) : "Not reported by the broker")}${span}</dl></section>`,
    ];

    if (item.windowList.length) {
      const shown = item.windowList.slice(0, 48);
      sections.push(
        `<section class="sheet-section"><h3>Windows this batch feeds</h3><ul class="window-list">${shown
          .map(
            (window) =>
              `<li class="tone-${window.committed ? "good" : "critical"}">${icon(window.committed ? "good" : "critical")}<span>${utc(window.start)} · ${window.committed ? "stored" : "missing"}</span></li>`,
          )
          .join(
            "",
          )}</ul>${item.windowList.length > shown.length ? `<p class="sheet-note">${formatCount(item.windowList.length - shown.length)} more windows are not shown.</p>` : ""}<p class="sheet-note">Times are window starts in UTC. ${explore ? '<button class="add-filter" id="deadletter-explore">Chart this metric around that time</button>' : ""}</p></section>`,
      );
    }

    if (item.metrics.length) {
      const max = Math.max(...item.metrics.map((metric) => metric.points), 1);
      sections.push(
        `<section class="sheet-section"><h3>Metrics in this batch</h3><ul class="bar-list">${item.metrics
          .map(
            (metric) =>
              `<li><span class="metric-name">${escape(metric.metric)} ${metric.kind ? `<span class="kind-badge">${escape(metric.kind)}</span>` : ""}</span><b>${formatCount(metric.points)} ${metric.points === 1 ? "point" : "points"}</b><span class="bar" aria-hidden="true"><i style="width:${Math.max(2, (metric.points / max) * 100).toFixed(1)}%"></i></span></li>`,
          )
          .join(
            "",
          )}</ul>${item.metricsTruncated ? '<p class="sheet-note">The batch carries more metrics than the 20 listed here.</p>' : ""}</section>`,
      );
    }

    if (item.sample.length)
      sections.push(
        `<section class="sheet-section"><h3>Sample of its points</h3><div class="sheet-table" tabindex="0" role="region" aria-label="Sampled points"><table class="data-table" id="deadletter-sample"><thead><tr><th scope="col">Time (UTC)</th><th scope="col">Metric</th><th scope="col" class="num">Value</th><th scope="col">Labels</th></tr></thead><tbody>${item.sample
          .map(
            (point) =>
              `<tr><td class="mono" data-label="Time (UTC)">${point.timestamp === null ? "—" : utc(point.timestamp).slice(11)}</td><td data-label="Metric"><span class="metric-name">${escape(point.metric)}</span></td><td class="num" data-label="Value">${formatExact(point.value, 4)}</td><td data-label="Labels">${
                Object.entries(point.labels)
                  .map(
                    ([key, value]) =>
                      `<span class="label-tag" title="${escape(`${key}=${value}`)}">${escape(key)}=${escape(value)}</span>`,
                  )
                  .join("") || '<span class="cell-sub">None</span>'
              }</td></tr>`,
          )
          .join(
            "",
          )}</tbody></table></div><p class="sheet-note">Showing the first ${formatCount(item.sample.length)} of ${formatCount(item.points)} points. The full payload stays in the broker, where a replay is made from.</p></section>`,
      );

    if (item.rawPreview)
      sections.push(
        `<section class="sheet-section"><h3>Start of the payload</h3><pre class="raw-preview" tabindex="0">${escape(item.rawPreview)}</pre><p class="sheet-note">${item.rawTruncated ? `The first ${formatBytes(new TextEncoder().encode(item.rawPreview).length)} of ${formatBytes(item.payloadBytes)}.` : "The whole payload."} Bytes that are not text are shown as �.</p></section>`,
      );

    sections.push(
      '<p class="sheet-note">This describes the message; it cannot replay or delete it. The entry disappears when the broker’s retention period ends.</p>',
    );
    const detail = $("#deadletter-detail");
    detail.innerHTML = sections.join("");
    detail.scrollTop = 0;
    fitTable($("#deadletter-sample"));
    $("#deadletter-explore")?.addEventListener("click", () => {
      const missing =
        item.windowList.find((window) => !window.committed) ||
        item.windowList[0];
      $("#deadletter-dialog").close();
      explore(item.metrics[0]?.metric, missing.start);
    });
  }

  async function openDetail(id) {
    const client = getClient();
    if (!client) return;
    const known = view.items.find((item) => item.id === id);
    detailController?.abort();
    detailController = new AbortController();
    const signal = detailController.signal;
    // What the list already knows is shown at once; the rest follows.
    if (known) {
      const status = deadLetterStatus(known);
      $("#deadletter-pill").innerHTML = statusPill(status);
      $("#deadletter-heading").textContent = known.batchId
        ? `Batch ${shortId(known.batchId)}`
        : "Unreadable message";
    }
    $("#deadletter-detail").innerHTML =
      '<p class="sheet-note" role="status">Loading the details…</p>';
    openDialog("#deadletter-dialog");
    try {
      const detail = normalizeDeadLetterDetail(
        await client.deadLetter(id, signal),
      );
      if (signal.aborted || client !== getClient()) return;
      renderDetail(detail);
    } catch (error) {
      if (signal.aborted || fail(error, client)) {
        if (client !== getClient()) $("#deadletter-dialog").close();
        return;
      }
      $("#deadletter-detail").innerHTML =
        `<div class="callout tone-warning">${icon("warning")}<strong>${error.status === 404 ? "This dead letter is no longer listed" : "The details could not be loaded"}</strong><p>${escape(error.status === 404 ? "It has passed the retention period, or it was never in this workspace." : error.message)}</p></div>`;
    }
  }

  // --- Events ---------------------------------------------------------------

  $$("[data-dl-state]", section).forEach((button) =>
    button.addEventListener("click", () => {
      view.filter = button.dataset.dlState;
      view.chosen = true;
      view.items = [];
      view.nextCursor = "";
      renderRows();
      load();
    }),
  );
  $("#deadletter-search").addEventListener("input", (event) => {
    view.search = event.target.value;
    renderRows();
  });
  $("#deadletter-more").addEventListener("click", () => load({ more: true }));
  $("#deadletter-export").addEventListener("click", () => {
    const rows = view.items.filter(matches);
    if (!rows.length) return;
    download(
      `fluxgate-dead-letters-${new Date().toISOString().slice(0, 10)}.csv`,
      deadLettersCSV(rows),
    );
    toast(
      `Exported ${formatCount(rows.length)} dead ${rows.length === 1 ? "letter" : "letters"}: descriptions only, not payloads.`,
    );
  });
  $("#deadletter-verdict").addEventListener("click", (event) => {
    if (event.target.closest("#deadletter-retry")) load();
  });
  const rows = $("#deadletter-rows");
  rows.addEventListener("click", (event) => {
    if (event.target.closest("[data-copy]")) return;
    const row = event.target.closest("[data-dead-letter]");
    if (row) openDetail(row.dataset.deadLetter);
  });
  $("#deadletter-dialog").addEventListener("close", () =>
    detailController?.abort(),
  );

  return {
    // The view became the one on screen.
    show() {
      view.visible = true;
      render();
      load({ quiet: view.status === "ready" });
    },
    hide() {
      view.visible = false;
    },
    // A new workspace: forget everything about the last one.
    reset() {
      controller?.abort();
      detailController?.abort();
      sequence++;
      if ($("#deadletter-dialog").open) $("#deadletter-dialog").close();
      Object.assign(view, {
        status: "idle",
        error: "",
        filter: "open",
        chosen: false,
        search: "",
        items: [],
        nextCursor: "",
        summary: null,
        loadedAt: 0,
      });
      $("#deadletter-search").value = "";
      clearInterval(viewTimer);
      clearInterval(summaryTimer);
      onSummary({ status: getClient() ? "loading" : "idle" });
      render();
    },
    // A workspace is ready: start watching its queue.
    start() {
      schedule();
      if (view.visible) load();
      else loadSummary();
    },
    refresh() {
      return view.visible ? load({ quiet: true }) : loadSummary();
    },
    open: openDetail,
  };
}
