# Console

The [hosted console](https://fluxgate-docs.vercel.app/dashboard/) opens on an
explicit synthetic demo and can connect directly to your Fluxgate query API. The
same application is embedded in the query binary at `/dashboard/`. It needs no
Node runtime, extra server, or database of its own.

It answers three questions: what data is there, what does it look like over
time, and was anything accepted that never got stored.

| View | What it shows |
| --- | --- |
| **Overview** | Dead letters, how fresh the newest data is, how many metrics and series exist, and the four metrics reporting most recently |
| **All data** | Every metric the workspace holds, with its kind, series count, first and latest window |
| **Explore** | One metric charted over 15 minutes to a year, with every value behind the line |
| **Live activity** | Changes to the selected metric as they are committed |
| **Dead letters** | Batches that were accepted and could not be stored, why, and whether their data arrived after all |
| **Saved views** | Queries kept in this browser |

A view's address can be shared or bookmarked: `/dashboard/#view=deadletters`
opens the dead-letter view directly.

## Connect your data

For the local Compose stack, open `http://localhost:8082/dashboard/`, choose
**Connect API**, use `http://localhost:8082`, and enter the development key
`fxg_local_local-dev-secret`. Start the stack using [Getting started](getting-started.md).
The page and API share an origin, so no CORS configuration is needed.

For a deployed query service, open its `/dashboard/` route and connect to that
service's HTTPS origin. The console's public shell contains no tenant data;
every read and live stream still requires the tenant's API key.

To use the Vercel-hosted console with your own HTTPS query API, set this on the
query service before deploying it:

```sh
QUERY_ALLOWED_ORIGINS=https://fluxgate-docs.vercel.app
```

For Terraform-managed services, use
`query_allowed_origins = ["https://fluxgate-docs.vercel.app"]` in your reviewed
inputs. Terraform injects the setting into the query service only.

This comma-separated allowlist accepts at most 16 exact origins. Wildcards,
credentials, paths, and non-HTTPS origins on staging/prod are rejected at boot.
CORS is disabled by default. It enables only browser GET requests to the read
API routes, including authenticated SSE and the dead-letter routes. It grants no
tenant access by itself, enables no cookies, and does not expose the ingest
service to browsers. For custom domains, list the actual origin hosting the
console.

The hosted HTTPS page cannot be used to bypass browser restrictions on local
HTTP services. Open the local query service's console for local development.
There is no Vercel proxy forwarding credentials to arbitrary destinations.

## Dead letters

A batch answered with `202` has been accepted, not stored. If every delivery to
the aggregator fails, the broker sets the message aside and stops retrying. The
dead-letter view lists those messages for the connected tenant. It reads
[`GET /v1/dead-letters`](api.md#dead-letters); the mechanism behind it is in
[Architecture](architecture.md#dead-letter-index).

**The verdict comes first**, in one of three states, each with an icon and a
sentence as well as a colour:

| Verdict | Meaning |
| --- | --- |
| *N batches need attention* | Something was accepted and is not fully stored. Says how many points, how many cannot be replayed, and how long the oldest has waited |
| *No dead letters* | Nothing is waiting, **and the pipeline read the queue within the last two minutes** |
| *The dead-letter queue is not being read* | The list is empty, but nothing has read the queue recently or ever. An empty list then means nothing |

The last state exists because "no dead letters" and "nothing is looking" are the
same empty response. The console shows when the queue was last read beside every
verdict, and refuses to call an unread queue clear.

**Each row has a status in words:**

| Status | Meaning | What to do |
| --- | --- | --- |
| Missing | The payload is valid and none of it is stored | An operator [replays](recovery.md#dead-letter-replay) it once the cause is fixed |
| Partly stored | Some windows the batch feeds were stored before delivery gave out | A replay adds only the missing windows |
| Unreadable | The payload could not be decoded; it was rejected on every attempt | Replaying it unchanged fails again. Find what published it |
| Recovered | Every window is stored: it was replayed, or it had been stored before the broker set it aside | Nothing |

A row shows when the message was set aside, its batch ID, the metrics it
carried, and how many of its windows are stored. Selecting one opens its detail:
the sequence of events with times and the number of deliveries the broker
attempted, the identifiers to quote in a report (each with a copy button), every
window it feeds and whether that window is stored, its metrics by number of
points, a sample of its points, and for an unreadable message the start of the
payload as text. From a readable one, *Chart this metric around that time* opens
the explorer on the hour around its first missing window.

The view filters by state, searches loaded rows by batch, request, metric or
reason, loads further pages on request, exports what is listed as CSV, and
refreshes itself every 20 seconds while open. The navigation shows the number
needing attention on every view, and a warning mark when the queue is not being
read.

This view describes messages. It cannot replay or discard one: replay
republishes under an original identity and stays an operator's decision. Entries
expire with the broker's dead-letter retention, seven days by default. A query
service that predates the dead-letter index is detected and reported as such
rather than as an error.

## All data

Every metric the workspace holds, one row per metric and kind: series count,
the first window still retained, the latest window, and the span between them.
Filter by name or kind, sort by any column, and export the list as CSV.
Selecting a row charts that metric. A green mark beside the latest window means
it arrived within the last five minutes.

Where the table is drawn as records, on a phone or in a narrow window, its
headings are not on screen, so a *Sort by* control beside the records offers
the same orders. The table is a table only while every name of ordinary length
and every date fits on one line; narrower than that, records read better than
a table with each of them broken in two.

Catalog discovery is limited to 1,000 metric/kind entries and has no server
pagination; the view says so when the limit is reached.

## Explore a metric

- **Range.** 15 minutes to 24 hours read stored windows as they are. 7 days,
  30 days, 90 days and a year ask the API to merge windows into steps sized to
  the range (`step=auto`, at most 720 points per series), which is how a year
  of history stays within the read budget. The chart says which step it got. A
  custom range of more than a day is merged the same way; custom dates use your
  browser's local timezone, and charts, tooltips, and tables display UTC.
- **Aggregation.** One of ten. Overview cards use sum for counters, last for
  gauges, and p95 for histograms, and report the latest value of the first
  returned series, not a sum or percentile across series. A card reads the
  hour up to its metric's latest window: a metric that stopped reporting is
  shown as it last was, with how long ago that was, rather than as nothing.
- **Label filters** are exact matches combined with AND. Suggestions come from
  the bounded label-discovery API; you can enter an exact value manually.
- **An empty range** says why when it can. If the metric's latest data lies
  outside the range, the chart says when that was and offers the shortest
  range that reaches it. If the range holds data and the label filters exclude
  all of it, it says so and offers to remove them.
- **Chart.** Up to eight series at once. Hover, or focus the chart and use the
  arrow keys, to read every charted series at one instant. A series keeps its
  colour through filters and refreshes for as long as it stays charted. The
  value axis starts at zero when the data sits in its lower half, and keeps the
  data's own range otherwise; the faint fill under a lone series is drawn only
  when the axis starts at zero. Large series are simplified for drawing while
  keeping their extremes.
- **Tables.** *Series* summarises each returned series. *Data points* lists
  every returned value of the chosen aggregation. *Every statistic* reads the
  remaining aggregations, one query at a time, and shows count, sum, average,
  minimum, maximum, last value and, for histograms, four percentiles for every
  window side by side. Tables write numbers out in full; cards and axes
  abbreviate.
- **Find a metric** searches the discovered catalog with Ctrl/Cmd K.
- **Saved views** store query settings in this browser, including label
  filters, but never results or credentials. Demo and connected-API views are
  distinguished. A copied query link includes filters in its URL fragment, but
  no API origin or key. Only share filters that are appropriate for the
  recipient.
- **Export CSV** follows the table on screen: every returned point of the
  chosen aggregation, or every statistic of every window. It is not restricted
  to the chart selection or table page, and includes the API truncation flag.
  Spreadsheet formula prefixes in text cells are escaped.

The console does not zero-fill missing observations, add percentiles together,
infer raw-event rates, or reinterpret rollup totals as immutable final windows.
It displays server truncation and percentile warnings. Narrow a truncated query
before using it as a complete result. See [query semantics](api.md#querying-rollups).

## Live activity

Live mode opens one authenticated SSE connection for the selected metric.
The feed retains at most 50 recent events. Events contain replacement totals,
not deltas, and may include late corrections. They do not contain histogram
buckets, so the console re-queries REST instead of fabricating live percentiles.
Refreshes are coalesced to at most one query every five seconds.

Reconnects within a live session resume from the last event received, by
sending its id as `Last-Event-ID`, so a dropped connection, a deploy, or the
30-minute connection limit loses no updates and needs no refetch. The console
refetches through REST when it starts a fresh stream, has no position yet, or
receives a `reset` event. Idle connections time out and retry with backoff;
server retry advice is honored. Hidden browser tabs release their
stream and reconcile when visible again. Live events describe single stored
windows, so live mode is available on rolling ranges of 24 hours or less;
choosing a longer or custom range turns it off. A live refresh does not re-read
the *Every statistic* table; it marks it as older than the chart instead. Busy
query responses pause automatic refresh so the console does not amplify
overload.

## Reading and accessibility

The interface is built to be read: a 15-pixel base size, text at 4.5:1 contrast
or better in both themes, and state shown with an icon and a word, never colour
alone. The theme follows the system setting until you choose one with the
toggle. Times are relative ("14 min ago") with the exact UTC instant beside or
behind them.

Every view is keyboard-operable. A table row that opens something answers a
click anywhere on it and carries a button that says what it opens ("Open
details: Missing, batch 9f2c1a4b…8146, set aside 14 min ago"). The chart takes
focus, reads one instant per arrow key, and announces what it reads.

Navigation takes three forms. In a window at least 1260 pixels wide it is a
rail at the side. Below that it is a line under the header, and the rail's
width goes to the content, so a tablet on its side or a small laptop reads
tables rather than records. On a phone it is a bar along the bottom of the
screen, under the thumb. In all three every view is on screen by name, none
behind a scroll, and the count of dead letters needing attention is in sight.
Where there is room for only the first word of a label ("Live", "Saved"), the
whole label is still what a screen reader reads.

Nothing depends on the width of the screen being the one it was designed at. A
table that does not fit the room it has, on a phone, in a narrow window, at a
high zoom or in a wide system font, is drawn as a list of records whose values
name themselves, and as a table again when the room returns. The test is
whether the table overflows, measured in the browser, not how wide the window
is: the same table needs a fifth more room in DejaVu Sans than in Segoe UI. A
long metric name is cut short in its column, and shown whole in its tooltip and
in the detail, instead of widening the table. On a card too narrow for both its
name and its kind, the kind gives way and the name stays whole. Only the table
of every statistic, a dozen columns meant to be compared down their length,
scrolls sideways, and its first column stays in view while it does. That column
says what a row is, a window and a series: side by side where there is room,
the series under the window on a phone.

Chart colours are a fixed, ordered palette of eight, checked for separation
under protanopia and deuteranopia as well as normal vision, on both the light
and the dark surface. A ninth series is never given a generated colour: it
waits for a free slot. Three of the light-theme colours fall below 3:1 against
white, which is why a legend and a table always accompany the chart.

## Credentials and browser storage

API keys remain in JavaScript memory only. They are never written to localStorage,
sessionStorage, URL parameters, saved views, or exported files. Closing the
connection form clears its password field. Disconnecting or leaving the page
clears the in-memory key. A rejected key stops live activity and clears the
displayed result, on every view. Requests omit cookies, reject redirects, and
send keys only to the origin explicitly selected in the connection form.

Saved query settings and the colour theme persist locally. Anyone with access to
that browser profile can read saved metric names and filters. The console does
not add a user-management system or read-only key scopes: Fluxgate's existing
tenant key can both read and ingest through the corresponding service APIs.

Everything the API returns is treated as untrusted before it is drawn. Metric
names, label values, batch IDs, decoder messages and payload previews are
escaped, responses are checked for shape and bounded in size, and a dead-letter
ID is checked against the form the API issues before it becomes part of a
request path.

## Development and checks

Console assets live in `internal/dashboard/web/`: `index.html`,
`dashboard.css`, `theme.js` (applies a saved theme before first paint), and the
modules `app.js`, `core.js` (logic with no DOM, testable in Node), `ui.js`,
`deadletters.js` and `demo.js`. Go embeds those files; the documentation build
copies the same files into `/dashboard/` on Vercel. Changes therefore reach both
distributions without maintaining separate implementations. The Docker context
explicitly allows these application assets, and a test fails if the page loads a
file the server does not embed.

```sh
npm --prefix site test            # unit tests for core.js, then the docs build
npm --prefix site run test:browser
WIDE_FONT=1 npm --prefix site run test:browser   # every test, in a wide font
```

Browser checks cover the demo and a deterministic authenticated API fixture:
filters, failed credentials, stale request cancellation, live updates and
resume, saved views, exports, long ranges, the statistics table, every
dead-letter state including an unread queue, a service without the route, a
malformed answer, hostile content rendered as text, keyboard use, both themes,
and WCAG 2.1 AA audits of every view and dialog. Real GCP deployment and
workload qualification remain separate release gates.

Layout is checked rather than looked at. Every view and the detail sheet are
measured at seven widths from a 360-pixel phone to a 1600-pixel desktop, in the
font the tests happen to run in and again in one a fifth wider: the page must
not scroll sideways, no table may be wider than its panel, and nothing may be
cut off by, or drawn outside, the box that holds it. The navigation is checked
at ten widths, on both sides of each point where it changes form: all six views
on screen by their full names, none behind a scroll, the dead-letter count
visible, and on a phone the foot of the page and any message clear of the bar.
The second font is there because system fonts differ. A layout verified on Windows or macOS alone can be
broken on Linux, where the same words are wider; `WIDE_FONT=1` runs the whole
suite that way on any machine.

To see real dead letters locally, follow
[Producing a dead letter locally](development.md#producing-a-dead-letter-locally).
