# Fluxgate TypeScript client

A typed client for the [Fluxgate API](../../docs/api.md), for Node 24+ and
browsers, with no runtime dependencies. It implements the parts of the protocol
that are easy to get subtly wrong:

- **Ingest retries that cannot double-count.** A batch is serialized once and
  keeps its `Idempotency-Key` and exact bytes across every retry, because the
  server fingerprints the bytes. Timeouts, dropped connections and 5xx responses
  are retried with jittered backoff or the server's `Retry-After`. When no
  attempt gets a definite answer, the batch's identity is handed back so it can
  be resolved later instead of being resent under a new key.
- **Live streams that resume.** Server-sent events are parsed to the WHATWG
  rules, and every reconnect sends the last position as `Last-Event-ID`. That
  includes positions the server sends without an event, so a dropped
  connection loses nothing. `reset` events say when a position could not be
  honoured.
- **Types from the contract.** [`src/schema.ts`](src/schema.ts) is generated
  from [`api/openapi.yaml`](../../api/openapi.yaml), and CI fails if the two
  differ. A test against running services checks that the stream's payload
  matches its schema.

## Use

```ts
import { FluxgateClient, UnresolvedIngestError } from "@fluxgate/client";

const client = new FluxgateClient({
  apiKey: process.env.FLUXGATE_API_KEY!,
  ingestUrl: "https://ingest.example.com",
  queryUrl: "https://query.example.com",
});

// Write. A 202 can still reject individual points: check `rejected`.
const result = await client.ingest([
  { metric: "checkout.latency_ms", kind: "histogram", value: 12.5, labels: { region: "us" } },
]);
if (result.rejected > 0) console.warn(result.errors);

// Read: p99 over thirty days, at whatever step keeps the series under 720 points.
const latency = await client.query({
  metric: "checkout.latency_ms", agg: "p99", from: "-720h", step: "auto", labels: { region: "us" },
});

// Check. A 202 means accepted, not stored: batches the pipeline could not
// deliver are listed here, with why and whether their data arrived after all.
const { dead_letters, summary } = await client.deadLetters({ state: "open" });
if (summary.open > 0) console.error(`${summary.open} batches are missing data`, dead_letters);

// Watch. Save `stream.lastEventId` to resume after a restart.
const stream = client.stream({ metric: "checkout.latency_ms" });
for await (const event of stream) {
  if (event.type === "reset") refetch();       // the position could not be honoured
  else render(event.data);                     // current totals for one window, not a delta
}
```

### When the outcome of a write is unknown

`ingest` is `send(prepare(points))`. Producers that must not lose data across a
crash can persist the prepared batch before sending it:

```ts
const pending = client.prepare(points);  // { idempotencyKey, body }
await outbox.save(pending);
try {
  await client.send(pending);
  await outbox.delete(pending);
} catch (err) {
  if (!(err instanceof UnresolvedIngestError)) throw err;
  // Leave it in the outbox: sending the same pending batch later either
  // completes the original publish or replays its outcome. It never counts
  // it twice, as long as the reservation lasts (24 hours by default).
}
```

| Error | Meaning | What to do |
| --- | --- | --- |
| `UnresolvedIngestError` | No attempt produced a definite answer | Resend `err.pending` later; never re-prepare the points under a new key |
| `ConflictError` | The key was already used for different bytes | Investigate; a new key could count an earlier batch twice |
| `BurstExceededError` | 429 without `Retry-After`: the batch exceeds the burst allowance | Split it into smaller batches; nothing was accepted |
| `ProblemError` | Any other refusal | Branch on `code`; quote `requestId` when reporting |

### Dead letters

`deadLetters()` returns one page and the tenant-wide `summary`;
`allDeadLetters()` iterates every entry across pages; `deadLetter(id)` returns
one in full, with sampled points and the windows it feeds, or `undefined` when
there is none with that ID.

An empty list is good news only while `summary.checked_at` is recent. It is
when the pipeline last confirmed it was reading the dead-letter queue; absent
or old, nothing is looking. See the [API guide](../../docs/api.md#dead-letters).

## Develop

```sh
npm ci
npm run check       # type-check, and fail if src/schema.ts drifts from the contract
npm test            # unit tests against a local HTTP server that misbehaves on purpose
npm run generate    # regenerate src/schema.ts after changing api/openapi.yaml
npm run build       # compile to dist/
FLUXGATE_API_KEY=fxg_local_local-dev-secret npm run test:live   # against `make up`
```

The unit tests drive the real `fetch` against a loopback server that answers
503s, drops sockets, never answers, stops mid-way through a 202 body, ends
streams early, and sends frames with only an `id`. The SSE parser's tests split
every input at every byte boundary, including inside CRLF pairs and multi-byte
characters. CI runs the live test against the services it builds.
