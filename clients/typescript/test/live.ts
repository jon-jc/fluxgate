// Runs the client against real services: set FLUXGATE_API_KEY, and
// FLUXGATE_INGEST_URL / FLUXGATE_QUERY_URL unless they are the local defaults.
//
//   FLUXGATE_API_KEY=fxg_local_local-dev-secret npm run test:live
//
// It proves what the unit tests can only assume: that the server replays a
// retried batch instead of counting it twice, refuses a reused key, and lets a
// stream resume across a disconnect without losing a change, that the
// stream's payload matches the StreamRollup schema the types come from, and
// that the dead-letter queue is being read, so an empty list means none.
import assert from "node:assert/strict";
import { test } from "node:test";
import { ConflictError, FluxgateClient, type LiveStream, type StreamEvent, type StreamRollup } from "../src/index.ts";

const apiKey = process.env.FLUXGATE_API_KEY;

// The keys of StreamRollup, checked against the schema in both directions at
// compile time, and against the server's payload at run time.
const rollupKeys = ["kind", "metric", "labels", "window_start", "window_end", "count", "sum", "min", "max", "last"] as const satisfies readonly (keyof StreamRollup)[];
type Unlisted = Exclude<keyof StreamRollup, (typeof rollupKeys)[number]>;
const everyKeyListed: [Unlisted] extends [never] ? true : Unlisted = true;

test("the client against running services", { skip: apiKey ? false : "set FLUXGATE_API_KEY to run", timeout: 120_000 }, async (t) => {
  assert.equal(everyKeyListed, true);
  // The test's signal aborts when it times out, ending every stream and wait,
  // so a failure ends the process instead of leaving a stream reconnecting.
  const deadline = t.signal;
  const within = (controller: AbortController) => AbortSignal.any([controller.signal, deadline]);
  const client = new FluxgateClient({
    apiKey: apiKey!,
    ingestUrl: process.env.FLUXGATE_INGEST_URL ?? "http://localhost:8080",
    queryUrl: process.env.FLUXGATE_QUERY_URL ?? "http://localhost:8082",
  });
  const metric = `client.live.${Date.now().toString(36)}`;
  const run = crypto.randomUUID();
  const labels = { run };

  // Totals per window, replaced by each event: events are not deltas.
  const windows = new Map<string, number>();
  const total = () => [...windows.values()].reduce((a, b) => a + b, 0);
  const track = (event: StreamEvent) => {
    if (event.type !== "rollup" || event.data.labels.run !== run) return;
    assert.deepEqual(Object.keys(event.data).sort(), [...rollupKeys].sort(), "stream payload matches the StreamRollup schema");
    windows.set(event.data.window_start, event.data.sum);
  };
  const watch = (stream: LiveStream, until: () => boolean) =>
    (async () => {
      for await (const event of stream) {
        track(event);
        if (until()) return;
      }
    })();

  assert.match((await client.version("ingest")).version ?? "", /./);
  assert.match((await client.version("query")).version ?? "", /./);

  // Open the stream first, so the first batch cannot commit before it is watched.
  const first = new AbortController();
  let opened!: () => void;
  const open = new Promise<void>((resolve) => (opened = resolve));
  const stream = client.stream({ metric, signal: within(first), onOpen: () => opened() });
  const sawFirst = watch(stream, () => total() === 6);
  await open;

  const pending = client.prepare([1, 2, 3].map((value) => ({ metric, kind: "gauge" as const, value, labels })));
  const sent = await client.send(pending);
  assert.equal(sent.accepted, 3);
  assert.equal(sent.replayed, false);

  // A retry of the same batch replays its outcome instead of counting it again.
  const retried = await client.send(pending);
  assert.equal(retried.replayed, true);
  assert.equal(retried.batch_id, sent.batch_id);

  // The same key for different bytes is refused, not silently accepted.
  await assert.rejects(client.send({ ...pending, body: pending.body.replace('"value":3', '"value":4') }), ConflictError);

  await sawFirst;
  const position = stream.lastEventId;
  first.abort();
  assert.ok(position, "the stream reports a position to resume from");
  assert.equal(total(), 6, "the replayed retry was not counted");

  // Change the data while disconnected, and wait until it is committed: a new
  // stream would start after it, so only a resumed one can deliver it.
  await client.ingest([{ metric, kind: "gauge", value: 4, labels }]);
  for (;;) {
    const result = await client.query({ metric, agg: "sum", from: "-1h", labels });
    if (result.series.flatMap((s) => s.points).reduce((sum, p) => sum + p.v, 0) === 10) break;
    await new Promise((resolve) => setTimeout(resolve, 500));
    deadline.throwIfAborted();
  }
  const second = new AbortController();
  await watch(client.stream({ metric, lastEventId: position, signal: within(second) }), () => total() === 10);
  second.abort();
  assert.equal(total(), 10, "the change made while disconnected arrived on resume");

  const stepped = await client.query({ metric, agg: "sum", from: "-1h", step: "1h", labels });
  assert.equal(stepped.step, "1h");
  assert.equal(stepped.series.flatMap((s) => s.points).reduce((sum, p) => sum + p.v, 0), 10);
  assert.ok((await client.metrics()).some((m) => m.metric === metric));
  assert.deepEqual(await client.labelKeys(metric), ["run"]);
  assert.deepEqual(await client.labelValues(metric, "run"), [run]);

  // Everything above was accepted and stored, so none of it may be listed as
  // undeliverable -- and that only means something if the queue is being read.
  // A freshly started aggregator takes some seconds to say that it is.
  for (;;) {
    const page = await client.deadLetters({ state: "open", limit: 200 });
    assert.deepEqual(page.dead_letters.filter((d) => d.batch_id === sent.batch_id), [], "a stored batch is listed as a dead letter");
    for (const key of ["open", "resolved", "open_unreadable", "open_points"] as const) {
      assert.equal(typeof page.summary[key], "number", `summary.${key}`);
    }
    if (page.summary.checked_at && Date.now() - Date.parse(page.summary.checked_at) < 60_000) break;
    await new Promise((resolve) => setTimeout(resolve, 1000));
    deadline.throwIfAborted();
  }
  assert.equal(await client.deadLetter("0".repeat(32)), undefined);
});
