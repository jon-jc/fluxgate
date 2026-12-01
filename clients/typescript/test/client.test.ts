import assert from "node:assert/strict";
import { after, describe, test } from "node:test";
import {
  BurstExceededError,
  ConflictError,
  FluxgateClient,
  ProblemError,
  UnresolvedIngestError,
  type ClientOptions,
  type Point,
  type StreamEvent,
} from "../src/index.ts";
import { accepted, fakeServer, json, problem, type FakeServer, type Handler } from "./server.ts";

const points: Point[] = [
  { metric: "checkout.latency_ms", kind: "histogram", value: 12.5, labels: { region: "us" } },
  { metric: "checkout.requests", kind: "counter", value: 1 },
];

const servers: FakeServer[] = [];
after(() => Promise.all(servers.map((s) => s.close())));

async function setup(handler: Handler, options: Partial<ClientOptions> = {}) {
  const server = await fakeServer(handler);
  servers.push(server);
  const client = new FluxgateClient({
    apiKey: "fxg_test_secret",
    ingestUrl: server.url,
    queryUrl: server.url,
    retry: { maxAttempts: 4, baseDelayMs: 1, maxDelayMs: 5 },
    ...options,
  });
  return { server, client };
}

describe("ingest", () => {
  test("retries unknown outcomes with the same key and the same bytes", async () => {
    const { server, client } = await setup((_req, res, n, raw) => {
      if (n === 0) return problem(res, 503, "service_unavailable", { "Retry-After": "0" });
      if (n === 1) return raw.socket.destroy(); // the connection drops before any answer
      json(res, 202, accepted, { "Idempotency-Replayed": "true", "X-Request-Id": "req-3" });
    });
    const pending = client.prepare(points, "batch-0001");
    const result = await client.send(pending);

    assert.equal(server.requests.length, 3);
    for (const request of server.requests) {
      assert.equal(request.body, pending.body, "every attempt sends the identical bytes");
      assert.equal(request.headers["idempotency-key"], "batch-0001");
      assert.equal(request.headers.authorization, "Bearer fxg_test_secret");
    }
    assert.deepEqual(JSON.parse(pending.body), { points });
    assert.equal(result.replayed, true);
    assert.equal(result.attempts, 3);
    assert.equal(result.requestId, "req-3");
    assert.equal(result.batch_id, "b-1");
  });

  test("a 202 whose body never arrives is retried rather than lost", async () => {
    const { server, client } = await setup((_req, res, n) => {
      if (n === 0) {
        res.writeHead(202, { "Content-Type": "application/json" });
        res.write('{"batch_id":'); // and then nothing: the attempt times out mid-body
        return;
      }
      json(res, 202, accepted, { "Idempotency-Replayed": "true" });
    }, { timeoutMs: 150 });
    const result = await client.ingest(points);
    assert.equal(server.requests.length, 2);
    assert.equal(server.requests[0]?.body, server.requests[1]?.body);
    assert.equal(result.replayed, true);
  });

  test("a request with no answer times out and is retried", async () => {
    const { server, client } = await setup((_req, res, n) => {
      if (n === 0) return; // never answered
      json(res, 202, accepted);
    }, { timeoutMs: 100 });
    const result = await client.ingest(points);
    assert.equal(server.requests.length, 2);
    assert.equal(result.attempts, 2);
  });

  test("exhausted retries hand back the batch's identity, which later resolves it", async () => {
    let healthy = false;
    const { server, client } = await setup((_req, res) => {
      if (!healthy) return problem(res, 503, "service_unavailable");
      json(res, 202, accepted, { "Idempotency-Replayed": "true" });
    });
    const pending = client.prepare(points);
    const error = await client.send(pending).then(
      () => assert.fail("expected an unresolved batch"),
      (err: unknown) => err,
    );
    assert.ok(error instanceof UnresolvedIngestError);
    assert.equal(error.attempts, 4);
    assert.deepEqual(error.pending, pending);
    assert.ok(error.cause instanceof ProblemError);

    healthy = true;
    const result = await client.send(error.pending);
    assert.equal(result.replayed, true);
    assert.equal(new Set(server.requests.map((r) => r.body)).size, 1, "one body across every attempt");
    assert.equal(new Set(server.requests.map((r) => r.headers["idempotency-key"])).size, 1);
  });

  test("a 429 without Retry-After means split the batch, and is not retried", async () => {
    const { server, client } = await setup((_req, res) => problem(res, 429, "rate_limited"));
    await assert.rejects(client.ingest(points), (err: unknown) => err instanceof BurstExceededError && err.code === "rate_limited" && err.requestId === "req-test");
    assert.equal(server.requests.length, 1);
  });

  test("a 429 with Retry-After waits and tries again", async () => {
    const { server, client } = await setup((_req, res, n) => {
      if (n === 0) return problem(res, 429, "rate_limited", { "Retry-After": "0" });
      json(res, 202, accepted, { "X-RateLimit-Limit": "10000", "X-RateLimit-Remaining": "19998", "X-RateLimit-Reset": "1" });
    });
    const result = await client.ingest(points);
    assert.equal(server.requests.length, 2);
    assert.deepEqual(result.rateLimit, { limit: 10000, remaining: 19998, resetSeconds: 1 });
  });

  test("a reused key with different bytes is a conflict, never retried under a new key", async () => {
    const { server, client } = await setup((_req, res) => problem(res, 409, "conflict"));
    await assert.rejects(client.ingest(points, { idempotencyKey: "reused" }), ConflictError);
    assert.equal(server.requests.length, 1);
  });

  test("validation failures surface their field errors without a retry", async () => {
    const errors = [{ field: "points.0.metric", message: "bad name" }];
    const { server, client } = await setup((_req, res) => problem(res, 422, "validation_failed", {}, { errors }));
    await assert.rejects(client.ingest(points), (err: unknown) => err instanceof ProblemError && err.code === "validation_failed" && err.fieldErrors[0]?.field === "points.0.metric");
    assert.equal(server.requests.length, 1);
  });

  test("aborting with a request in flight reports the outcome as unknown", async () => {
    const { client } = await setup(() => undefined);
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 50);
    await assert.rejects(client.ingest(points, { signal: controller.signal }), UnresolvedIngestError);
  });

  test("aborting before sending sends nothing", async () => {
    const { server, client } = await setup((_req, res) => json(res, 202, accepted));
    await assert.rejects(client.ingest(points, { signal: AbortSignal.abort() }), { name: "AbortError" });
    assert.equal(server.requests.length, 0);
  });

  test("batches and keys are checked before anything is sent", async () => {
    const { client } = await setup(() => undefined);
    assert.throws(() => client.prepare([]), RangeError);
    assert.throws(() => client.prepare(Array.from({ length: 1001 }, () => points[0]!)), RangeError);
    assert.throws(() => client.prepare(points, "has space"), RangeError);
    assert.throws(() => client.prepare(points, "x".repeat(256)), RangeError);
  });
});

describe("reads", () => {
  test("query sends label filters with the label. prefix and retries capacity errors", async () => {
    const result = { metric: "checkout.latency_ms", aggregation: "p99", from: "a", to: "b", step: "1h", series: [] };
    const { server, client } = await setup((_req, res, n) => {
      if (n === 0) return problem(res, 503, "service_unavailable", { "Retry-After": "0" });
      json(res, 200, result);
    });
    const got = await client.query({ metric: "checkout.latency_ms", from: "-30d", agg: "p99", step: "auto", labels: { region: "us", agg: "x" } });
    assert.deepEqual(got, result);
    const url = new URL(server.requests[1]?.url ?? "", server.url);
    assert.equal(url.pathname, "/v1/query");
    assert.deepEqual(Object.fromEntries(url.searchParams), {
      metric: "checkout.latency_ms", from: "-30d", agg: "p99", step: "auto", "label.region": "us", "label.agg": "x",
    });
  });

  test("an invalid query is not retried", async () => {
    const { server, client } = await setup((_req, res) => problem(res, 422, "validation_failed"));
    await assert.rejects(client.query({ metric: "m", step: "7s" }), ProblemError);
    assert.equal(server.requests.length, 1);
  });

  test("metrics and labels unwrap their lists", async () => {
    const { client } = await setup((req, res) => {
      const url = new URL(req.url, "http://x");
      if (url.pathname === "/v1/metrics") return json(res, 200, { metrics: [{ metric: "m", kind: "gauge", series_count: 2 }] });
      if (url.searchParams.has("label")) return json(res, 200, { metric: "m", label: "region", values: ["eu", "us"] });
      json(res, 200, { metric: "m", labels: ["region"] });
    });
    assert.deepEqual(await client.metrics(), [{ metric: "m", kind: "gauge", series_count: 2 }]);
    assert.deepEqual(await client.labelKeys("m"), ["region"]);
    assert.deepEqual(await client.labelValues("m", "region"), ["eu", "us"]);
  });
});

describe("dead letters", () => {
  const summary = { open: 1, resolved: 2, open_unreadable: 0, open_points: 200, checked_at: "2026-09-04T01:36:40Z" };
  const letter = (n: number) => ({
    id: n.toString(16).padStart(32, "0"), state: "open", reason: "delivery_exhausted", detail: "d",
    dead_lettered_at: "2026-09-04T01:30:12Z", payload_bytes: 10, points: 200, windows: 2, windows_committed: 0, metrics: [],
  });

  test("a page carries its filters, and omits the ones not given", async () => {
    const { server, client } = await setup((_req, res, n) => {
      if (n === 0) return problem(res, 503, "service_unavailable", { "Retry-After": "0" });
      json(res, 200, { dead_letters: [letter(1)], next_cursor: "c2", summary });
    });
    const page = await client.deadLetters({ state: "open", limit: 25, cursor: "c 1/+" });
    assert.equal(page.dead_letters.length, 1);
    assert.equal(page.next_cursor, "c2");
    assert.equal(page.summary.checked_at, summary.checked_at);
    // A read is safe to repeat, so the capacity error was retried.
    const url = new URL(server.requests[1]?.url ?? "", server.url);
    assert.equal(url.pathname, "/v1/dead-letters");
    assert.deepEqual(Object.fromEntries(url.searchParams), { state: "open", limit: "25", cursor: "c 1/+" });
    assert.equal(server.requests[1]?.headers.authorization, "Bearer fxg_test_secret");

    await client.deadLetters();
    assert.equal(server.requests[2]?.url, "/v1/dead-letters");
  });

  test("iterating follows the cursor to the last page and stops", async () => {
    const { server, client } = await setup((req, res) => {
      const cursor = new URL(req.url, "http://x").searchParams.get("cursor");
      if (cursor === null) return json(res, 200, { dead_letters: [letter(1), letter(2)], next_cursor: "after-2", summary });
      if (cursor === "after-2") return json(res, 200, { dead_letters: [letter(3)], next_cursor: "after-3", summary });
      json(res, 200, { dead_letters: [], summary });
    });
    const ids: string[] = [];
    for await (const d of client.allDeadLetters({ state: "open" })) ids.push(d.id);
    assert.deepEqual(ids, [letter(1).id, letter(2).id, letter(3).id]);
    assert.deepEqual(
      server.requests.map((r) => r.url),
      ["/v1/dead-letters?state=open", "/v1/dead-letters?state=open&cursor=after-2", "/v1/dead-letters?state=open&cursor=after-3"],
    );
  });

  test("one dead letter is read by ID, and a missing one is undefined rather than an error", async () => {
    const detail = { ...letter(7), sample: [], window_list: [{ start: "2026-09-04T01:28:00Z", committed: false }] };
    const { server, client } = await setup((req, res) => {
      if (req.url.endsWith(detail.id)) return json(res, 200, detail);
      problem(res, 404, "not_found");
    });
    assert.deepEqual(await client.deadLetter(detail.id), detail);
    assert.equal(await client.deadLetter(letter(8).id), undefined);
    // The ID is one path segment whatever it contains.
    assert.equal(await client.deadLetter("../v1/query?metric=x"), undefined);
    assert.equal(server.requests[2]?.url, "/v1/dead-letters/..%2Fv1%2Fquery%3Fmetric%3Dx");
    // A 404 is an answer, so it is not retried.
    assert.equal(server.requests.length, 3);
  });

  test("a failure reading one dead letter is still a failure", async () => {
    const { client } = await setup((_req, res) => problem(res, 401, "unauthorized"));
    await assert.rejects(client.deadLetter(letter(1).id), (err: unknown) => err instanceof ProblemError && err.status === 401);
  });
});

describe("stream", () => {
  const rollup = { kind: "gauge", metric: "m", labels: {}, window_start: "2026-12-01T00:00:00Z", window_end: "2026-12-01T00:01:00Z", count: 1, sum: 5, min: 5, max: 5, last: 5 };

  test("reconnects from the last position, including one sent without an event", async () => {
    const { server, client } = await setup((_req, res, n) => {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      if (n === 0) return res.end(`retry: 5\n\nid: p0\n\nevent: rollup\nid: r1\ndata: ${JSON.stringify(rollup)}\n\n`);
      if (n === 1) return res.end("retry: 5\n\nid: p1\n\n: keep-alive\n\n"); // nothing changed
      if (n === 2) {
        res.write(`event: reset\nid: r9\ndata: {"reason":"stale_cursor","revision":9}\n\n`);
        return; // stays open
      }
    });
    const stream = client.stream({ metric: "m", lastEventId: "start" });
    const events: StreamEvent[] = [];
    for await (const event of stream) {
      events.push(event);
      if (events.length === 2) break;
    }
    assert.deepEqual(events, [
      { type: "rollup", id: "r1", data: rollup },
      { type: "reset", id: "r9", data: { reason: "stale_cursor", revision: 9 } },
    ]);
    assert.deepEqual(server.requests.map((r) => r.headers["last-event-id"]), ["start", "r1", "p1"]);
    assert.equal(server.requests[0]?.headers.accept, "text/event-stream");
    assert.equal(new URL(server.requests[0]?.url ?? "", server.url).search, "?metric=m");
    assert.equal(stream.lastEventId, "r9");
  });

  test("waits out capacity errors and gives up on refusals", async () => {
    const { server, client } = await setup((_req, res, n) => {
      if (n === 0) return problem(res, 503, "service_unavailable", { "Retry-After": "0" });
      if (n === 1) return problem(res, 429, "rate_limited", { "Retry-After": "0" });
      problem(res, 400, "bad_request");
    });
    await assert.rejects(async () => {
      for await (const _ of client.stream({ lastEventId: "forged" })) assert.fail("no events expected");
    }, (err: unknown) => err instanceof ProblemError && err.status === 400);
    assert.equal(server.requests.length, 3);
  });

  test("aborting ends the iteration and closes the connection", async () => {
    let closed!: () => void;
    const disconnected = new Promise<void>((resolve) => (closed = resolve));
    const { client } = await setup((_req, res, _n, raw) => {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      res.write("retry: 5\n\nid: p0\n\n");
      raw.socket.on("close", closed);
    });
    const controller = new AbortController();
    const opened = new Promise<void>((resolve) => {
      const iteration = (async () => {
        for await (const _ of client.stream({ signal: controller.signal, onOpen: resolve })) assert.fail("no events expected");
      })();
      void iteration.then(() => undefined);
    });
    await opened;
    controller.abort();
    await disconnected;
  });

  test("a stream can be iterated only once", async () => {
    const { client } = await setup(() => undefined);
    const stream = client.stream();
    stream[Symbol.asyncIterator]();
    assert.throws(() => stream[Symbol.asyncIterator](), /only once/);
  });
});
