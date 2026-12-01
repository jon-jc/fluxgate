import assert from "node:assert/strict";
import { test } from "node:test";
import { backoffDelay, parseRetryAfter, retryPolicy, sleep } from "../src/retry.ts";

test("Retry-After is read as seconds or as an HTTP date", () => {
  const now = Date.parse("2026-12-01T12:00:00Z");
  assert.equal(parseRetryAfter("5", now), 5000);
  assert.equal(parseRetryAfter(" 0 ", now), 0);
  assert.equal(parseRetryAfter("Tue, 01 Dec 2026 12:00:30 GMT", now), 30_000);
  assert.equal(parseRetryAfter("Tue, 01 Dec 2026 11:00:00 GMT", now), 0, "a date in the past means now");
  assert.equal(parseRetryAfter(null, now), undefined);
  assert.equal(parseRetryAfter("-1", now), undefined);
  assert.equal(parseRetryAfter("soon", now), undefined);
});

test("backoff is fully jittered below a doubling, capped ceiling", () => {
  const policy = retryPolicy({ baseDelayMs: 100, maxDelayMs: 1000 });
  assert.equal(backoffDelay(0, policy, () => 0), 0);
  assert.equal(backoffDelay(0, policy, () => 0.999), 99);
  assert.equal(backoffDelay(2, policy, () => 0.999), 399);
  assert.equal(backoffDelay(10, policy, () => 0.999), 999, "capped at maxDelayMs");
});

test("retry options are validated", () => {
  assert.throws(() => retryPolicy({ maxAttempts: 0 }), RangeError);
  assert.throws(() => retryPolicy({ baseDelayMs: 500, maxDelayMs: 100 }), RangeError);
});

test("sleep stops as soon as its signal aborts", async () => {
  const controller = new AbortController();
  const started = Date.now();
  setTimeout(() => controller.abort(new Error("stop")), 10);
  await assert.rejects(sleep(60_000, controller.signal), /stop/);
  assert.ok(Date.now() - started < 5000);
});
