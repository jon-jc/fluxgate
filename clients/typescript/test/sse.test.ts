import assert from "node:assert/strict";
import { test } from "node:test";
import { EventStreamParser, type ServerSentEvent } from "../src/sse.ts";

const encoder = new TextEncoder();

function parseAll(chunks: Uint8Array[]): { events: ServerSentEvent[]; parser: EventStreamParser } {
  const parser = new EventStreamParser();
  const events = chunks.flatMap((chunk) => parser.push(chunk));
  events.push(...parser.end());
  return { events, parser };
}

// Every line ending the standard allows, a BOM, multi-byte characters,
// comments, multi-line data, an id-only frame and a retry field.
const sample = encoder.encode(
  "﻿retry: 4000\r\n\r\n" +
    "id: p0\n\n" +
    ": keep-alive\r" +
    "event: rollup\rid: r1\rdata: {\"metric\":\"café.\u{1F680}\"}\r\r" +
    "data: first\r\ndata:second\r\ndata\r\n\r\n" +
    "event: reset\nid: r2\ndata: {\"reason\":\"stale_cursor\"}\n\n",
);

const expected: ServerSentEvent[] = [
  { type: "rollup", data: "{\"metric\":\"café.\u{1F680}\"}", lastEventId: "r1" },
  { type: "message", data: "first\nsecond\n", lastEventId: "r1" },
  { type: "reset", data: "{\"reason\":\"stale_cursor\"}", lastEventId: "r2" },
];

test("parses every line ending, comments, multi-line data and fields", () => {
  const { events, parser } = parseAll([sample]);
  assert.deepEqual(events, expected);
  assert.equal(parser.retry, 4000);
  assert.equal(parser.lastEventId, "r2");
});

test("gives the same events however the bytes are split", () => {
  // Splits land inside CRLF pairs and inside multi-byte UTF-8 sequences.
  for (let cut = 1; cut < sample.length; cut++) {
    const { events } = parseAll([sample.subarray(0, cut), sample.subarray(cut)]);
    assert.deepEqual(events, expected, `split at byte ${cut}`);
  }
  const { events } = parseAll([...sample].map((byte) => Uint8Array.of(byte)));
  assert.deepEqual(events, expected, "one byte at a time");
});

test("an id-only frame moves the position without dispatching an event", () => {
  const parser = new EventStreamParser();
  assert.deepEqual(parser.push(encoder.encode("retry: 10\n\nid: p7\n\n")), []);
  assert.equal(parser.lastEventId, "p7");
});

test("an id is only taken once its frame is complete", () => {
  const parser = new EventStreamParser();
  parser.push(encoder.encode("id: p1\n\nid: p2\n"));
  assert.equal(parser.lastEventId, "p1");
  parser.push(encoder.encode("\n"));
  assert.equal(parser.lastEventId, "p2");
});

test("ignores ids containing NUL, invalid retry values and unknown fields", () => {
  const { events, parser } = parseAll([encoder.encode("id: ok\nretry: 25\n\nid: bad\0id\nretry: 1.5\nfoo: bar\ndata: x\n\n")]);
  assert.deepEqual(events, [{ type: "message", data: "x", lastEventId: "ok" }]);
  assert.equal(parser.retry, 25);
});

test("discards an event the stream ended before completing", () => {
  const { events } = parseAll([encoder.encode("data: complete\n\ndata: cut off\n")]);
  assert.deepEqual(events, [{ type: "message", data: "complete", lastEventId: "" }]);
});
