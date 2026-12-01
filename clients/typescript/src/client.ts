import {
  BurstExceededError,
  ConflictError,
  FluxgateError,
  ProblemError,
  UnresolvedIngestError,
  type ErrorResponse,
  type PendingIngest,
  type Problem,
} from "./errors.ts";
import { backoffDelay, parseRetryAfter, retryPolicy, sleep, type RetryOptions, type RetryPolicy } from "./retry.ts";
import type { components, operations } from "./schema.ts";
import { EventStreamParser } from "./sse.ts";

type Schemas = components["schemas"];

export type Point = Schemas["Point"];
export type IngestResponse = Schemas["IngestResponse"];
export type QueryResult = Schemas["QueryResult"];
export type QuerySeries = Schemas["QuerySeries"];
export type MetricSummary = Schemas["MetricSummary"];
export type StreamRollup = Schemas["StreamRollup"];
export type StreamReset = Schemas["StreamReset"];
export type VersionInfo = Schemas["VersionInfo"];
export type DeadLetter = Schemas["DeadLetter"];
export type DeadLetterDetail = Schemas["DeadLetterDetail"];
export type DeadLetterPage = Schemas["DeadLetterPage"];
export type DeadLetterSummary = Schemas["DeadLetterSummary"];
/** `state`, `limit` and `cursor` for one page of dead letters. */
export type DeadLetterQuery = NonNullable<operations["listDeadLetters"]["parameters"]["query"]>;
export type Aggregation = NonNullable<operations["queryRollups"]["parameters"]["query"]["agg"]>;

/** Query parameters, with label filters as a map rather than `label.*` keys. */
export type QueryParams = Omit<operations["queryRollups"]["parameters"]["query"], "label.*"> & {
  /** Only series carrying every one of these labels. */
  labels?: Readonly<Record<string, string>>;
};

export interface ClientOptions {
  /** An API key, `fxg_<key id>_<secret>`. */
  apiKey: string;
  /** Base URL of the ingest API. Default `http://localhost:8080`. */
  ingestUrl?: string;
  /** Base URL of the query API. Default `http://localhost:8082`. */
  queryUrl?: string;
  /** Limit for each attempt, in milliseconds. A timed-out write is retried as an unknown outcome. Default 30,000. */
  timeoutMs?: number;
  retry?: RetryOptions;
  /** A fetch implementation, e.g. for instrumentation. Defaults to the global fetch. */
  fetch?: typeof fetch;
}

export interface RateLimit {
  /** Sustained allowance, points per second. */
  readonly limit: number;
  /** Points left in the burst allowance. */
  readonly remaining: number;
  /** Seconds until the burst allowance is full again. */
  readonly resetSeconds: number;
}

export interface IngestResult extends IngestResponse {
  /** True when the server replayed the stored outcome of an earlier attempt instead of publishing again. */
  readonly replayed: boolean;
  readonly attempts: number;
  readonly requestId: string | undefined;
  /** Present unless the response was replayed or the server meters without headers. */
  readonly rateLimit: RateLimit | undefined;
}

export interface CallOptions {
  signal?: AbortSignal;
}

export interface StreamOptions extends CallOptions {
  /** Only this metric's changes. */
  metric?: string;
  /** Resume after this position, e.g. `stream.lastEventId` saved from an earlier stream. */
  lastEventId?: string;
  /** Called each time a connection is established, including reconnects. */
  onOpen?: () => void;
}

export type StreamEvent =
  | { readonly type: "rollup"; readonly id: string; readonly data: StreamRollup }
  | { readonly type: "reset"; readonly id: string; readonly data: StreamReset };

const MAX_POINTS = 1000;
const IDEMPOTENCY_KEY = /^[\x21-\x7e]{1,255}$/;
/** Statuses after which the same request may succeed. */
const RETRYABLE = new Set([500, 502, 503, 504]);
/** Used when a stream ends before the server advertised a reconnection delay. */
const DEFAULT_STREAM_RETRY_MS = 3000;

/** One attempt's outcome: a response with its body read, or a failure with no answer. */
type Attempt<T> = { ok: true; value: T; response: Response } | { ok: false; error: ErrorResponse } | { ok: false; lost: unknown };

export class FluxgateClient {
  readonly #authorization: string;
  readonly #ingestUrl: string;
  readonly #queryUrl: string;
  readonly #timeoutMs: number;
  readonly #retry: RetryPolicy;
  readonly #fetch: typeof fetch;

  constructor(options: ClientOptions) {
    if (!options.apiKey) throw new TypeError("apiKey is required");
    this.#authorization = `Bearer ${options.apiKey}`;
    this.#ingestUrl = trimSlash(options.ingestUrl ?? "http://localhost:8080");
    this.#queryUrl = trimSlash(options.queryUrl ?? "http://localhost:8082");
    this.#timeoutMs = options.timeoutMs ?? 30_000;
    this.#retry = retryPolicy(options.retry);
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  /**
   * Serializes a batch once and fixes its identity. Persist the result before
   * sending it if the process might die mid-retry: after a restart,
   * `send(pending)` resolves the batch without any risk of counting it twice.
   */
  prepare(points: readonly Point[], idempotencyKey: string = crypto.randomUUID()): PendingIngest {
    if (points.length === 0 || points.length > MAX_POINTS) {
      throw new RangeError(`a batch holds 1 to ${MAX_POINTS} points, not ${points.length}`);
    }
    if (!IDEMPOTENCY_KEY.test(idempotencyKey)) {
      throw new RangeError("an idempotency key is 1 to 255 printable ASCII characters without spaces");
    }
    return { idempotencyKey, body: JSON.stringify({ points }) };
  }

  /** Submits a batch under a fresh idempotency key. Shorthand for `send(prepare(points))`. */
  ingest(points: readonly Point[], options?: CallOptions & { idempotencyKey?: string }): Promise<IngestResult> {
    return this.send(this.prepare(points, options?.idempotencyKey), options);
  }

  /**
   * Sends a prepared batch, retrying only with its original key and exact
   * bytes. A 202 can still reject individual points: check `rejected`.
   *
   * Throws `ConflictError` if the key was used for different bytes,
   * `BurstExceededError` if the batch must be split, `ProblemError` for
   * other definite refusals, and `UnresolvedIngestError` if no attempt
   * produced a definite answer.
   */
  async send(pending: PendingIngest, options: CallOptions = {}): Promise<IngestResult> {
    options.signal?.throwIfAborted();
    // Whether some attempt may have been published without our learning so.
    let unresolved = false;
    let last: unknown;
    for (let attempt = 1; attempt <= this.#retry.maxAttempts; attempt++) {
      const outcome = await this.#attempt<IngestResponse>(`${this.#ingestUrl}/v1/ingest`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": pending.idempotencyKey },
        body: pending.body,
      }, options.signal);

      if (outcome.ok) {
        const { value, response } = outcome;
        return {
          ...value,
          replayed: response.headers.get("Idempotency-Replayed") === "true",
          attempts: attempt,
          requestId: response.headers.get("X-Request-Id") ?? undefined,
          rateLimit: rateLimit(response.headers),
        };
      }

      let retryAfterMs: number | undefined;
      if ("lost" in outcome) {
        // The request may have reached the server; its outcome is unknown.
        if (options.signal?.aborted) throw new UnresolvedIngestError(pending, attempt, outcome.lost);
        unresolved = true;
        last = outcome.lost;
      } else {
        const { error } = outcome;
        if (error.status === 409) throw new ConflictError(error);
        if (error.status === 429) {
          // Refused before any reservation: definite, and retryable only after a wait.
          if (error.retryAfterMs === undefined) throw new BurstExceededError(error);
        } else if (RETRYABLE.has(error.status)) {
          unresolved = true; // the batch may have been published before the failure
        } else {
          throw new ProblemError(error);
        }
        last = new ProblemError(error);
        retryAfterMs = error.retryAfterMs;
      }

      if (attempt === this.#retry.maxAttempts) break;
      try {
        await sleep(retryAfterMs ?? backoffDelay(attempt - 1, this.#retry), options.signal);
      } catch (err) {
        if (unresolved) throw new UnresolvedIngestError(pending, attempt, err);
        throw err;
      }
    }
    if (unresolved) throw new UnresolvedIngestError(pending, this.#retry.maxAttempts, last);
    throw last;
  }

  /** Reads a metric as time series. */
  query(params: QueryParams, options?: CallOptions): Promise<QueryResult> {
    const search = new URLSearchParams();
    for (const [key, value] of Object.entries(params)) {
      if (key === "labels" || value === undefined) continue;
      search.set(key, String(value));
    }
    for (const [key, value] of Object.entries(params.labels ?? {})) search.set(`label.${key}`, value);
    return this.#read<QueryResult>(`${this.#queryUrl}/v1/query?${search}`, options);
  }

  /** Lists the tenant's metrics with their time ranges. */
  async metrics(options?: CallOptions & { limit?: number }): Promise<MetricSummary[]> {
    const search = options?.limit === undefined ? "" : `?limit=${options.limit}`;
    const body = await this.#read<{ metrics?: MetricSummary[] }>(`${this.#queryUrl}/v1/metrics${search}`, options);
    return body.metrics ?? [];
  }

  /** Lists a metric's label keys. */
  async labelKeys(metric: string, options?: CallOptions): Promise<string[]> {
    const body = await this.#read<{ labels?: string[] }>(`${this.#queryUrl}/v1/labels?${new URLSearchParams({ metric })}`, options);
    return body.labels ?? [];
  }

  /** Lists the values one label takes on a metric. */
  async labelValues(metric: string, label: string, options?: CallOptions): Promise<string[]> {
    const body = await this.#read<{ values?: string[] }>(`${this.#queryUrl}/v1/labels?${new URLSearchParams({ metric, label })}`, options);
    return body.values ?? [];
  }

  /**
   * One page of the batches the pipeline could not deliver, newest first, with
   * a summary of all of them. A 202 from `ingest` means accepted, not stored:
   * this is where a batch that was accepted and never stored shows up.
   *
   * An empty list means there are none only while `summary.checked_at` is
   * recent. When it is absent or old, nothing is reading the dead-letter queue.
   */
  deadLetters(params: DeadLetterQuery = {}, options?: CallOptions): Promise<DeadLetterPage> {
    const search = new URLSearchParams();
    for (const [key, value] of Object.entries(params)) {
      if (value !== undefined) search.set(key, String(value));
    }
    return this.#read<DeadLetterPage>(`${this.#queryUrl}/v1/dead-letters${search.size ? `?${search}` : ""}`, options);
  }

  /** Every dead letter matching `state`, newest first, following the cursor from page to page. */
  async *allDeadLetters(params: Omit<DeadLetterQuery, "cursor"> = {}, options?: CallOptions): AsyncGenerator<DeadLetter, void, undefined> {
    let cursor: string | undefined;
    do {
      const page = await this.deadLetters(cursor === undefined ? params : { ...params, cursor }, options);
      yield* page.dead_letters;
      cursor = page.next_cursor;
    } while (cursor);
  }

  /**
   * One dead letter in full: sampled points, every window it feeds and whether
   * each is stored, and the start of a payload that could not be decoded.
   * Resolves to `undefined` when this tenant has no dead letter with that ID,
   * which is also the answer for one that expired or belongs to someone else.
   */
  async deadLetter(id: string, options?: CallOptions): Promise<DeadLetterDetail | undefined> {
    try {
      return await this.#read<DeadLetterDetail>(`${this.#queryUrl}/v1/dead-letters/${encodeURIComponent(id)}`, options);
    } catch (err) {
      if (err instanceof ProblemError && err.status === 404) return undefined;
      throw err;
    }
  }

  /** Build metadata of the ingest or query service. */
  version(service: "ingest" | "query" = "query", options?: CallOptions): Promise<VersionInfo> {
    return this.#read<VersionInfo>(`${service === "ingest" ? this.#ingestUrl : this.#queryUrl}/v1/version`, options);
  }

  /**
   * Tails committed changes as they happen. The iterator reconnects by itself,
   * resuming from the last position it saw, so a dropped connection loses
   * nothing. Save `lastEventId` to resume across restarts too.
   */
  stream(options: StreamOptions = {}): LiveStream {
    return new LiveStream(options, this.#retry, (lastEventId, signal) => {
      const search = options.metric === undefined ? "" : `?${new URLSearchParams({ metric: options.metric })}`;
      const headers: Record<string, string> = { Accept: "text/event-stream", Authorization: this.#authorization };
      if (lastEventId) headers["Last-Event-ID"] = lastEventId;
      // No per-attempt timeout: a healthy stream stays open for many minutes.
      return this.#fetch(`${this.#queryUrl}/v1/stream${search}`, { headers, signal });
    });
  }

  /** Reads are safe to repeat, so every failure that might be temporary is retried. */
  async #read<T>(url: string, options: CallOptions = {}): Promise<T> {
    let last: unknown;
    for (let attempt = 1; attempt <= this.#retry.maxAttempts; attempt++) {
      const outcome = await this.#attempt<T>(url, { method: "GET" }, options.signal);
      if (outcome.ok) return outcome.value;
      let retryAfterMs: number | undefined;
      if ("lost" in outcome) {
        if (options.signal?.aborted) throw outcome.lost;
        last = outcome.lost;
      } else {
        const { error } = outcome;
        if (!RETRYABLE.has(error.status) && error.status !== 429) throw new ProblemError(error);
        last = new ProblemError(error);
        retryAfterMs = error.retryAfterMs;
      }
      if (attempt < this.#retry.maxAttempts) {
        await sleep(retryAfterMs ?? backoffDelay(attempt - 1, this.#retry), options.signal);
      }
    }
    throw last;
  }

  /**
   * Makes one request and reads its body under the attempt's deadline. A
   * failure at any point before the body is read -- including a timeout while
   * reading a 202 -- is reported as lost, since the server's answer was never
   * learned.
   */
  async #attempt<T>(url: string, init: RequestInit, signal: AbortSignal | undefined): Promise<Attempt<T>> {
    const timeout = AbortSignal.timeout(this.#timeoutMs);
    try {
      const response = await this.#fetch(url, {
        ...init,
        headers: { ...(init.headers as Record<string, string> | undefined), Authorization: this.#authorization },
        signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
      });
      if (response.ok) return { ok: true, value: (await response.json()) as T, response };
      return { ok: false, error: await readError(response) };
    } catch (err) {
      return { ok: false, lost: err };
    }
  }
}

type Connect = (lastEventId: string | undefined, signal: AbortSignal) => Promise<Response>;

/**
 * A live stream of committed changes: iterate it with `for await`. Each
 * connection resumes from the last position received, so server-side
 * connection limits, deploys and dropped connections are invisible, apart
 * from the `reset` events the server sends when a position cannot be honoured.
 * After `retry.maxAttempts` consecutive failed connections it throws.
 */
export class LiveStream implements AsyncIterable<StreamEvent> {
  readonly #options: StreamOptions;
  readonly #retry: RetryPolicy;
  readonly #connect: Connect;
  #lastEventId: string | undefined;
  #started = false;

  constructor(options: StreamOptions, retry: RetryPolicy, connect: Connect) {
    this.#options = options;
    this.#retry = retry;
    this.#connect = connect;
    this.#lastEventId = options.lastEventId;
  }

  /**
   * The position to resume from, including positions the server sent without
   * an event. Pass it as `lastEventId` to a later `stream()` call to continue there.
   */
  get lastEventId(): string | undefined {
    return this.#lastEventId;
  }

  [Symbol.asyncIterator](): AsyncIterator<StreamEvent> {
    if (this.#started) throw new FluxgateError("a LiveStream can be iterated only once");
    this.#started = true;
    return this.#run();
  }

  async *#run(): AsyncGenerator<StreamEvent> {
    const controller = new AbortController();
    const outer = this.#options.signal;
    if (outer?.aborted) return;
    const onAbort = () => controller.abort(outer?.reason);
    outer?.addEventListener("abort", onAbort, { once: true });
    const { signal } = controller;
    const pause = (ms: number) => sleep(ms, signal).catch(() => undefined);
    let failures = 0;
    let retryMs = DEFAULT_STREAM_RETRY_MS;
    try {
      while (!signal.aborted) {
        let response: Response;
        try {
          response = await this.#connect(this.#lastEventId, signal);
        } catch (err) {
          if (signal.aborted) return;
          if (++failures >= this.#retry.maxAttempts) throw err;
          await pause(backoffDelay(failures - 1, this.#retry));
          continue;
        }
        if (!response.ok || response.body === null) {
          const error = await readError(response);
          if (!RETRYABLE.has(error.status) && error.status !== 429) throw new ProblemError(error);
          if (++failures >= this.#retry.maxAttempts) throw new ProblemError(error);
          await pause(error.retryAfterMs ?? backoffDelay(failures - 1, this.#retry));
          continue;
        }

        failures = 0;
        this.#options.onOpen?.();
        const parser = new EventStreamParser();
        const reader = response.body.getReader();
        try {
          for (;;) {
            let chunk: ReadableStreamReadResult<Uint8Array>;
            try {
              chunk = await reader.read();
            } catch {
              break; // the connection dropped: reconnect from the last position
            }
            if (chunk.done) break;
            for (const event of parser.push(chunk.value)) {
              if (event.lastEventId) this.#lastEventId = event.lastEventId;
              const mapped = toStreamEvent(event.type, event.lastEventId, event.data);
              if (mapped) yield mapped;
            }
            // A frame with only an id moves the position without an event.
            if (parser.lastEventId) this.#lastEventId = parser.lastEventId;
            if (parser.retry !== undefined) retryMs = parser.retry;
          }
        } finally {
          await reader.cancel().catch(() => undefined);
        }
        // Every connection ends eventually: the server bounds their duration.
        if (!signal.aborted) await pause(retryMs);
      }
    } finally {
      outer?.removeEventListener("abort", onAbort);
      controller.abort();
    }
  }
}

function toStreamEvent(type: string, id: string, data: string): StreamEvent | undefined {
  if (type !== "rollup" && type !== "reset") return undefined; // event types added later are skipped
  let parsed: unknown;
  try {
    parsed = JSON.parse(data);
  } catch (err) {
    throw new FluxgateError(`the server sent a ${type} event whose data is not JSON`, { cause: err });
  }
  return type === "rollup" ? { type, id, data: parsed as StreamRollup } : { type, id, data: parsed as StreamReset };
}

async function readError(response: Response): Promise<ErrorResponse> {
  let problem: Partial<Problem> | undefined;
  if ((response.headers.get("Content-Type") ?? "").includes("json")) {
    problem = (await response.json().catch(() => undefined)) as Partial<Problem> | undefined;
  } else {
    await response.body?.cancel().catch(() => undefined);
  }
  return {
    status: response.status,
    problem,
    requestId: response.headers.get("X-Request-Id") ?? undefined,
    retryAfterMs: parseRetryAfter(response.headers.get("Retry-After")),
  };
}

function rateLimit(headers: Headers): RateLimit | undefined {
  const limit = headers.get("X-RateLimit-Limit");
  const remaining = headers.get("X-RateLimit-Remaining");
  const reset = headers.get("X-RateLimit-Reset");
  if (limit === null || remaining === null || reset === null) return undefined;
  return { limit: Number(limit), remaining: Number(remaining), resetSeconds: Number(reset) };
}

function trimSlash(url: string): string {
  return url.endsWith("/") ? url.slice(0, -1) : url;
}
