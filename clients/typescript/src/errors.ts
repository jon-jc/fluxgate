import type { components } from "./schema.ts";

export type Problem = components["schemas"]["Problem"];
export type ProblemCode = Problem["code"];
export type FieldError = components["schemas"]["FieldError"];

/** A batch serialized once, with the identity its retries must keep. */
export interface PendingIngest {
  /** Sent as `Idempotency-Key`. Retries of this batch must reuse it. */
  readonly idempotencyKey: string;
  /** The exact request body. The server fingerprints these bytes, so a retry must resend them unchanged. */
  readonly body: string;
}

/** Base class for every error this client throws. */
export class FluxgateError extends Error {
  override name = "FluxgateError";
}

/** What an error response said, before deciding which error it is. */
export interface ErrorResponse {
  readonly status: number;
  /** The problem document, when the body was one. Proxies and load balancers may send something else. */
  readonly problem: Partial<Problem> | undefined;
  readonly requestId: string | undefined;
  readonly retryAfterMs: number | undefined;
}

/** The server answered with an error status, normally explained by an RFC 9457 problem document. */
export class ProblemError extends FluxgateError {
  override name = "ProblemError";
  readonly status: number;
  /** The stable machine-readable code. Branch on this, never on `detail`. */
  readonly code: ProblemCode | undefined;
  readonly detail: string | undefined;
  /** Quote it when reporting a problem: it correlates with the server's logs and traces. */
  readonly requestId: string | undefined;
  readonly fieldErrors: readonly FieldError[];
  /** The server's `Retry-After`, in milliseconds, when it sent one. */
  readonly retryAfterMs: number | undefined;

  constructor(response: ErrorResponse) {
    const { status, problem } = response;
    super(`${status}${problem?.code ? ` ${problem.code}` : ""}: ${problem?.detail ?? problem?.title ?? "request failed"}`);
    this.status = status;
    this.code = problem?.code;
    this.detail = problem?.detail;
    this.requestId = problem?.request_id ?? response.requestId;
    this.fieldErrors = problem?.errors ?? [];
    this.retryAfterMs = response.retryAfterMs;
  }
}

/**
 * The idempotency key was already used with a different body. Never resolve
 * this by choosing a new key: if the earlier batch was published, a new key
 * counts its data twice.
 */
export class ConflictError extends ProblemError {
  override name = "ConflictError";
}

/**
 * A 429 without `Retry-After`: the batch holds more points than the tenant's
 * burst allowance can ever admit, so waiting cannot help. Split it, giving each
 * part a new key. That is safe because the server did not accept any part of it.
 */
export class BurstExceededError extends ProblemError {
  override name = "BurstExceededError";
}

/**
 * Every attempt ended without a definite answer: timeouts, dropped connections,
 * 5xx responses, or the caller aborting with a request in flight. The batch may
 * or may not have been accepted. Keep `pending` and send it again later with
 * `client.send(pending)`. The same key and body either complete the original
 * publish or replay its outcome, and never count it twice, as long as the
 * server still holds the reservation (24 hours from the first attempt by
 * default).
 */
export class UnresolvedIngestError extends FluxgateError {
  override name = "UnresolvedIngestError";
  readonly pending: PendingIngest;
  readonly attempts: number;

  constructor(pending: PendingIngest, attempts: number, cause: unknown) {
    super(`ingest outcome unknown after ${attempts} attempt${attempts === 1 ? "" : "s"}; resend the same pending batch to resolve it`, { cause });
    this.pending = pending;
    this.attempts = attempts;
  }
}
