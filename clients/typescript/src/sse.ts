/**
 * An incremental parser for `text/event-stream`, following the WHATWG HTML
 * standard's event-stream interpretation rules, so it can sit under any byte
 * source: fetch bodies in Node and browsers, or a test's hand-cut chunks.
 */

export interface ServerSentEvent {
  /** The `event` field, or "message" when absent. */
  readonly type: string;
  /** The `data` lines joined with "\n". */
  readonly data: string;
  /** The last event ID at dispatch time. */
  readonly lastEventId: string;
}

export class EventStreamParser {
  readonly #decoder = new TextDecoder("utf-8");
  #pending = "";
  #skipLeadingLF = false;
  #data = "";
  #hasData = false;
  #type = "";
  #idBuffer = "";

  /**
   * The position to resume from. It is updated when an event is dispatched,
   * including a frame that carries only an `id`: such a frame dispatches no
   * event, but it still moves the position.
   */
  lastEventId = "";

  /** The most recent valid `retry` field, in milliseconds. */
  retry: number | undefined;

  /** Feeds bytes and returns the events they complete. */
  push(chunk: Uint8Array): ServerSentEvent[] {
    return this.#lines(this.#decoder.decode(chunk, { stream: true }));
  }

  /** Ends the stream. An event without its terminating blank line is discarded, as the standard requires. */
  end(): ServerSentEvent[] {
    const events = this.#lines(this.#decoder.decode());
    this.#pending = "";
    this.#data = "";
    this.#hasData = false;
    this.#type = "";
    return events;
  }

  #lines(text: string): ServerSentEvent[] {
    const events: ServerSentEvent[] = [];
    let input = text;
    // A CR ending the previous chunk may be the first half of a CRLF.
    if (this.#skipLeadingLF && input.length > 0) {
      if (input[0] === "\n") input = input.slice(1);
      this.#skipLeadingLF = false;
    }
    let buffer = this.#pending + input;
    let start = 0;
    for (let i = 0; i < buffer.length; i++) {
      const ch = buffer[i];
      if (ch !== "\n" && ch !== "\r") continue;
      this.#line(buffer.slice(start, i), events);
      if (ch === "\r") {
        if (i + 1 < buffer.length) {
          if (buffer[i + 1] === "\n") i++;
        } else {
          this.#skipLeadingLF = true;
        }
      }
      start = i + 1;
    }
    buffer = buffer.slice(start);
    this.#pending = buffer;
    return events;
  }

  #line(line: string, events: ServerSentEvent[]): void {
    if (line === "") {
      this.#dispatch(events);
      return;
    }
    if (line.startsWith(":")) return; // comment, e.g. a keep-alive
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    switch (field) {
      case "event":
        this.#type = value;
        break;
      case "data":
        this.#data += value + "\n";
        this.#hasData = true;
        break;
      case "id":
        if (!value.includes("\0")) this.#idBuffer = value;
        break;
      case "retry":
        if (/^\d+$/.test(value)) this.retry = Number(value);
        break;
      default:
        break; // unknown fields are ignored
    }
  }

  #dispatch(events: ServerSentEvent[]): void {
    this.lastEventId = this.#idBuffer;
    if (!this.#hasData) {
      this.#type = "";
      return;
    }
    events.push({
      type: this.#type === "" ? "message" : this.#type,
      data: this.#data.endsWith("\n") ? this.#data.slice(0, -1) : this.#data,
      lastEventId: this.lastEventId,
    });
    this.#data = "";
    this.#hasData = false;
    this.#type = "";
  }
}
