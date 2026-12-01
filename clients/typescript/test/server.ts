import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

export interface Recorded {
  readonly method: string;
  readonly url: string;
  readonly headers: IncomingMessage["headers"];
  readonly body: string;
}

/** Handles the nth request (0-based). */
export type Handler = (request: Recorded, response: ServerResponse, n: number, raw: IncomingMessage) => void;

export interface FakeServer {
  readonly url: string;
  readonly requests: Recorded[];
  close(): Promise<void>;
}

/** A real HTTP server on a loopback port, so the client's actual fetch and socket handling are exercised. */
export async function fakeServer(handler: Handler): Promise<FakeServer> {
  const requests: Recorded[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const recorded = { method: req.method ?? "", url: req.url ?? "", headers: req.headers, body: Buffer.concat(chunks).toString("utf8") };
      requests.push(recorded);
      handler(recorded, res, requests.length - 1, req);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}`,
    requests,
    close: () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

export function json(res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  const contentType = status >= 400 ? "application/problem+json" : "application/json";
  res.writeHead(status, { "Content-Type": contentType, ...headers });
  res.end(JSON.stringify(body));
}

export function problem(res: ServerResponse, status: number, code: string, headers: Record<string, string> = {}, extra: object = {}): void {
  json(res, status, { type: "about:blank", title: code, status, code, detail: `${code} for testing`, request_id: "req-test", ...extra }, headers);
}

export const accepted = { batch_id: "b-1", accepted: 1, rejected: 0 };
