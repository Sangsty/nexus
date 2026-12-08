/**
 * Server-Sent Events over fetch().
 *
 * The browser's EventSource cannot send an Authorization header, which would force the JWT into the
 * URL (and into server logs, history and proxies). fetch() streaming can, so we parse the
 * text/event-stream format ourselves and implement EventSource's reconnect rules: resend the last
 * event id, honour the server's `retry:` hint, and back off when the server is unreachable.
 */
import { streamUrl } from "./api";
import type { ConnectionState, Task } from "./types";

export interface SSEFrame {
  id?: string;
  event: string;
  data: string;
}

/** Incremental parser for the text/event-stream format. Feed it chunks of any size. */
export class SSEParser {
  private buffer = "";
  private data: string[] = [];
  private event = "";
  private id?: string;
  /** Reconnect delay requested by the server. Per the spec it applies as soon as the line is read. */
  retry?: number;
  private skipLf = false; // a "\r\n" split across two chunks must count as one line break

  feed(chunk: string): SSEFrame[] {
    if (this.skipLf && chunk.startsWith("\n")) chunk = chunk.slice(1);
    this.skipLf = false;
    this.buffer += chunk;
    const frames: SSEFrame[] = [];
    const lines = this.buffer.split(/\r\n|\n|\r/);
    // The last element is an unfinished line (or ""), keep it for the next chunk.
    this.buffer = lines.pop() ?? "";
    if (this.buffer === "" && chunk.endsWith("\r")) this.skipLf = true;
    for (const line of lines) {
      const frame = this.line(line);
      if (frame) frames.push(frame);
    }
    return frames;
  }

  private line(line: string): SSEFrame | null {
    if (line === "") {
      // A blank line dispatches the event, but only if it carried data (retry/id-only blocks update state).
      const frame =
        this.data.length > 0
          ? { id: this.id, event: this.event || "message", data: this.data.join("\n") }
          : null;
      this.data = [];
      this.event = "";
      return frame;
    }
    if (line.startsWith(":")) return null; // comment / heartbeat
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (field === "data") this.data.push(value);
    else if (field === "event") this.event = value;
    else if (field === "id" && !value.includes("\0")) this.id = value;
    else if (field === "retry" && /^\d+$/.test(value)) this.retry = Number(value);
    return null;
  }
}

export interface StreamOptions {
  token: string;
  signal: AbortSignal;
  onTask: (task: Task) => void;
  onState: (state: ConnectionState) => void;
  /** Called on 401: the token is expired or invalid, reconnecting would never succeed. */
  onAuthError: () => void;
  fetchImpl?: typeof fetch;
  sleep?: (ms: number) => Promise<void>;
  url?: string;
  /**
   * Abandon a connection that has produced no bytes (not even a heartbeat comment) for this long.
   * The server pings every 15 s, so two missed pings mean the connection is dead even though no error
   * was raised: a laptop that slept, a NAT or proxy that dropped state, a hung middlebox.
   */
  idleTimeoutMs?: number;
}

const IDLE_TIMEOUT_MS = Number(import.meta.env.VITE_SSE_IDLE_MS) || 35_000; // 2 server heartbeats (15 s) + margin
const MIN_BACKOFF_MS = 1000;
const MAX_BACKOFF_MS = 15000;

const defaultSleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Resolves when `signal` aborts. Reconnects forever otherwise. */
export async function streamTasks(opts: StreamOptions): Promise<void> {
  const { token, signal, onTask, onState, onAuthError } = opts;
  const doFetch = opts.fetchImpl ?? fetch;
  const sleep = opts.sleep ?? defaultSleep;
  const url = opts.url ?? streamUrl();
  const idleMs = opts.idleTimeoutMs ?? IDLE_TIMEOUT_MS;
  let lastId: string | undefined;
  let failures = 0;
  let serverRetryMs: number | undefined;

  while (!signal.aborted) {
    onState(failures === 0 && lastId === undefined ? "connecting" : "reconnecting");
    // One AbortController per connection: the watchdog aborts only this attempt, while the caller's
    // signal (unmount / sign-out) still ends the whole loop.
    const conn = new AbortController();
    const abortConn = () => conn.abort();
    signal.addEventListener("abort", abortConn, { once: true });
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    const arm = () => {
      clearTimeout(watchdog);
      watchdog = setTimeout(abortConn, idleMs);
    };
    try {
      const headers: Record<string, string> = { Authorization: `Bearer ${token}`, Accept: "text/event-stream" };
      if (lastId) headers["Last-Event-ID"] = lastId;
      arm(); // also covers a connection attempt that hangs before any response
      const res = await doFetch(url, { headers, signal: conn.signal });
      if (res.status === 401) {
        onAuthError();
        return;
      }
      if (!res.ok || !res.body) throw new Error(`stream responded ${res.status}`);

      onState("live");
      failures = 0;
      const parser = new SSEParser();
      const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        arm(); // any bytes, including a ": ping" comment, prove the connection is alive
        const frames = parser.feed(value);
        if (parser.retry !== undefined) serverRetryMs = parser.retry;
        for (const frame of frames) {
          if (frame.id) lastId = frame.id;
          if (frame.event !== "task") continue;
          try {
            onTask(JSON.parse(frame.data) as Task);
          } catch {
            // A malformed frame must not tear the stream down; skip it.
          }
        }
      }
    } catch {
      if (signal.aborted) return;
      failures += 1;
    } finally {
      clearTimeout(watchdog);
      signal.removeEventListener("abort", abortConn);
    }
    if (signal.aborted) return;
    onState("reconnecting");
    const backoff = Math.min(MAX_BACKOFF_MS, MIN_BACKOFF_MS * 2 ** Math.max(0, failures - 1));
    await sleep(failures === 0 ? (serverRetryMs ?? MIN_BACKOFF_MS) : backoff);
  }
}
