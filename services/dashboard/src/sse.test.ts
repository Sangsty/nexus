import { SSEParser, streamTasks } from "./sse";
import type { ConnectionState, Task } from "./types";

const task = (id: string, status: Task["status"] = "queued", updated = "2026-12-08T10:00:00Z"): Task => ({
  id,
  document_id: "d1",
  type: "summarize",
  params: {},
  status,
  attempts: 0,
  error: null,
  created_at: "2026-12-08T09:00:00Z",
  updated_at: updated,
});

const frame = (t: Task) => `id: ${t.updated_at}\nevent: task\ndata: ${JSON.stringify(t)}\n\n`;

function streamOf(...chunks: string[]): Response {
  const enc = new TextEncoder();
  return new Response(
    new ReadableStream({
      start(c) {
        chunks.forEach((chunk) => c.enqueue(enc.encode(chunk)));
        c.close();
      },
    }),
    { status: 200, headers: { "Content-Type": "text/event-stream" } },
  );
}

describe("SSEParser", () => {
  it("parses a complete event", () => {
    expect(new SSEParser().feed("id: 7\nevent: task\ndata: {\"a\":1}\n\n")).toEqual([
      { id: "7", event: "task", data: '{"a":1}' },
    ]);
  });

  it("reassembles an event split across arbitrary chunk boundaries", () => {
    const p = new SSEParser();
    const text = "event: task\ndata: hello\n\n";
    const out = [...text].flatMap((ch) => p.feed(ch)); // one character at a time
    expect(out).toHaveLength(1);
    expect(out[0]).toMatchObject({ event: "task", data: "hello" });
  });

  it("handles CRLF, including a CRLF split between chunks", () => {
    const p = new SSEParser();
    expect([...p.feed("data: a\r"), ...p.feed("\n\r"), ...p.feed("\n")]).toHaveLength(1);
    expect(new SSEParser().feed("data: b\r\n\r\n")[0]?.data).toBe("b");
  });

  it("joins multi-line data and defaults the event name", () => {
    expect(new SSEParser().feed("data: one\ndata: two\n\n")[0]).toMatchObject({ event: "message", data: "one\ntwo" });
  });

  it("ignores comments and heartbeats, and blocks without data", () => {
    const p = new SSEParser();
    expect(p.feed(": ping\n\n")).toEqual([]);
    expect(p.feed("retry: 3000\n\n")).toEqual([]);
  });

  it("applies a retry hint immediately, even in a block with no data, and ignores a non-numeric one", () => {
    const p = new SSEParser();
    p.feed("retry: 2500\n\n");
    expect(p.retry).toBe(2500);
    p.feed("retry: soon\n\n");
    expect(p.retry).toBe(2500);
  });
});

describe("streamTasks", () => {
  function run(responses: Array<Response | Error>) {
    const controller = new AbortController();
    const calls: RequestInit[] = [];
    const states: ConnectionState[] = [];
    const tasks: Task[] = [];
    const sleeps: number[] = [];
    let auth = 0;
    const fetchImpl = vi.fn(async (_url: unknown, init?: RequestInit) => {
      calls.push(init ?? {});
      const next = responses.shift();
      if (!next) {
        controller.abort();
        throw new Error("done");
      }
      if (next instanceof Error) throw next;
      return next;
    }) as unknown as typeof fetch;
    const done = streamTasks({
      token: "tok",
      signal: controller.signal,
      fetchImpl,
      sleep: async (ms) => void sleeps.push(ms),
      onTask: (t) => tasks.push(t),
      onState: (s) => states.push(s),
      onAuthError: () => void auth++,
      url: "/x",
    });
    return { done, calls, states, tasks, sleeps, auth: () => auth };
  }

  it("sends the bearer token in a header, never in the URL", async () => {
    const r = run([streamOf(frame(task("a")))]);
    await r.done;
    const headers = r.calls[0]?.headers as Record<string, string>;
    expect(headers.Authorization).toBe("Bearer tok");
    expect(headers.Accept).toBe("text/event-stream");
  });

  it("delivers tasks, reports live, and resumes with Last-Event-ID after the connection drops", async () => {
    const t1 = task("a", "queued", "2026-12-08T10:00:01Z");
    const t2 = task("a", "completed", "2026-12-08T10:00:09Z");
    const r = run([streamOf(frame(t1)), streamOf(frame(t2))]);
    await r.done;
    expect(r.tasks.map((t) => t.status)).toEqual(["queued", "completed"]);
    expect(r.states).toContain("live");
    expect(r.states).toContain("reconnecting");
    expect((r.calls[0]?.headers as Record<string, string>)["Last-Event-ID"]).toBeUndefined();
    expect((r.calls[1]?.headers as Record<string, string>)["Last-Event-ID"]).toBe(t1.updated_at);
  });

  it("backs off exponentially while the server is unreachable, and recovers", async () => {
    const r = run([new Error("net"), new Error("net"), new Error("net"), streamOf(frame(task("a")))]);
    await r.done;
    expect(r.sleeps.slice(0, 3)).toEqual([1000, 2000, 4000]);
    expect(r.tasks).toHaveLength(1);
  });

  it("caps the backoff at 15 s", async () => {
    const r = run(Array.from({ length: 7 }, () => new Error("net")));
    await r.done;
    expect(Math.max(...r.sleeps)).toBe(15000);
  });

  it("honours the server's retry hint after a clean close", async () => {
    const r = run([streamOf("retry: 3000\n\n", frame(task("a")))]);
    await r.done;
    expect(r.sleeps[0]).toBe(3000);
  });

  it("stops and signals on 401 instead of reconnecting forever", async () => {
    const r = run([new Response("no", { status: 401 }), streamOf(frame(task("never")))]);
    await r.done;
    expect(r.auth()).toBe(1);
    expect(r.tasks).toEqual([]);
    expect(r.calls).toHaveLength(1);
  });

  it("skips a malformed frame without dropping the stream", async () => {
    const r = run([streamOf("event: task\ndata: {not json\n\n", frame(task("ok")))]);
    await r.done;
    expect(r.tasks.map((t) => t.id)).toEqual(["ok"]);
  });

  describe("idle watchdog", () => {
    /** A body that stays open and silent until the request is aborted, like a dead connection. */
    function silentUntilAborted(init?: RequestInit): Response {
      // Like the real fetch(): an already-aborted signal rejects immediately.
      if (init?.signal?.aborted) throw new DOMException("aborted", "AbortError");
      return new Response(
        new ReadableStream({
          start(c) {
            init?.signal?.addEventListener("abort", () => c.error(new DOMException("aborted", "AbortError")));
          },
        }),
        { status: 200 },
      );
    }

    it("abandons a connection that goes silent, then resumes with Last-Event-ID", async () => {
      const controller = new AbortController();
      const t1 = task("a", "queued", "2026-12-08T10:00:01Z");
      const calls: RequestInit[] = [];
      const states: ConnectionState[] = [];
      const enc = new TextEncoder();
      let n = 0;
      const fetchImpl = (async (_u: unknown, init?: RequestInit) => {
        calls.push(init ?? {});
        n += 1;
        if (n === 1) {
          // delivers one event, then goes silent forever
          return new Response(
            new ReadableStream({
              start(c) {
                c.enqueue(enc.encode(frame(t1)));
                init?.signal?.addEventListener("abort", () => c.error(new DOMException("aborted", "AbortError")));
              },
            }),
            { status: 200 },
          );
        }
        controller.abort(); // second attempt reached: the test has seen what it needs
        return silentUntilAborted(init);
      }) as unknown as typeof fetch;

      await streamTasks({
        token: "t",
        signal: controller.signal,
        fetchImpl,
        idleTimeoutMs: 40,
        sleep: async () => {},
        onTask: () => {},
        onState: (s) => states.push(s),
        onAuthError: () => {},
        url: "/x",
      });
      expect(calls).toHaveLength(2);
      expect((calls[1]?.headers as Record<string, string>)["Last-Event-ID"]).toBe(t1.updated_at);
      expect(states).toContain("live");
      expect(states.at(-1)).toBe("reconnecting");
    });

    it("keeps a quiet but healthy connection open as long as heartbeats arrive", async () => {
      const controller = new AbortController();
      const enc = new TextEncoder();
      let attempts = 0;
      const fetchImpl = (async (_u: unknown, init?: RequestInit) => {
        attempts += 1;
        let timer: ReturnType<typeof setInterval>;
        return new Response(
          new ReadableStream({
            start(c) {
              timer = setInterval(() => c.enqueue(enc.encode(": ping\n\n")), 15); // faster than the 60 ms limit
              init?.signal?.addEventListener("abort", () => {
                clearInterval(timer);
                c.error(new DOMException("aborted", "AbortError"));
              });
            },
          }),
          { status: 200 },
        );
      }) as unknown as typeof fetch;
      setTimeout(() => controller.abort(), 250); // run for ~4x the idle limit

      await streamTasks({
        token: "t",
        signal: controller.signal,
        fetchImpl,
        idleTimeoutMs: 60,
        sleep: async () => {},
        onTask: () => {},
        onState: () => {},
        onAuthError: () => {},
        url: "/x",
      });
      expect(attempts).toBe(1); // never reconnected
    });
  });
});
