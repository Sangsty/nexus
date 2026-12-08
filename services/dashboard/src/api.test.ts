import { ApiError, createTask, login } from "./api";
import { messageOf } from "./errors";

function mockFetch(res: Response | Error) {
  const fn = vi.fn(async () => {
    if (res instanceof Error) throw res;
    return res;
  });
  vi.stubGlobal("fetch", fn);
  return fn;
}

afterEach(() => vi.unstubAllGlobals());

describe("api client", () => {
  it("logs in with a form-encoded body and the OAuth2 'username' field", async () => {
    const fn = mockFetch(Response.json({ access_token: "jwt" }));
    expect(await login("a@b.co", "pw-12345")).toBe("jwt");
    const [url, init] = fn.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/v1/auth/token");
    expect((init.body as URLSearchParams).get("username")).toBe("a@b.co");
    expect(new Headers(init.headers).get("Content-Type")).toBe("application/x-www-form-urlencoded");
  });

  it("sends the Idempotency-Key and bearer token when creating a task", async () => {
    const fn = mockFetch(Response.json({ id: "t1" }, { status: 202 }));
    await createTask("tok", { document_id: "d", type: "summarize", params: {} }, "key-1");
    const init = (fn.mock.calls[0] as unknown as [string, RequestInit])[1];
    const h = new Headers(init.headers);
    expect(h.get("Idempotency-Key")).toBe("key-1");
    expect(h.get("Authorization")).toBe("Bearer tok");
  });

  it("maps a 429 to an ApiError carrying Retry-After", async () => {
    mockFetch(Response.json({ detail: "Rate limit exceeded" }, { status: 429, headers: { "Retry-After": "42" } }));
    const err = await createTask("t", { document_id: "d", type: "qa", params: {} }, "k").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({ status: 429, retryAfter: 42 });
    expect(messageOf(err)).toBe("Too many requests. Try again in 42s.");
  });

  it("flattens FastAPI validation errors", async () => {
    mockFetch(Response.json({ detail: [{ msg: "field required" }, { msg: "bad email" }] }, { status: 422 }));
    await expect(login("x", "y")).rejects.toThrow("field required; bad email");
  });

  it("reports an unreachable server as status 0", async () => {
    mockFetch(new TypeError("Failed to fetch"));
    await expect(login("x", "y")).rejects.toMatchObject({ status: 0, message: "Cannot reach the server" });
  });
});
