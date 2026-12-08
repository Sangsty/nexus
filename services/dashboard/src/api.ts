import type { Doc, Task, TaskResult, TaskType } from "./types";

const BASE = import.meta.env.VITE_API_BASE ?? "/api";

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    /** Seconds from the Retry-After header (429 responses). */
    readonly retryAfter?: number,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

/** FastAPI errors are `{detail: string}` or `{detail: [{msg, loc}, ...]}` (validation). */
function describe(body: unknown, fallback: string): string {
  if (body && typeof body === "object" && "detail" in body) {
    const detail = (body as { detail: unknown }).detail;
    if (typeof detail === "string") return detail;
    if (Array.isArray(detail)) {
      return detail
        .map((d) => (d && typeof d === "object" && "msg" in d ? String((d as { msg: unknown }).msg) : ""))
        .filter(Boolean)
        .join("; ");
    }
  }
  return fallback;
}

async function request<T>(path: string, init: RequestInit = {}, token?: string): Promise<T> {
  const headers = new Headers(init.headers);
  if (token) headers.set("Authorization", `Bearer ${token}`);
  let res: Response;
  try {
    res = await fetch(`${BASE}${path}`, { ...init, headers });
  } catch {
    throw new ApiError("Cannot reach the server", 0);
  }
  if (!res.ok) {
    const body = await res.json().catch(() => null);
    const retry = res.headers.get("Retry-After");
    throw new ApiError(describe(body, `Request failed (${res.status})`), res.status, retry ? Number(retry) : undefined);
  }
  return (await res.json()) as T;
}

export async function register(email: string, password: string): Promise<void> {
  await request("/v1/auth/register", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, password }),
  });
}

export async function login(email: string, password: string): Promise<string> {
  // OAuth2 password flow: form-encoded, and the field is called "username".
  const body = new URLSearchParams({ username: email, password });
  const { access_token } = await request<{ access_token: string }>("/v1/auth/token", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body,
  });
  return access_token;
}

export async function listDocuments(token: string): Promise<Doc[]> {
  const page = await request<{ items: Doc[] }>("/v1/documents?limit=100", {}, token);
  return page.items;
}

export function uploadDocument(token: string, file: File): Promise<Doc> {
  const form = new FormData();
  form.append("file", file);
  return request<Doc>("/v1/documents", { method: "POST", body: form }, token);
}

/**
 * `idempotencyKey` makes a retried click safe: the gateway returns the same task for the same key,
 * so a timeout followed by a second click can never queue the work twice.
 */
export function createTask(
  token: string,
  body: { document_id: string; type: TaskType; params: Record<string, unknown> },
  idempotencyKey: string,
): Promise<Task> {
  return request<Task>(
    "/v1/tasks",
    {
      method: "POST",
      headers: { "Content-Type": "application/json", "Idempotency-Key": idempotencyKey },
      body: JSON.stringify(body),
    },
    token,
  );
}

export function getResult(token: string, taskId: string): Promise<TaskResult> {
  return request<TaskResult>(`/v1/tasks/${taskId}/result`, {}, token);
}

export const streamUrl = () => `${BASE}/v1/tasks/stream`;
