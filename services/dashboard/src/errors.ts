import { ApiError } from "./api";

/** Turn any thrown value into a sentence for the user. */
export function messageOf(e: unknown): string {
  if (e instanceof ApiError) {
    if (e.status === 429) return `Too many requests. Try again in ${e.retryAfter ?? 60}s.`;
    return e.message;
  }
  return e instanceof Error ? e.message : "Something went wrong";
}
