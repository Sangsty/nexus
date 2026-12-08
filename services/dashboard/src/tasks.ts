import type { Task, TaskStatus } from "./types";

/** The happy path, in order. `retrying` and failures are drawn separately. */
export const PIPELINE: TaskStatus[] = [
  "pending",
  "queued",
  "extracting",
  "extracted",
  "embedding",
  "generating",
  "completed",
];

export const TERMINAL: ReadonlySet<TaskStatus> = new Set(["completed", "failed", "dead_lettered"]);

export function stageIndex(status: TaskStatus): number {
  // A retrying task is back at the embedding/generating stage; show it there, highlighted.
  if (status === "retrying") return PIPELINE.indexOf("embedding");
  return PIPELINE.indexOf(status);
}

/**
 * Insert or update one task, newest-created first.
 *
 * A stale update never overwrites a newer one: the stream snapshot and a live event can arrive in
 * either order after a reconnect, and the one with the later `updated_at` is the truth.
 */
export function upsertTask(list: Task[], incoming: Task): Task[] {
  const i = list.findIndex((t) => t.id === incoming.id);
  const existing = i === -1 ? undefined : list[i];
  if (existing && Date.parse(existing.updated_at) > Date.parse(incoming.updated_at)) return list;
  const next = i === -1 ? [...list, incoming] : list.map((t) => (t.id === incoming.id ? incoming : t));
  return next.sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at));
}

export function describeTask(task: Task, docNames: Map<string, string>): string {
  const doc = docNames.get(task.document_id) ?? "document";
  if (task.type === "qa") return `Q&A on ${doc}: ${String(task.params.question ?? "")}`;
  return `${task.type === "summarize" ? "Summary" : "Report"} of ${doc}`;
}
