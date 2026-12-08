export type TaskType = "summarize" | "qa" | "report";

/** Mirrors the gateway's TaskStatus enum; the string values are a cross-service contract. */
export type TaskStatus =
  | "pending"
  | "queued"
  | "extracting"
  | "extracted"
  | "embedding"
  | "generating"
  | "retrying"
  | "completed"
  | "failed"
  | "dead_lettered";

export interface Task {
  id: string;
  document_id: string;
  type: TaskType;
  params: Record<string, unknown>;
  status: TaskStatus;
  attempts: number;
  error: string | null;
  created_at: string;
  updated_at: string;
}

export interface Doc {
  id: string;
  filename: string;
  content_type: string;
  size_bytes: number;
  sha256: string;
  created_at: string;
}

export interface Source {
  text: string;
  chunk_index?: number;
  score?: number;
}

/** What the AI worker stores in results/{task_id}.json. Fields depend on the task type. */
export interface TaskResult {
  summary?: string;
  answer?: string;
  sources?: Source[];
  report_markdown?: string;
  model?: string | null;
  embed_model?: string;
  cache_hit?: boolean;
  embedding_cached?: boolean;
  llm_fallback_used?: boolean;
  strategy?: string;
  timings_ms?: Record<string, number>;
  llm?: { tokens_per_second?: number | null; calls?: number };
}

export type ConnectionState = "connecting" | "live" | "reconnecting";
