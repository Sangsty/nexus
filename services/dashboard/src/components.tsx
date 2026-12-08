import { useEffect, useId, useMemo, useRef, useState } from "react";
import type { FormEvent, ReactNode } from "react";
import { createTask, getResult, login, register, uploadDocument } from "./api";
import { messageOf } from "./errors";
import { PIPELINE, TERMINAL, describeTask, stageIndex } from "./tasks";
import type { ConnectionState, Doc, Task, TaskResult, TaskStatus, TaskType } from "./types";

/** A label tied to its control with htmlFor, so assistive tech announces just "Task", not every option. */
function Field({ label, children }: { label: string; children: (id: string) => ReactNode }) {
  const id = useId();
  return (
    <div className="field">
      <label htmlFor={id}>{label}</label>
      {children(id)}
    </div>
  );
}

export function AuthForm({ onSignedIn }: { onSignedIn: (token: string, email: string) => void }) {
  const [mode, setMode] = useState<"login" | "register">("login");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  async function submit(e: FormEvent) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      if (mode === "register") await register(email, password);
      onSignedIn(await login(email, password), email);
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="card auth" onSubmit={submit}>
      <h1>Nexus</h1>
      <p className="muted">Distributed AI document processing</p>
      <Field label="Email">
        {(id) => (
          <input id={id} type="email" value={email} onChange={(e) => setEmail(e.target.value)} required autoComplete="username" />
        )}
      </Field>
      <Field label="Password">
        {(id) => (
          <input
            id={id}
            type="password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            required
            minLength={8}
            autoComplete={mode === "login" ? "current-password" : "new-password"}
          />
        )}
      </Field>
      {error && <p role="alert" className="error">{error}</p>}
      <button type="submit" disabled={busy}>{mode === "login" ? "Sign in" : "Create account"}</button>
      <button type="button" className="link" onClick={() => setMode(mode === "login" ? "register" : "login")}>
        {mode === "login" ? "Need an account? Register" : "Have an account? Sign in"}
      </button>
    </form>
  );
}

const ACCEPT = ".pdf,.txt,.md,application/pdf,text/plain,text/markdown";

export function UploadPanel({ token, onUploaded }: { token: string; onUploaded: (doc: Doc) => void }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [over, setOver] = useState(false);
  const input = useRef<HTMLInputElement>(null);

  async function upload(file: File | undefined) {
    if (!file) return;
    setBusy(true);
    setError(null);
    try {
      onUploaded(await uploadDocument(token, file));
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setBusy(false);
      if (input.current) input.current.value = "";
    }
  }

  return (
    <section className="card">
      <h2>Upload</h2>
      <div
        className={`drop ${over ? "over" : ""}`}
        onDragOver={(e) => {
          e.preventDefault();
          setOver(true);
        }}
        onDragLeave={() => setOver(false)}
        onDrop={(e) => {
          e.preventDefault();
          setOver(false);
          void upload(e.dataTransfer.files[0]);
        }}
      >
        <p>{busy ? "Uploading…" : "Drop a PDF, .txt or .md here, or"}</p>
        <input
          ref={input}
          type="file"
          accept={ACCEPT}
          aria-label="Choose file"
          disabled={busy}
          onChange={(e) => void upload(e.target.files?.[0])}
        />
      </div>
      {error && <p role="alert" className="error">{error}</p>}
    </section>
  );
}

const TYPE_LABEL: Record<TaskType, string> = { summarize: "Summarize", qa: "Ask a question", report: "Generate report" };

export function SubmitForm({
  token,
  docs,
  onCreated,
}: {
  token: string;
  docs: Doc[];
  onCreated: (task: Task) => void;
}) {
  const [documentId, setDocumentId] = useState("");
  const [type, setType] = useState<TaskType>("summarize");
  const [question, setQuestion] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // One key per logical submission: if the request times out and the user clicks again, the gateway
  // sees the same key and returns the same task instead of queueing the work twice.
  const key = useRef<string>(crypto.randomUUID());

  const selected = documentId || docs[0]?.id || "";
  const needsQuestion = type === "qa" && question.trim() === "";

  async function submit(e: FormEvent) {
    e.preventDefault();
    if (!selected) return;
    setBusy(true);
    setError(null);
    try {
      const params = type === "qa" ? { question: question.trim() } : {};
      onCreated(await createTask(token, { document_id: selected, type, params }, key.current));
      key.current = crypto.randomUUID();
      setQuestion("");
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="card" onSubmit={submit}>
      <h2>New task</h2>
      <Field label="Document">
        {(id) => (
          <select id={id} value={selected} onChange={(e) => setDocumentId(e.target.value)} disabled={docs.length === 0}>
            {docs.length === 0 && <option value="">Upload a document first</option>}
            {docs.map((d) => (
              <option key={d.id} value={d.id}>{d.filename}</option>
            ))}
          </select>
        )}
      </Field>
      <Field label="Task">
        {(id) => (
          <select id={id} value={type} onChange={(e) => setType(e.target.value as TaskType)}>
            {(Object.keys(TYPE_LABEL) as TaskType[]).map((t) => (
              <option key={t} value={t}>{TYPE_LABEL[t]}</option>
            ))}
          </select>
        )}
      </Field>
      {type === "qa" && (
        <Field label="Question">
          {(id) => <textarea id={id} value={question} onChange={(e) => setQuestion(e.target.value)} rows={3} />}
        </Field>
      )}
      {error && <p role="alert" className="error">{error}</p>}
      <button type="submit" disabled={busy || !selected || needsQuestion}>Submit</button>
    </form>
  );
}

const STATUS_LABEL: Record<TaskStatus, string> = {
  pending: "Pending",
  queued: "Queued",
  extracting: "Extracting text",
  extracted: "Extracted",
  embedding: "Indexing",
  generating: "Generating",
  retrying: "Retrying",
  completed: "Completed",
  failed: "Failed",
  dead_lettered: "Failed (dead-lettered)",
};

export function Pipeline({ status }: { status: TaskStatus }) {
  const current = stageIndex(status);
  const bad = status === "failed" || status === "dead_lettered";
  return (
    <ol className="pipeline" aria-label={`Progress: ${STATUS_LABEL[status]}`}>
      {PIPELINE.map((stage, i) => {
        const cls = bad
          ? "step"
          : i < current || status === "completed"
            ? "step done"
            : i === current
              ? `step current ${status === "retrying" ? "retry" : ""}`
              : "step";
        return <li key={stage} className={cls} title={STATUS_LABEL[stage]} />;
      })}
    </ol>
  );
}

export function StatusBadge({ status }: { status: TaskStatus }) {
  const tone = status === "completed" ? "ok" : status === "retrying" ? "warn" : TERMINAL.has(status) ? "bad" : "busy";
  return <span className={`badge ${tone}`}>{STATUS_LABEL[status]}</span>;
}

export function ResultView({ token, task }: { token: string; task: Task }) {
  const [result, setResult] = useState<TaskResult | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    getResult(token, task.id)
      .then((r) => !cancelled && setResult(r))
      .catch((e: unknown) => !cancelled && setError(messageOf(e)));
    return () => {
      cancelled = true;
    };
  }, [token, task.id]);

  if (error) return <p role="alert" className="error">{error}</p>;
  if (!result) return <p className="muted">Loading result…</p>;

  const total = Object.values(result.timings_ms ?? {}).reduce((a, b) => a + b, 0);
  return (
    <div className="result">
      {result.summary && <p className="text">{result.summary}</p>}
      {result.answer && <p className="text">{result.answer}</p>}
      {result.report_markdown && <pre className="text report">{result.report_markdown}</pre>}
      {result.sources && result.sources.length > 0 && (
        <details>
          <summary>{result.sources.length} cited passages</summary>
          <ol className="sources">
            {result.sources.map((s, i) => (
              <li key={i}>{s.text}</li>
            ))}
          </ol>
        </details>
      )}
      <p className="meta">
        {result.model && <span>{result.model}</span>}
        {result.cache_hit && <span className="chip">served from cache</span>}
        {result.llm_fallback_used && <span className="chip warn">fallback model</span>}
        {total > 0 && <span>{(total / 1000).toFixed(1)} s</span>}
      </p>
    </div>
  );
}

export function TaskList({ token, tasks, docs }: { token: string; tasks: Task[]; docs: Doc[] }) {
  const names = useMemo(() => new Map(docs.map((d) => [d.id, d.filename])), [docs]);
  const [open, setOpen] = useState<string | null>(null);

  if (tasks.length === 0) return <p className="muted empty">No tasks yet. Upload a document and submit one.</p>;
  return (
    <ul className="tasks">
      {tasks.map((task) => (
        <li key={task.id} className="task">
          <div className="row">
            <span className="title">{describeTask(task, names)}</span>
            <StatusBadge status={task.status} />
          </div>
          <Pipeline status={task.status} />
          {task.status === "retrying" && (
            <p className="muted">Attempt {task.attempts + 1}: the model was unavailable, retrying automatically.</p>
          )}
          {task.error && (task.status === "dead_lettered" || task.status === "failed") && (
            <p className="error">{task.error}</p>
          )}
          {task.status === "completed" && (
            <>
              <button className="link" onClick={() => setOpen(open === task.id ? null : task.id)}>
                {open === task.id ? "Hide result" : "View result"}
              </button>
              {open === task.id && <ResultView token={token} task={task} />}
            </>
          )}
        </li>
      ))}
    </ul>
  );
}

const CONNECTION_LABEL: Record<ConnectionState, string> = {
  connecting: "Connecting…",
  live: "Live",
  reconnecting: "Reconnecting…",
};

export function ConnectionBadge({ state }: { state: ConnectionState }) {
  return <span className={`conn ${state}`}>{CONNECTION_LABEL[state]}</span>;
}
