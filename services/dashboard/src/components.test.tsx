import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import * as api from "./api";
import { ApiError } from "./api";
import { Pipeline, ResultView, SubmitForm, TaskList } from "./components";
import type { Doc, Task } from "./types";

vi.mock("./api", async (orig) => ({ ...(await orig<typeof import("./api")>()), createTask: vi.fn(), getResult: vi.fn() }));

const doc: Doc = { id: "d1", filename: "handbook.md", content_type: "text/markdown", size_bytes: 10, sha256: "x", created_at: "" };
const task = (over: Partial<Task>): Task => ({
  id: "t1", document_id: "d1", type: "summarize", params: {}, status: "queued", attempts: 0, error: null,
  created_at: "2026-12-08T09:00:00Z", updated_at: "2026-12-08T09:00:00Z", ...over,
});

beforeEach(() => vi.clearAllMocks());

describe("SubmitForm", () => {
  it("requires a question for Q&A", async () => {
    render(<SubmitForm token="t" docs={[doc]} onCreated={() => {}} />);
    await userEvent.selectOptions(screen.getByLabelText("Task"), "qa");
    expect(screen.getByRole("button", { name: "Submit" })).toBeDisabled();
    await userEvent.type(screen.getByLabelText("Question"), "Who approves refunds?");
    expect(screen.getByRole("button", { name: "Submit" })).toBeEnabled();
  });

  it("is disabled until a document exists", () => {
    render(<SubmitForm token="t" docs={[]} onCreated={() => {}} />);
    expect(screen.getByRole("button", { name: "Submit" })).toBeDisabled();
  });

  it("reuses the same Idempotency-Key when a failed submit is retried, then rotates it", async () => {
    const create = vi.mocked(api.createTask);
    create.mockRejectedValueOnce(new ApiError("Cannot reach the server", 0)).mockResolvedValue(task({}));
    const created = vi.fn();
    render(<SubmitForm token="t" docs={[doc]} onCreated={created} />);

    await userEvent.click(screen.getByRole("button", { name: "Submit" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Cannot reach the server");
    await userEvent.click(screen.getByRole("button", { name: "Submit" }));
    await waitFor(() => expect(created).toHaveBeenCalledTimes(1));
    await userEvent.click(screen.getByRole("button", { name: "Submit" }));
    await waitFor(() => expect(create).toHaveBeenCalledTimes(3));

    const keys = create.mock.calls.map((c) => c[2]);
    expect(keys[0]).toBe(keys[1]); // retry after a failure: same key, so the gateway dedupes
    expect(keys[2]).not.toBe(keys[1]); // a new task after success: a new key
  });

  it("shows the rate-limit message from a 429", async () => {
    vi.mocked(api.createTask).mockRejectedValue(new ApiError("Rate limit exceeded", 429, 30));
    render(<SubmitForm token="t" docs={[doc]} onCreated={() => {}} />);
    await userEvent.click(screen.getByRole("button", { name: "Submit" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Try again in 30s");
  });
});

describe("TaskList", () => {
  it("shows an empty state", () => {
    render(<TaskList token="t" tasks={[]} docs={[]} />);
    expect(screen.getByText(/No tasks yet/)).toBeInTheDocument();
  });

  it("labels each status and explains a retry", () => {
    render(
      <TaskList
        token="t"
        docs={[doc]}
        tasks={[task({ id: "a", status: "retrying", attempts: 2 }), task({ id: "b", status: "dead_lettered", error: "retries exhausted after 6 attempts" })]}
      />,
    );
    expect(screen.getByText("Retrying")).toBeInTheDocument();
    expect(screen.getByText(/Attempt 3/)).toBeInTheDocument();
    expect(screen.getByText("Failed (dead-lettered)")).toBeInTheDocument();
    expect(screen.getByText("retries exhausted after 6 attempts")).toBeInTheDocument();
  });

  it("loads a result only after the user opens it", async () => {
    vi.mocked(api.getResult).mockResolvedValue({ answer: "Fifteen minutes.", model: "llama3.2:3b", cache_hit: true, timings_ms: { cache: 4 } });
    render(<TaskList token="t" docs={[doc]} tasks={[task({ status: "completed", type: "qa", params: { question: "SLA?" } })]} />);
    expect(api.getResult).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole("button", { name: "View result" }));
    expect(await screen.findByText("Fifteen minutes.")).toBeInTheDocument();
    expect(screen.getByText("served from cache")).toBeInTheDocument();
  });
});

describe("Pipeline", () => {
  it("marks completed stages and the current one", () => {
    const { container } = render(<Pipeline status="embedding" />);
    expect(container.querySelectorAll(".step.done")).toHaveLength(4);
    expect(container.querySelectorAll(".step.current")).toHaveLength(1);
  });
  it("marks every stage done when completed and none when dead-lettered", () => {
    expect(render(<Pipeline status="completed" />).container.querySelectorAll(".step.done")).toHaveLength(7);
    expect(render(<Pipeline status="dead_lettered" />).container.querySelectorAll(".step.done")).toHaveLength(0);
  });
});

describe("ResultView", () => {
  it("flags answers produced by the fallback model and lists cited passages", async () => {
    vi.mocked(api.getResult).mockResolvedValue({ answer: "A.", llm_fallback_used: true, sources: [{ text: "passage one" }] });
    render(<ResultView token="t" task={task({ status: "completed" })} />);
    expect(await screen.findByText("fallback model")).toBeInTheDocument();
    expect(screen.getByText("1 cited passages")).toBeInTheDocument();
  });
  it("shows an error when the result cannot be loaded", async () => {
    vi.mocked(api.getResult).mockRejectedValue(new ApiError("Task is queued; no result yet", 409));
    render(<ResultView token="t" task={task({})} />);
    expect(await screen.findByRole("alert")).toHaveTextContent("no result yet");
  });
});
