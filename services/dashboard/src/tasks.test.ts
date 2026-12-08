import { PIPELINE, describeTask, stageIndex, upsertTask } from "./tasks";
import type { Task } from "./types";

const t = (id: string, created: string, updated: string, status: Task["status"] = "queued"): Task => ({
  id,
  document_id: "d",
  type: "summarize",
  params: {},
  status,
  attempts: 0,
  error: null,
  created_at: created,
  updated_at: updated,
});

describe("upsertTask", () => {
  it("adds new tasks newest-created first", () => {
    let list: Task[] = [];
    list = upsertTask(list, t("old", "2026-12-08T09:00:00Z", "2026-12-08T09:00:00Z"));
    list = upsertTask(list, t("new", "2026-12-08T10:00:00Z", "2026-12-08T10:00:00Z"));
    expect(list.map((x) => x.id)).toEqual(["new", "old"]);
  });

  it("applies a newer update", () => {
    const list = upsertTask([t("a", "2026-12-08T09:00:00Z", "2026-12-08T09:00:01Z")], t("a", "2026-12-08T09:00:00Z", "2026-12-08T09:00:05Z", "completed"));
    expect(list[0]?.status).toBe("completed");
  });

  it("ignores a stale update that arrives late (snapshot after a live event)", () => {
    const fresh = [t("a", "2026-12-08T09:00:00Z", "2026-12-08T09:00:09Z", "completed")];
    const after = upsertTask(fresh, t("a", "2026-12-08T09:00:00Z", "2026-12-08T09:00:02Z", "queued"));
    expect(after).toBe(fresh);
  });

  it("does not mutate the input list", () => {
    const list = [t("a", "2026-12-08T09:00:00Z", "2026-12-08T09:00:00Z")];
    upsertTask(list, t("b", "2026-12-08T10:00:00Z", "2026-12-08T10:00:00Z"));
    expect(list).toHaveLength(1);
  });
});

describe("stageIndex", () => {
  it("orders the happy path", () => {
    expect(PIPELINE.map(stageIndex)).toEqual([0, 1, 2, 3, 4, 5, 6]);
  });
  it("shows a retrying task at the indexing stage", () => {
    expect(stageIndex("retrying")).toBe(stageIndex("embedding"));
  });
});

describe("describeTask", () => {
  it("includes the question for Q&A and falls back when the document is unknown", () => {
    const qa = { ...t("a", "2026-12-08T09:00:00Z", "2026-12-08T09:00:00Z"), type: "qa" as const, params: { question: "Who?" } };
    expect(describeTask(qa, new Map([["d", "handbook.md"]]))).toBe("Q&A on handbook.md: Who?");
    expect(describeTask(qa, new Map())).toBe("Q&A on document: Who?");
  });
});
