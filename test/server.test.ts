import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { Store, type Job } from "../src/db/store";
import { VirtualClock } from "../src/scheduler/clock";
import { FifoPolicy } from "../src/scheduler/policies/fifo";
import { Scheduler } from "../src/scheduler/scheduler";
import type { Reporter } from "../src/scheduler/types";
import { createApp, parseJobInput } from "../src/server/app";
import { EventHub } from "../src/server/events";
import { defaultHandlers } from "../src/worker/handlers";
import { LocalRunner } from "../src/worker/local-runner";
import { FrameReader } from "./sse";

const T0 = 1_700_000_000_000;

let server: ReturnType<typeof Bun.serve>;
let store: Store;
let hub: EventHub;
let base: string;

beforeAll(() => {
  store = new Store(":memory:");
  const clock = new VirtualClock(T0);
  let scheduler: Scheduler;
  const reporter: Reporter = {
    progress: (id, pct, m) => scheduler.progress(id, pct, m),
    succeed: (id, r) => scheduler.succeed(id, r),
    fail: (id, e, retryable) => scheduler.fail(id, e, retryable),
    log: (id, line) => scheduler.log(id, line),
  release: (id, reason) => scheduler.release(id, reason),
    slotFreed: () => scheduler.slotFreed(),
  };
  // Instant sleep and random=1: every fake job completes successfully on microtasks.
  const runner = new LocalRunner({ slots: 2, handlers: defaultHandlers, reporter, sleep: () => Promise.resolve(), random: () => 1 });
  scheduler = new Scheduler({ store, clock, policy: new FifoPolicy(), executor: runner, random: () => 0 });
  const workers = () => [{ id: runner.workerId, slots: runner.slots.length, active: runner.activeJobIds() }];
  hub = new EventHub({ store, workers, heartbeatMs: 0 });
  hub.attach(scheduler);
  const app = createApp({ store, scheduler, hub, workers });
  server = Bun.serve({ port: 0, fetch: app.fetch, websocket: app.websocket });
  base = server.url.origin;
});

afterAll(() => {
  hub.close();
  server.stop(true);
});

const post = (path: string, body?: unknown, headers: Record<string, string> = {}) =>
  fetch(base + path, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });

const untilTerminal = async (id: string): Promise<Job> => {
  const reader = new FrameReader(await fetch(`${base}/jobs/${id}/events`));
  const snap = await reader.next();
  const job = (snap!.data as { job: Job }).job;
  if (job.status !== "queued" && job.status !== "running") {
    await reader.cancel();
    return job;
  }
  const f = await reader.until((fr) => fr.event === "job" && !["queued", "running"].includes((fr.data as Job).status));
  await reader.cancel();
  return f.data as Job;
};

describe("parseJobInput", () => {
  test("accepts a full valid body and applies defaults", () => {
    const r = parseJobInput({ type: "fake", payload: { steps: 2 }, queue: "bulk", priority: 3, maxAttempts: 5, resources: { cpu: 1 } }, "k");
    expect(r).toEqual({
      ok: true,
      input: { type: "fake", payload: { steps: 2 }, queue: "bulk", priority: 3, maxAttempts: 5, resources: { cpu: 1 }, dedupeKey: "k" },
    });
    expect(parseJobInput({ type: "fake" })).toEqual({ ok: true, input: { type: "fake", payload: {} } });
  });

  test("rejects bad shapes with a specific message", () => {
    const err = (body: unknown) => (parseJobInput(body) as { error: string }).error;
    expect(err(null)).toMatch(/object/);
    expect(err([])).toMatch(/object/);
    expect(err({})).toBe("type is required");
    expect(err({ type: "fake", priority: 1.5 })).toMatch(/priority/);
    expect(err({ type: "fake", maxAttempts: 0 })).toMatch(/maxAttempts/);
    expect(err({ type: "fake", resources: { cpu: "two" } })).toMatch(/resources\.cpu/);
    expect(err({ type: "fake", dependsOn: ["x"] })).toMatch(/dependsOn/);
  });
});

describe("HTTP /jobs", () => {
  test("POST creates a job (201) and GET lists it", async () => {
    const res = await post("/jobs", { type: "fake", payload: { steps: 1 } });
    expect(res.status).toBe(201);
    const { id } = (await res.json()) as { id: string };
    expect(typeof id).toBe("string");

    const list = (await (await fetch(`${base}/jobs`)).json()) as { jobs: Job[] };
    expect(list.jobs.some((j) => j.id === id)).toBe(true);

    const one = (await (await fetch(`${base}/jobs/${id}`)).json()) as { job: Job };
    expect(one.job.id).toBe(id);
    expect((await untilTerminal(id)).status).toBe("succeeded");
  });

  test("Idempotency-Key makes a repeated POST return the same id with 200", async () => {
    const h = { "Idempotency-Key": "order-42" };
    const first = await post("/jobs", { type: "fake" }, h);
    const second = await post("/jobs", { type: "fake" }, h);
    expect(first.status).toBe(201);
    expect(second.status).toBe(200);
    expect(await second.json()).toEqual(await first.json());
  });

  test("validation failures are 400 with an error message", async () => {
    expect((await post("/jobs", {})).status).toBe(400);
    expect(await (await post("/jobs", {})).json()).toEqual({ error: "type is required" });
    expect((await post("/jobs", { type: "fake", dependsOn: ["a"] })).status).toBe(400);
    const bad = await fetch(`${base}/jobs`, { method: "POST", body: "{not json" });
    expect(bad.status).toBe(400);
  });

  test("GET /jobs?status= filters and rejects unknown statuses", async () => {
    const res = await post("/jobs", { type: "fake" });
    const { id } = (await res.json()) as { id: string };
    await untilTerminal(id);
    const ok = (await (await fetch(`${base}/jobs?status=succeeded`)).json()) as { jobs: Job[] };
    expect(ok.jobs.every((j) => j.status === "succeeded")).toBe(true);
    expect(ok.jobs.some((j) => j.id === id)).toBe(true);
    expect((await fetch(`${base}/jobs?status=bogus`)).status).toBe(400);
  });

  test("unknown routes and methods", async () => {
    expect((await fetch(`${base}/nope`)).status).toBe(404);
    expect((await fetch(`${base}/jobs/does-not-exist`)).status).toBe(404);
    expect((await fetch(`${base}/jobs`, { method: "DELETE" })).status).toBe(405);
  });
});

describe("HTTP cancel", () => {
  test("cancelling a queued job returns it as cancelled", async () => {
    // A far-future runAfter keeps it queued so the cancel is deterministic.
    const res = await post("/jobs", { type: "fake", runAfter: T0 + 60_000 });
    const { id } = (await res.json()) as { id: string };
    const cancel = await post(`/jobs/${id}/cancel`);
    expect(cancel.status).toBe(200);
    expect(((await cancel.json()) as { job: Job }).job.status).toBe("cancelled");
  });

  test("404 for unknown, 409 for already finished", async () => {
    expect((await post("/jobs/nope/cancel")).status).toBe(404);
    const { id } = (await (await post("/jobs", { type: "fake" })).json()) as { id: string };
    await untilTerminal(id);
    expect((await post(`/jobs/${id}/cancel`)).status).toBe(409);
  });
});

describe("SSE", () => {
  test("/events starts with a snapshot and streams job and log events to success", async () => {
    const reader = new FrameReader(await fetch(`${base}/events`));
    const snap = await reader.next();
    expect(snap?.event).toBe("snapshot");
    expect(snap?.data).toMatchObject({ workers: [{ id: "local", slots: 2 }] });
    expect(Array.isArray((snap?.data as { jobs: Job[] }).jobs)).toBe(true);

    const { id } = (await (await post("/jobs", { type: "fake", payload: { steps: 2 } })).json()) as { id: string };
    const seen: string[] = [];
    let sawLog = false;
    for (;;) {
      const f = await reader.next();
      if (!f) throw new Error("stream ended");
      if (f.event === "log" && (f.data as { jobId: string }).jobId === id) sawLog = true;
      if (f.event === "job" && (f.data as Job).id === id) {
        seen.push((f.data as Job).status);
        if ((f.data as Job).status === "succeeded") break;
      }
    }
    await reader.cancel();
    expect(seen[0]).toBe("queued");
    expect(seen.at(-1)).toBe("succeeded");
    expect(seen).toContain("running");
    expect(sawLog).toBe(true);
  });

  test("/jobs/:id/events snapshot includes buffered logs and ignores other jobs", async () => {
    const { id } = (await (await post("/jobs", { type: "fake", payload: { steps: 1 } })).json()) as { id: string };
    await untilTerminal(id);
    const reader = new FrameReader(await fetch(`${base}/jobs/${id}/events`));
    const snap = await reader.next();
    const data = snap?.data as { job: Job; logs: string[] };
    expect(data.job.id).toBe(id);
    expect(data.job.status).toBe("succeeded");
    expect(data.logs.length).toBeGreaterThan(0);
    expect(data.logs[0]).toMatch(/starting 1 steps/);
    await reader.cancel();
    expect((await fetch(`${base}/jobs/nope/events`)).status).toBe(404);
  });

  test("/workers reports the runner", async () => {
    const res = (await (await fetch(`${base}/workers`)).json()) as { workers: unknown[] };
    expect(res.workers).toEqual([{ id: "local", slots: 2, active: [] }]);
  });
});
