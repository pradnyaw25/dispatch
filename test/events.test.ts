import { afterEach, describe, expect, test } from "bun:test";
import { Store, type Job } from "../src/db/store";
import { EventHub, frame, type EventHubOptions } from "../src/server/events";
import { FrameReader, parseFrame } from "./sse";

const T0 = 1_700_000_000_000;
let hub: EventHub;
let store: Store;

function setup(opts: Partial<EventHubOptions> = {}) {
  store = new Store(":memory:");
  hub = new EventHub({
    store,
    workers: () => [{ id: "local", slots: 2, active: [] }],
    heartbeatMs: 0,
    ...opts,
  });
  return hub;
}

afterEach(() => hub?.close());

const job = (overrides: Partial<Job> = {}): Job => ({
  ...store.insert({ type: "fake", payload: {} }, T0).job,
  ...overrides,
});

describe("frame", () => {
  test("encodes an SSE frame that parses back", () => {
    const text = new TextDecoder().decode(frame("job", { id: "x", n: 1 }));
    expect(text).toBe('event: job\ndata: {"id":"x","n":1}\n\n');
    expect(parseFrame(text.trimEnd())).toEqual({ event: "job", data: { id: "x", n: 1 } });
  });
});

describe("EventHub.subscribeAll", () => {
  test("sends a snapshot of jobs and workers first, then live events", async () => {
    setup();
    const a = job();
    const res = hub.subscribeAll();
    expect(res.headers.get("Content-Type")).toBe("text/event-stream");
    const reader = new FrameReader(res);

    const snap = await reader.next();
    expect(snap?.event).toBe("snapshot");
    expect((snap?.data as { jobs: Job[] }).jobs.map((j) => j.id)).toEqual([a.id]);
    expect((snap?.data as { workers: unknown[] }).workers).toEqual([{ id: "local", slots: 2, active: [] }]);
    expect(hub.subscriberCount()).toBe(1);

    hub.publish({ type: "job", job: { ...a, status: "running" } });
    hub.publish({ type: "log", jobId: a.id, line: "hello", at: T0 });
    expect((await reader.next())?.data).toMatchObject({ id: a.id, status: "running" });
    expect(await reader.next()).toEqual({ event: "log", data: { jobId: a.id, line: "hello", at: T0 } });
  });

  test("a client disconnect removes the subscriber", async () => {
    setup();
    const reader = new FrameReader(hub.subscribeAll());
    await reader.next();
    expect(hub.subscriberCount()).toBe(1);
    await reader.cancel();
    expect(hub.subscriberCount()).toBe(0);
  });

  test("a slow subscriber is dropped once it falls highWaterMark frames behind", async () => {
    setup({ highWaterMark: 3 });
    const a = job();
    const reader = new FrameReader(hub.subscribeAll());
    await reader.next(); // snapshot consumed; nothing else is read
    for (let i = 0; i < 10; i++) hub.publish({ type: "log", jobId: a.id, line: `l${i}`, at: T0 });
    expect(hub.subscriberCount()).toBe(0);
    // The stream was closed: whatever was buffered drains, then it ends.
    let last;
    let count = 0;
    while ((last = await reader.next()) !== undefined) count++;
    expect(count).toBeLessThanOrEqual(3);
  });

  test("close() ends every stream", async () => {
    setup();
    const r1 = new FrameReader(hub.subscribeAll());
    const r2 = new FrameReader(hub.subscribeAll());
    await r1.next();
    await r2.next();
    hub.close();
    expect(hub.subscriberCount()).toBe(0);
    expect(await r1.next()).toBeUndefined();
    expect(await r2.next()).toBeUndefined();
  });

  test("heartbeat comments reach subscribers", async () => {
    setup({ heartbeatMs: 5 });
    const reader = new FrameReader(hub.subscribeAll());
    await reader.next();
    const ping = await reader.until((f) => f.event === "comment");
    expect(ping.comment).toBe("ping");
  });
});

describe("EventHub.subscribeJob", () => {
  test("snapshot carries the job and its buffered logs; only that job's events follow", async () => {
    setup();
    const a = job();
    const b = job();
    hub.publish({ type: "log", jobId: a.id, line: "before connect", at: T0 });

    const res = hub.subscribeJob(a.id)!;
    const reader = new FrameReader(res);
    const snap = await reader.next();
    expect(snap?.event).toBe("snapshot");
    expect(snap?.data).toMatchObject({ job: { id: a.id }, logs: ["before connect"] });

    hub.publish({ type: "job", job: { ...b, status: "running" } });
    hub.publish({ type: "log", jobId: b.id, line: "b noise", at: T0 });
    hub.publish({ type: "log", jobId: a.id, line: "a line", at: T0 });
    hub.publish({ type: "job", job: { ...a, status: "succeeded" } });

    expect(await reader.next()).toEqual({ event: "log", data: { jobId: a.id, line: "a line", at: T0 } });
    expect((await reader.next())?.data).toMatchObject({ id: a.id, status: "succeeded" });
  });

  test("returns undefined for an unknown job", () => {
    setup();
    expect(hub.subscribeJob("nope")).toBeUndefined();
  });
});

describe("EventHub log buffer", () => {
  test("keeps only the newest maxLogLines per job", () => {
    setup({ maxLogLines: 3 });
    for (let i = 1; i <= 5; i++) hub.publish({ type: "log", jobId: "j", line: `l${i}`, at: T0 });
    expect(hub.logsFor("j")).toEqual(["l3", "l4", "l5"]);
    expect(hub.logsFor("unknown")).toEqual([]);
  });

  test("evicts the oldest job's logs past maxLogJobs", () => {
    setup({ maxLogJobs: 2 });
    hub.publish({ type: "log", jobId: "j1", line: "a", at: T0 });
    hub.publish({ type: "log", jobId: "j2", line: "b", at: T0 });
    hub.publish({ type: "log", jobId: "j3", line: "c", at: T0 });
    expect(hub.logsFor("j1")).toEqual([]);
    expect(hub.logsFor("j2")).toEqual(["b"]);
    expect(hub.logsFor("j3")).toEqual(["c"]);
  });
});
