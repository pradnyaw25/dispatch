import { beforeEach, describe, expect, test } from "bun:test";
import { Store } from "../src/db/store";
import { WorkerPool, type WorkerSocket } from "../src/server/worker-pool";
import { RecordingReporter } from "./helpers";

const T0 = 1_700_000_000_000;

class FakeSocket implements WorkerSocket {
  readonly sent: string[] = [];
  closed: { code?: number; reason?: string } | null = null;
  send(data: string) { this.sent.push(data); }
  close(code?: number, reason?: string) { this.closed = { code, reason }; }
  messages(): Array<Record<string, unknown>> { return this.sent.map((s) => JSON.parse(s)); }
  last(): Record<string, unknown> | undefined { return this.messages().at(-1); }
}

let store: Store;
let reporter: RecordingReporter;
let pool: WorkerPool;
let changes: number;

beforeEach(() => {
  store = new Store(":memory:");
  reporter = new RecordingReporter();
  changes = 0;
  pool = new WorkerPool({ store, reporter, now: () => T0, onChange: () => changes++ });
});

const hello = (id: string, types: string[] = ["fake"], concurrency = 2, running: string[] = []) =>
  JSON.stringify({ type: "hello", id, types, concurrency, running });

/** Open a socket, say hello, return it. */
function connect(id: string, opts: { types?: string[]; concurrency?: number; running?: string[] } = {}) {
  const ws = new FakeSocket();
  pool.onOpen(ws);
  pool.onMessage(ws, hello(id, opts.types ?? ["fake"], opts.concurrency ?? 2, opts.running ?? []));
  return ws;
}

const newJob = (type = "fake") => store.insert({ type, payload: {} }, T0).job;

describe("WorkerPool registration", () => {
  test("a socket has no slots until it says hello", () => {
    const ws = new FakeSocket();
    pool.onOpen(ws);
    expect(pool.freeSlots()).toEqual([]);
    pool.onMessage(ws, hello("w1", ["fake", "resize"], 3));
    expect(pool.freeSlots().map((s) => [s.id, s.workerId, [...(s.types ?? [])]])).toEqual([
      ["w1:0", "w1", ["fake", "resize"]],
      ["w1:1", "w1", ["fake", "resize"]],
      ["w1:2", "w1", ["fake", "resize"]],
    ]);
    expect(reporter.of("slotFreed")).toHaveLength(1);
    expect(changes).toBe(1);
    expect(pool.workers()).toEqual([{ id: "w1", slots: 3, active: [] }]);
  });

  test("empty types means the slot takes any job", () => {
    connect("w1", { types: [] });
    expect(pool.freeSlots()[0]?.types).toBeUndefined();
  });

  test("a non-hello first message or malformed data closes the socket", () => {
    const ws = new FakeSocket();
    pool.onOpen(ws);
    pool.onMessage(ws, JSON.stringify({ type: "heartbeat", jobIds: [] }));
    expect(ws.closed?.code).toBe(1008);

    const ws2 = new FakeSocket();
    pool.onOpen(ws2);
    pool.onMessage(ws2, "{nope");
    expect(ws2.closed?.code).toBe(1008);

    const ws3 = connect("w3");
    pool.onMessage(ws3, hello("w3"));
    expect(ws3.closed?.reason).toMatch(/duplicate hello/);
  });

  test("messages from unknown sockets are ignored", () => {
    const ws = new FakeSocket();
    expect(() => pool.onMessage(ws, hello("ghost"))).not.toThrow();
    expect(pool.workers()).toEqual([]);
  });
});

describe("WorkerPool assignment and reports", () => {
  test("assign sends the job and occupies a slot; done frees it before succeed", () => {
    const ws = connect("w1");
    const job = newJob();
    const slot = pool.freeSlots()[0]!;
    pool.assign(slot, job);
    expect(ws.last()).toMatchObject({ type: "assign", job: { id: job.id } });
    expect(pool.freeSlots()).toHaveLength(1);
    expect(pool.workers()).toEqual([{ id: "w1", slots: 2, active: [job.id] }]);

    let freeAtSucceed = -1;
    reporter.onCall = (kind) => { if (kind === "succeed") freeAtSucceed = pool.freeSlots().length; };
    pool.onMessage(ws, JSON.stringify({ type: "done", jobId: job.id, result: 42 }));
    expect(reporter.of("succeed")).toEqual([{ kind: "succeed", args: [job.id, 42] }]);
    expect(freeAtSucceed).toBe(2);
  });

  test("failed, progress and log are forwarded for active jobs only", () => {
    const ws = connect("w1");
    const job = newJob();
    pool.assign(pool.freeSlots()[0]!, job);
    pool.onMessage(ws, JSON.stringify({ type: "progress", jobId: job.id, pct: 0.5, message: "half" }));
    pool.onMessage(ws, JSON.stringify({ type: "log", jobId: job.id, line: "hi" }));
    pool.onMessage(ws, JSON.stringify({ type: "progress", jobId: "stranger", pct: 0.5 }));
    pool.onMessage(ws, JSON.stringify({ type: "done", jobId: "stranger" }));
    pool.onMessage(ws, JSON.stringify({ type: "failed", jobId: job.id, error: "boom", retryable: true }));
    expect(reporter.calls.filter((c) => c.kind !== "slotFreed")).toEqual([
      { kind: "progress", args: [job.id, 0.5, "half"] },
      { kind: "log", args: [job.id, "hi"] },
      { kind: "fail", args: [job.id, "boom", true] },
    ]);
    expect(pool.freeSlots()).toHaveLength(2);
  });

  test("cancel is sent to the worker that owns the job", () => {
    const w1 = connect("w1");
    const w2 = connect("w2");
    const job = newJob();
    pool.assign(pool.freeSlots().find((s) => s.workerId === "w2")!, job);
    expect(pool.workers().find((w) => w.id === "w2")?.active).toEqual([job.id]);
    pool.cancel(job.id);
    pool.cancel("unknown");
    expect(w1.messages().filter((m) => m.type === "cancel")).toEqual([]);
    expect(w2.messages().filter((m) => m.type === "cancel")).toEqual([{ type: "cancel", jobId: job.id }]);
    // The slot is free immediately; the worker reports nothing for an aborted job.
    expect(pool.workers().find((w) => w.id === "w2")?.active).toEqual([]);
    expect(pool.freeSlots().filter((s) => s.workerId === "w2")).toHaveLength(2);
    // A late report for the cancelled job is ignored.
    pool.onMessage(w2, JSON.stringify({ type: "done", jobId: job.id, result: "late" }));
    expect(reporter.of("succeed")).toHaveLength(0);
  });

  test("heartbeats are accepted silently", () => {
    const ws = connect("w1");
    pool.onMessage(ws, JSON.stringify({ type: "heartbeat", jobIds: [] }));
    expect(ws.closed).toBeNull();
    expect(reporter.calls.filter((c) => c.kind !== "slotFreed")).toEqual([]);
  });
});

describe("WorkerPool disconnects", () => {
  test("closing a socket releases its active jobs and removes the worker", () => {
    const ws = connect("w1");
    const a = newJob();
    const b = newJob();
    const slots = pool.freeSlots();
    pool.assign(slots[0]!, a);
    pool.assign(slots[1]!, b);
    pool.onClose(ws);
    expect(reporter.of("release").map((c) => c.args)).toEqual([
      [a.id, "worker disconnected"],
      [b.id, "worker disconnected"],
    ]);
    expect(pool.workers()).toEqual([]);
    expect(pool.freeSlots()).toEqual([]);
    expect(changes).toBe(2);
    // A second close for the same socket is harmless.
    pool.onClose(ws);
    expect(reporter.of("release")).toHaveLength(2);
  });

  test("closing a socket that never said hello does nothing", () => {
    const ws = new FakeSocket();
    pool.onOpen(ws);
    pool.onClose(ws);
    expect(changes).toBe(0);
  });
});

describe("WorkerPool reconnect reconciliation", () => {
  test("a new connection with the same id replaces the old one", () => {
    const old = connect("w1");
    const a = newJob();
    pool.assign(pool.freeSlots()[0]!, a);

    const fresh = connect("w1", { running: [] });
    expect(old.closed?.code).toBe(1000);
    // The old socket's job was not in the new hello: released.
    expect(reporter.of("release").map((c) => c.args)).toEqual([[a.id, "worker reconnected without the job"]]);
    expect(pool.workers()).toEqual([{ id: "w1", slots: 2, active: [] }]);
    // The old socket's eventual close must not release anything again or remove the new worker.
    pool.onClose(old);
    expect(reporter.of("release")).toHaveLength(1);
    expect(pool.workers()).toHaveLength(1);
    expect(fresh.closed).toBeNull();
  });

  test("running jobs the store agrees on are adopted; others are told to cancel", () => {
    const mine = newJob();
    store.claim(mine.id, "w1", T0 + 15_000, T0); // running on w1 per the store
    const stale = newJob(); // still queued: the server requeued it while the worker was away
    const someoneElses = newJob();
    store.claim(someoneElses.id, "w2", T0 + 15_000, T0);

    const ws = connect("w1", { running: [mine.id, stale.id, someoneElses.id, "never-existed"] });
    expect(pool.workers()).toEqual([{ id: "w1", slots: 2, active: [mine.id] }]);
    expect(ws.messages().filter((m) => m.type === "cancel").map((m) => m.jobId)).toEqual([stale.id, someoneElses.id, "never-existed"]);
    expect(reporter.of("release")).toHaveLength(0);

    // The adopted job reports normally.
    pool.onMessage(ws, JSON.stringify({ type: "done", jobId: mine.id, result: "ok" }));
    expect(reporter.of("succeed")).toEqual([{ kind: "succeed", args: [mine.id, "ok"] }]);
  });

  test("adopted jobs carried across a replacement are not released", () => {
    const old = connect("w1");
    const a = newJob();
    store.claim(a.id, "w1", T0 + 15_000, T0);
    pool.assign(pool.freeSlots()[0]!, a);
    connect("w1", { running: [a.id] });
    expect(reporter.of("release")).toHaveLength(0);
    expect(pool.workers()[0]?.active).toEqual([a.id]);
    pool.onClose(old);
    expect(reporter.of("release")).toHaveLength(0);
  });
});
