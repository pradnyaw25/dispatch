/**
 * End to end over a real WebSocket: Bun.serve with the WorkerPool on one
 * side, WorkerClient instances in this same process on the other.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { Store, type Job } from "../src/db/store";
import { VirtualClock } from "../src/scheduler/clock";
import { FifoPolicy } from "../src/scheduler/policies/fifo";
import { Scheduler } from "../src/scheduler/scheduler";
import type { Reporter } from "../src/scheduler/types";
import { createApp } from "../src/server/app";
import { EventHub } from "../src/server/events";
import { WorkerPool } from "../src/server/worker-pool";
import { WorkerClient } from "../src/worker/client";
import { abortableSleep, defaultHandlers, type Handler } from "../src/worker/handlers";
import { waitFor } from "./helpers";
import { FrameReader } from "./sse";

const T0 = 1_700_000_000_000;
const TOKEN = "secret-token";

let server: ReturnType<typeof Bun.serve>;
let store: Store;
let scheduler: Scheduler;
let pool: WorkerPool;
let hub: EventHub;
let base: string;
let wsUrl: string;
const clients: WorkerClient[] = [];
const seen: Job[] = [];

beforeAll(() => {
  store = new Store(":memory:");
  const clock = new VirtualClock(T0);
  const reporter: Reporter = {
    progress: (id, pct, m) => scheduler.progress(id, pct, m),
    succeed: (id, r) => scheduler.succeed(id, r),
    fail: (id, e, retryable) => scheduler.fail(id, e, retryable),
    log: (id, line) => scheduler.log(id, line),
    release: (id, reason) => scheduler.release(id, reason),
    slotFreed: () => scheduler.slotFreed(),
  };
  pool = new WorkerPool({ store, reporter, now: () => clock.now(), onChange: () => hub.publishWorkers() });
  scheduler = new Scheduler({ store, clock, policy: new FifoPolicy(), executor: pool, random: () => 0 });
  scheduler.subscribe((ev) => { if (ev.type === "job") seen.push(ev.job); });
  const workers = () => pool.workers();
  hub = new EventHub({ store, workers, heartbeatMs: 0 });
  hub.attach(scheduler);
  const app = createApp({ store, scheduler, hub, workers, pool, workerToken: TOKEN });
  server = Bun.serve({ port: 0, fetch: app.fetch, websocket: app.websocket });
  base = server.url.origin;
  wsUrl = `ws://localhost:${server.port}/worker`;
});

afterAll(() => {
  for (const c of clients) c.stop();
  scheduler.stop();
  hub.close();
  server.stop(true);
});

const instant = () => Promise.resolve();

function startClient(id: string, extra: Partial<ConstructorParameters<typeof WorkerClient>[0]> = {}) {
  const client = new WorkerClient({
    url: wsUrl, id, token: TOKEN, concurrency: 2, handlers: defaultHandlers,
    sleep: instant, random: () => 1, heartbeatMs: 0, reconnectBaseMs: 20, reconnectMaxMs: 50,
    ...extra,
  });
  clients.push(client);
  client.start();
  return client;
}

const submit = async (body: unknown) => {
  const res = await fetch(`${base}/jobs`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  return ((await res.json()) as { id: string }).id;
};

describe("worker WebSocket upgrade", () => {
  test("rejects a missing or wrong token with 401, and a non-upgrade request with 400", async () => {
    expect((await fetch(`${base}/worker`)).status).toBe(401);
    expect((await fetch(`${base}/worker`, { headers: { Authorization: "Bearer nope" } })).status).toBe(401);
    expect((await fetch(`${base}/worker?token=nope`)).status).toBe(401);
    expect((await fetch(`${base}/worker`, { headers: { Authorization: `Bearer ${TOKEN}` } })).status).toBe(400);
    expect((await fetch(`${base}/worker?token=${TOKEN}`)).status).toBe(400);
  });

  test("a client with a bad token never registers", async () => {
    const bad = new WorkerClient({ url: wsUrl, id: "bad", token: "nope", concurrency: 1, handlers: defaultHandlers, heartbeatMs: 0, reconnectBaseMs: 1_000_000 });
    bad.start();
    await Bun.sleep(100);
    expect(pool.workers().find((w) => w.id === "bad")).toBeUndefined();
    bad.stop();
  });
});

describe("jobs over a real worker connection", () => {
  test("a worker connects, appears in the workers panel, and runs jobs to success", async () => {
    const reader = new FrameReader(await fetch(`${base}/events`));
    expect((await reader.next())?.event).toBe("snapshot");

    const w1 = startClient("w1");
    await w1.whenConnected();
    await waitFor(() => pool.workers().find((w) => w.id === "w1"), 2000, "w1 registered");
    const workersEvent = await reader.until((f) => f.event === "workers");
    expect(workersEvent.data).toEqual([{ id: "w1", slots: 2, active: [] }]);

    const ids = await Promise.all([1, 2, 3, 4, 5].map(() => submit({ type: "fake", payload: { steps: 3 } })));
    await waitFor(() => ids.every((id) => store.get(id)?.status === "succeeded"), 3000, "all five succeeded");

    // Every job ran on w1 and reported progress and logs through the socket.
    for (const id of ids) {
      expect(seen.some((j) => j.id === id && j.status === "running" && j.workerId === "w1")).toBe(true);
      expect(seen.some((j) => j.id === id && j.status === "running" && j.progress > 0 && j.progress < 1)).toBe(true);
      expect(hub.logsFor(id).length).toBeGreaterThan(0);
      expect(store.get(id)?.result).toEqual({ steps: 3, stepMs: 500 });
    }
    expect(w1.activeJobIds()).toEqual([]);
    expect(pool.workers()).toEqual([{ id: "w1", slots: 2, active: [] }]);
    await reader.cancel();
  });

  test("a worker that only handles some types only receives those", async () => {
    const slow: Handler = async (_job, ctx) => { await ctx.sleep(10); return "slow done"; };
    const w2 = startClient("w2", { types: ["slow"], handlers: { slow } });
    await w2.whenConnected();
    await waitFor(() => pool.workers().find((w) => w.id === "w2"), 2000, "w2 registered");

    const fakeId = await submit({ type: "fake", payload: { steps: 1 } });
    const slowId = await submit({ type: "slow" });
    await waitFor(() => store.get(fakeId)?.status === "succeeded" && store.get(slowId)?.status === "succeeded", 3000, "both done");
    expect(seen.find((j) => j.id === slowId && j.status === "running")?.workerId).toBe("w2");
    expect(seen.find((j) => j.id === fakeId && j.status === "running")?.workerId).toBe("w1");
    expect(store.get(slowId)?.result).toBe("slow done");
    w2.stop();
    await waitFor(() => !pool.workers().some((w) => w.id === "w2"), 2000, "w2 gone");
  });

  test("cancelling over HTTP aborts the job on the worker", async () => {
    const blocker: Handler = async (_job, ctx) => { await ctx.sleep(60_000); return "never"; };
    const w3 = startClient("w3", { types: ["block"], handlers: { block: blocker }, sleep: abortableSleep });
    await w3.whenConnected();
    await waitFor(() => pool.workers().find((w) => w.id === "w3"), 2000, "w3 registered");

    const id = await submit({ type: "block" });
    await waitFor(() => w3.activeJobIds().includes(id), 2000, "job running on w3");
    const res = await fetch(`${base}/jobs/${id}/cancel`, { method: "POST" });
    expect(res.status).toBe(200);
    await waitFor(() => !w3.activeJobIds().includes(id), 2000, "worker aborted the job");
    expect(store.get(id)?.status).toBe("cancelled");
    await waitFor(() => pool.workers().find((w) => w.id === "w3")?.active.length === 0, 2000, "slot freed");
    w3.stop();
  });

  test("a worker disconnecting mid-job releases the job, and a new worker picks it up", async () => {
    const blocker: Handler = async (_job, ctx) => { await ctx.sleep(60_000); return "never"; };
    const w4 = startClient("w4", { types: ["hold"], handlers: { hold: blocker }, sleep: abortableSleep });
    await w4.whenConnected();
    await waitFor(() => pool.workers().find((w) => w.id === "w4"), 2000, "w4 registered");

    const id = await submit({ type: "hold" });
    await waitFor(() => store.get(id)?.status === "running" && store.get(id)?.workerId === "w4", 2000, "running on w4");

    w4.stop({ abortJobs: false });
    const released = await waitFor(() => { const j = store.get(id); return j?.status === "queued" ? j : undefined; }, 2000, "released");
    expect(released.error).toBe("worker disconnected");
    expect(released.attempts).toBe(1);
    expect(pool.workers().find((w) => w.id === "w4")).toBeUndefined();

    const w5 = startClient("w5", { types: ["hold"], handlers: { hold: async () => "picked up" } });
    await w5.whenConnected();
    await waitFor(() => store.get(id)?.status === "succeeded", 3000, "re-run on w5");
    expect(store.get(id)?.attempts).toBe(2);
    expect(store.get(id)?.result).toBe("picked up");
    w5.stop();
  });

  test("a replaced connection releases the job; the real worker reconnects, drops the stale run, and re-runs it", async () => {
    let calls = 0;
    const keep: Handler = async (_job, ctx) => {
      calls++;
      if (calls === 1) {
        await ctx.sleep(60_000); // the first run blocks until the server cancels it
        return "never";
      }
      return "second run";
    };
    const w6 = startClient("w6", { types: ["keep"], handlers: { keep }, sleep: abortableSleep });
    await w6.whenConnected();
    await waitFor(() => pool.workers().find((w) => w.id === "w6"), 2000, "w6 registered");
    const id = await submit({ type: "keep" });
    await waitFor(() => w6.activeJobIds().includes(id), 2000, "running on w6");

    // A second connection claiming to be w6 (a reconnect racing its own close,
    // or a misconfigured second process) bumps the first socket off. Its hello
    // lists no running jobs, so the server releases the job it had given w6.
    const impostor = new WorkerClient({
      url: wsUrl, id: "w6", token: TOKEN, concurrency: 1, types: ["nothing-matches"], handlers: {},
      heartbeatMs: 0, reconnectBaseMs: 1_000_000,
    });
    impostor.start();
    await impostor.whenConnected();

    // The real w6 reconnects, says it is still running the job, is told to
    // cancel that run because the store no longer agrees, and then receives
    // the job again through a fresh assign.
    await waitFor(() => store.get(id)?.status === "succeeded", 4000, "re-run after reconnect");
    expect(store.get(id)?.result).toBe("second run");
    expect(store.get(id)?.attempts).toBe(2);
    expect(calls).toBe(2);
    expect(seen.some((j) => j.id === id && j.status === "queued" && j.error === "worker reconnected without the job")).toBe(true);
    impostor.stop();
    w6.stop();
  });
});
