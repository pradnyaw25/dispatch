import { beforeEach, describe, expect, test } from "bun:test";
import { Store } from "../src/db/store";

let store: Store;
const T0 = 1_700_000_000_000;

beforeEach(() => {
  store = new Store(":memory:");
});

const submit = (now: number, extra: Parameters<Store["insert"]>[0] = { type: "fake", payload: {} }) =>
  store.insert(extra, now).job;

describe("Store.insert", () => {
  test("stores the job as queued with timestamps and parsed payload", () => {
    const { job, created } = store.insert(
      { type: "fake", payload: { steps: 3 }, resources: { cpu: 2 }, priority: 5, queue: "bulk" },
      T0,
    );
    expect(created).toBe(true);
    expect(job.status).toBe("queued");
    expect(job.payload).toEqual({ steps: 3 });
    expect(job.resources).toEqual({ cpu: 2 });
    expect(job.priority).toBe(5);
    expect(job.queue).toBe("bulk");
    expect(job.createdAt).toBe(T0);
    expect(job.queuedAt).toBe(T0);
    expect(job.updatedAt).toBe(T0);
    expect(job.runAfter).toBe(0);
    expect(job.attempts).toBe(0);
    expect(job.maxAttempts).toBe(3);
    expect(store.get(job.id)).toEqual(job);
  });

  test("the same dedupeKey twice returns the existing job", () => {
    const a = store.insert({ type: "fake", payload: 1, dedupeKey: "k1" }, T0);
    const b = store.insert({ type: "fake", payload: 2, dedupeKey: "k1" }, T0 + 10);
    expect(a.created).toBe(true);
    expect(b.created).toBe(false);
    expect(b.job.id).toBe(a.job.id);
    expect(b.job.payload).toBe(1);
    expect(store.list()).toHaveLength(1);
  });

  test("jobs without a dedupeKey never collide", () => {
    submit(T0);
    submit(T0);
    expect(store.list()).toHaveLength(2);
  });
});

describe("Store.loadReady", () => {
  test("returns queued jobs whose run_after has passed, oldest first", () => {
    const b = submit(T0 + 2);
    const a = submit(T0 + 1);
    const ready = store.loadReady(T0 + 10);
    expect(ready.map((j) => j.id)).toEqual([a.id, b.id]);
  });

  test("excludes jobs whose run_after is in the future until now passes it", () => {
    const job = submit(T0, { type: "fake", payload: {}, runAfter: T0 + 1000 });
    expect(store.loadReady(T0 + 999)).toHaveLength(0);
    expect(store.loadReady(T0 + 1000).map((j) => j.id)).toEqual([job.id]);
  });

  test("respects the limit", () => {
    submit(T0);
    submit(T0 + 1);
    submit(T0 + 2);
    expect(store.loadReady(T0 + 10, 2)).toHaveLength(2);
  });
});

describe("Store.claim", () => {
  test("claims once; a second claim returns undefined", () => {
    const job = submit(T0);
    const claimed = store.claim(job.id, "w1", T0 + 15_000, T0 + 1);
    expect(claimed?.status).toBe("running");
    expect(claimed?.workerId).toBe("w1");
    expect(claimed?.leaseUntil).toBe(T0 + 15_000);
    expect(claimed?.attempts).toBe(1);
    expect(store.claim(job.id, "w2", T0 + 15_000, T0 + 2)).toBeUndefined();
    expect(store.loadReady(T0 + 10)).toHaveLength(0);
  });

  test("a cancelled job cannot be claimed", () => {
    const job = submit(T0);
    expect(store.cancel(job.id, T0 + 1)?.previousStatus).toBe("queued");
    expect(store.claim(job.id, "w1", T0 + 15_000, T0 + 2)).toBeUndefined();
  });
});

describe("Store progress and completion", () => {
  test("progress updates only apply to running jobs; message is kept when omitted", () => {
    const job = submit(T0);
    store.updateProgress({ id: job.id, pct: 0.5, message: "ignored while queued" }, T0 + 1);
    expect(store.get(job.id)?.progress).toBe(0);

    store.claim(job.id, "w1", T0 + 15_000, T0 + 2);
    store.updateProgress({ id: job.id, pct: 0.25, message: "step 1" }, T0 + 3);
    store.updateProgress({ id: job.id, pct: 0.5 }, T0 + 4);
    const after = store.get(job.id);
    expect(after?.progress).toBe(0.5);
    expect(after?.message).toBe("step 1");
    expect(after?.updatedAt).toBe(T0 + 4);
  });

  test("flushProgress applies a batch", () => {
    const a = submit(T0);
    const b = submit(T0);
    store.claim(a.id, "w1", T0 + 15_000, T0);
    store.claim(b.id, "w1", T0 + 15_000, T0);
    store.flushProgress([{ id: a.id, pct: 0.1 }, { id: b.id, pct: 0.9, message: "nearly" }], T0 + 5);
    expect(store.get(a.id)?.progress).toBe(0.1);
    expect(store.get(b.id)?.progress).toBe(0.9);
    expect(store.get(b.id)?.message).toBe("nearly");
  });

  test("succeed records the result and clears the worker and any earlier error", () => {
    const job = submit(T0);
    store.claim(job.id, "w1", T0 + 15_000, T0);
    store.requeue(job.id, T0, "worker disconnected", T0 + 1);
    store.claim(job.id, "w2", T0 + 15_000, T0 + 2);
    const done = store.succeed(job.id, { out: 42 }, T0 + 100);
    expect(done?.status).toBe("succeeded");
    expect(done?.result).toEqual({ out: 42 });
    expect(done?.error).toBeNull();
    expect(done?.progress).toBe(1);
    expect(done?.workerId).toBeNull();
    expect(done?.leaseUntil).toBeNull();
  });

  test("succeed and fail return undefined when the job is not running", () => {
    const job = submit(T0);
    expect(store.succeed(job.id, null, T0)).toBeUndefined();
    expect(store.fail(job.id, "boom", T0)).toBeUndefined();
    store.claim(job.id, "w1", T0 + 15_000, T0);
    store.cancel(job.id, T0 + 1);
    expect(store.succeed(job.id, null, T0 + 2)).toBeUndefined();
  });

  test("fail records the error", () => {
    const job = submit(T0);
    store.claim(job.id, "w1", T0 + 15_000, T0);
    const failed = store.fail(job.id, "boom", T0 + 1);
    expect(failed?.status).toBe("failed");
    expect(failed?.error).toBe("boom");
  });
});

describe("Store.requeue", () => {
  test("makes a running job claimable again at run_after, keeping attempts", () => {
    const job = submit(T0);
    store.claim(job.id, "w1", T0 + 15_000, T0);
    const requeued = store.requeue(job.id, T0 + 2000, "transient", T0 + 10);
    expect(requeued?.status).toBe("queued");
    expect(requeued?.attempts).toBe(1);
    expect(requeued?.error).toBe("transient");
    expect(requeued?.progress).toBe(0);
    expect(requeued?.queuedAt).toBe(T0 + 10);

    expect(store.loadReady(T0 + 1999)).toHaveLength(0);
    expect(store.loadReady(T0 + 2000)).toHaveLength(1);
    const again = store.claim(job.id, "w2", T0 + 20_000, T0 + 2000);
    expect(again?.attempts).toBe(2);
  });
});

describe("Store.cancel", () => {
  test("reports the previous status of a running job", () => {
    const job = submit(T0);
    store.claim(job.id, "w1", T0 + 15_000, T0);
    const result = store.cancel(job.id, T0 + 1);
    expect(result?.previousStatus).toBe("running");
    expect(result?.job.status).toBe("cancelled");
    expect(result?.job.workerId).toBeNull();
  });

  test("returns undefined for terminal or unknown jobs", () => {
    const job = submit(T0);
    store.claim(job.id, "w1", T0 + 15_000, T0);
    store.succeed(job.id, null, T0 + 1);
    expect(store.cancel(job.id, T0 + 2)).toBeUndefined();
    expect(store.cancel("nope", T0 + 2)).toBeUndefined();
  });
});

describe("Store.nextRunAfter", () => {
  test("returns the earliest future run_after among queued jobs, else null", () => {
    expect(store.nextRunAfter(T0)).toBeNull();
    submit(T0); // run_after 0: already due, not "future"
    expect(store.nextRunAfter(T0)).toBeNull();
    submit(T0, { type: "fake", payload: {}, runAfter: T0 + 5000 });
    const soon = submit(T0, { type: "fake", payload: {}, runAfter: T0 + 1000 });
    expect(store.nextRunAfter(T0)).toBe(T0 + 1000);
    store.claim(soon.id, "w1", T0 + 15_000, T0 + 1000);
    expect(store.nextRunAfter(T0 + 1000)).toBe(T0 + 5000);
  });
});

describe("Store.list", () => {
  test("filters by status and lists newest first", () => {
    const a = submit(T0);
    const b = submit(T0 + 1);
    store.claim(b.id, "w1", T0 + 15_000, T0 + 2);
    expect(store.list().map((j) => j.id)).toEqual([b.id, a.id]);
    expect(store.list("queued").map((j) => j.id)).toEqual([a.id]);
    expect(store.list("running").map((j) => j.id)).toEqual([b.id]);
  });
});
