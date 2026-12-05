import { beforeEach, describe, expect, test } from "bun:test";
import { Store, type Job } from "../src/db/store";
import { VirtualClock } from "../src/scheduler/clock";
import { FifoPolicy } from "../src/scheduler/policies/fifo";
import { Scheduler } from "../src/scheduler/scheduler";
import type { PickContext, Policy, Run } from "../src/scheduler/types";
import { FakeExecutor } from "./helpers";

const T0 = 1_700_000_000_000;

let clock: VirtualClock;
let store: Store;
let executor: FakeExecutor;
let scheduler: Scheduler;
let events: Job[];

function setup(slots = 1, policy: Policy = new FifoPolicy()) {
  clock = new VirtualClock(T0);
  store = new Store(":memory:");
  executor = new FakeExecutor(slots);
  scheduler = new Scheduler({ store, clock, policy, executor, random: () => 0 });
  executor.reporter = scheduler;
  events = [];
  scheduler.subscribe((ev) => {
    if (ev.type === "job") events.push(ev.job);
  });
}

beforeEach(() => setup());

const submit = (extra: Partial<Parameters<Scheduler["submit"]>[0]> = {}) =>
  scheduler.submit({ type: "fake", payload: {}, ...extra }).job;

describe("Scheduler FIFO assignment", () => {
  test("assigns the oldest ready job to the free slot and leaves the rest queued", () => {
    const a = submit();
    clock.advance(1);
    const b = submit();
    expect(executor.assigned.map((x) => x.job.id)).toEqual([a.id]);
    expect(store.get(a.id)?.status).toBe("running");
    expect(store.get(a.id)?.workerId).toBe("w1");
    expect(store.get(a.id)?.leaseUntil).toBe(T0 + 15_000);
    expect(store.get(b.id)?.status).toBe("queued");

    executor.finish(a.id, { ok: true });
    expect(executor.assigned.map((x) => x.job.id)).toEqual([a.id, b.id]);
    expect(store.get(a.id)?.status).toBe("succeeded");
    expect(store.get(b.id)?.status).toBe("running");
  });

  test("fills every free slot in one tick", () => {
    setup(3);
    const ids = [submit().id, submit().id, submit().id, submit().id];
    expect(executor.runningIds().sort()).toEqual(ids.slice(0, 3).sort());
    expect(store.get(ids[3]!)?.status).toBe("queued");
  });

  test("emits a job event for every state change", () => {
    const a = submit();
    executor.reporter.progress(a.id, 0.5, "halfway");
    executor.finish(a.id);
    expect(events.map((e) => [e.id, e.status, e.progress])).toEqual([
      [a.id, "queued", 0],
      [a.id, "running", 0],
      [a.id, "running", 0.5],
      [a.id, "succeeded", 1],
    ]);
    expect(events[2]?.message).toBe("halfway");
  });
});

describe("Scheduler timer", () => {
  test("a future run_after arms exactly one timer and assigns when it fires", () => {
    const job = submit({ runAfter: T0 + 5000 });
    expect(executor.assigned).toHaveLength(0);
    expect(clock.pendingCount()).toBe(1);
    expect(clock.nextTimerAt()).toBe(T0 + 5000);

    clock.advanceTo(T0 + 4999);
    expect(executor.assigned).toHaveLength(0);
    clock.advanceTo(T0 + 5000);
    expect(executor.assigned.map((x) => x.job.id)).toEqual([job.id]);
    expect(clock.pendingCount()).toBe(0);
  });

  test("re-arms for the earliest future job and never holds more than one timer", () => {
    submit({ runAfter: T0 + 9000 });
    expect(clock.nextTimerAt()).toBe(T0 + 9000);
    submit({ runAfter: T0 + 3000 });
    expect(clock.pendingCount()).toBe(1);
    expect(clock.nextTimerAt()).toBe(T0 + 3000);
    clock.advanceTo(T0 + 3000);
    expect(clock.pendingCount()).toBe(1);
    expect(clock.nextTimerAt()).toBe(T0 + 9000);
  });

  test("stop() cancels the armed timer", () => {
    submit({ runAfter: T0 + 5000 });
    scheduler.stop();
    expect(clock.pendingCount()).toBe(0);
  });
});

describe("Scheduler cancel", () => {
  test("a cancelled queued job is never assigned", () => {
    const a = submit();
    const b = submit();
    scheduler.cancel(b.id);
    executor.finish(a.id);
    expect(executor.assigned.map((x) => x.job.id)).toEqual([a.id]);
    expect(store.get(b.id)?.status).toBe("cancelled");
  });

  test("cancelling a running job tells the executor and frees the slot for the next job", () => {
    const a = submit();
    const b = submit();
    const result = scheduler.cancel(a.id);
    expect(result?.status).toBe("cancelled");
    expect(executor.cancelled).toEqual([a.id]);
    expect(executor.runningIds()).toEqual([b.id]);
  });

  test("a late success report for a cancelled job is ignored", () => {
    const a = submit();
    scheduler.cancel(a.id);
    executor.reporter.succeed(a.id, { late: true });
    expect(store.get(a.id)?.status).toBe("cancelled");
    expect(store.get(a.id)?.result).toBeNull();
  });

  test("cancel on a terminal job returns undefined", () => {
    const a = submit();
    executor.finish(a.id);
    expect(scheduler.cancel(a.id)).toBeUndefined();
  });
});

describe("Scheduler retries", () => {
  test("a retryable failure requeues with exponential backoff and runs again", () => {
    const job = submit();
    executor.failJob(job.id, "flaky", true);
    const after = store.get(job.id)!;
    expect(after.status).toBe("queued");
    expect(after.attempts).toBe(1);
    expect(after.error).toBe("flaky");
    expect(after.runAfter).toBe(T0 + 2000); // 1000 * 2^1, jitter 0
    expect(clock.nextTimerAt()).toBe(T0 + 2000);

    clock.advanceTo(T0 + 2000);
    expect(store.get(job.id)?.status).toBe("running");
    expect(store.get(job.id)?.attempts).toBe(2);
  });

  test("backoff grows with attempts and the job fails for good at max_attempts", () => {
    const job = submit({ maxAttempts: 3 });
    executor.failJob(job.id, "e1", true);
    expect(store.get(job.id)?.runAfter).toBe(T0 + 2000);
    clock.advanceTo(T0 + 2000);
    executor.failJob(job.id, "e2", true);
    expect(store.get(job.id)?.runAfter).toBe(T0 + 2000 + 4000);
    clock.advanceTo(T0 + 6000);
    expect(store.get(job.id)?.attempts).toBe(3);
    executor.failJob(job.id, "e3", true);
    const final = store.get(job.id)!;
    expect(final.status).toBe("failed");
    expect(final.error).toBe("e3");
    expect(clock.pendingCount()).toBe(0);
  });

  test("a non-retryable failure fails immediately", () => {
    const job = submit();
    executor.failJob(job.id, "fatal", false);
    expect(store.get(job.id)?.status).toBe("failed");
    expect(store.get(job.id)?.attempts).toBe(1);
  });

  test("jitter is added from the injected random source", () => {
    setup(1);
    scheduler = new Scheduler({ store, clock, policy: new FifoPolicy(), executor, random: () => 0.5 });
    executor.reporter = scheduler;
    const job = submit();
    executor.failJob(job.id, "flaky", true);
    expect(store.get(job.id)?.runAfter).toBe(T0 + 2000 + 500);
  });
});

describe("Scheduler robustness", () => {
  test("skips a job whose claim is lost and assigns the next candidate", () => {
    // A policy that cancels its pick through the store before returning it
    // models a cancel racing between loadReady and claim.
    const sabotage: Policy = {
      name: "sabotage",
      pick(ready: Job[], ctx: PickContext) {
        const first = ready[0] ?? null;
        if (first && first.type === "doomed") store.cancel(first.id, ctx.now);
        return first;
      },
    };
    setup(1, sabotage);
    const doomed = submit({ type: "doomed" });
    const fine = submit({ type: "fine" });
    expect(executor.assigned.map((x) => x.job.id)).toEqual([fine.id]);
    expect(store.get(doomed.id)?.status).toBe("cancelled");
  });

  test("a policy returning null leaves the slot idle", () => {
    setup(1, { name: "lazy", pick: () => null });
    submit();
    expect(executor.assigned).toHaveLength(0);
  });

  test("synchronous completion inside assign does not double-assign", () => {
    executor.onAssign = (_slot, job) => executor.finish(job.id, "instant");
    const ids = [submit().id, submit().id, submit().id];
    expect(executor.assigned.map((x) => x.job.id)).toEqual(ids);
    for (const id of ids) {
      expect(store.get(id)?.status).toBe("succeeded");
      expect(store.get(id)?.result).toBe("instant");
    }
    expect(executor.runningIds()).toEqual([]);
  });

  test("onFinish receives a Run record with timings and outcome", () => {
    const runs: Array<{ id: string; run: Run }> = [];
    const policy: Policy = {
      name: "recording",
      pick: (ready) => ready[0] ?? null,
      onFinish: (job, run) => runs.push({ id: job.id, run }),
    };
    setup(1, policy);
    const a = submit();
    clock.advance(250);
    executor.finish(a.id);
    const b = submit();
    clock.advance(100);
    executor.failJob(b.id, "x", true);
    expect(runs).toEqual([
      { id: a.id, run: { queuedAt: T0, startedAt: T0, finishedAt: T0 + 250, outcome: "succeeded" } },
      { id: b.id, run: { queuedAt: T0 + 250, startedAt: T0 + 250, finishedAt: T0 + 350, outcome: "requeued" } },
    ]);
  });

  test("stats().running tracks assigned jobs", () => {
    setup(2);
    const a = submit();
    submit();
    expect(scheduler.stats().running).toBe(2);
    executor.finish(a.id);
    expect(scheduler.stats().running).toBe(1);
  });
});
