import { describe, expect, test } from "bun:test";
import { Store, type Job } from "../src/db/store";
import { VirtualClock } from "../src/scheduler/clock";
import { FifoPolicy } from "../src/scheduler/policies/fifo";
import { Scheduler } from "../src/scheduler/scheduler";
import type { Reporter, Slot } from "../src/scheduler/types";
import { FatalError, abortableSleep, defaultHandlers, type Handler } from "../src/worker/handlers";
import { LocalRunner, type LocalRunnerOptions } from "../src/worker/local-runner";

const T0 = 1_700_000_000_000;

function makeJob(type = "fake", payload: unknown = {}): Job {
  return {
    id: Bun.randomUUIDv7(), type, payload, queue: "default", priority: 0, status: "running",
    progress: 0, message: null, attempts: 1, maxAttempts: 3, workerId: "local", leaseUntil: null,
    runAfter: 0, deadline: null, estMs: null, resources: null, dedupeKey: null, pendingDeps: 0,
    result: null, error: null, createdAt: T0, queuedAt: T0, updatedAt: T0,
  };
}

/** Records every Reporter call; `freeAtReport` captures how many slots were free when a terminal call arrived. */
class MockReporter implements Reporter {
  calls: Array<{ kind: string; args: unknown[] }> = [];
  freeAtReport: number[] = [];
  runner!: LocalRunner;
  private waiters: Array<() => void> = [];

  progress(jobId: string, pct: number, message?: string) { this.calls.push({ kind: "progress", args: [jobId, pct, message] }); }
  log(jobId: string, line: string) { this.calls.push({ kind: "log", args: [jobId, line] }); }
  release(jobId: string, reason: string) { this.terminal("release", [jobId, reason]); }
  succeed(jobId: string, result: unknown) { this.terminal("succeed", [jobId, result]); }
  fail(jobId: string, error: string, retryable: boolean) { this.terminal("fail", [jobId, error, retryable]); }
  slotFreed() { this.terminal("slotFreed", []); }

  private terminal(kind: string, args: unknown[]) {
    this.freeAtReport.push(this.runner.freeSlots().length);
    this.calls.push({ kind, args });
    for (const w of this.waiters) w();
    this.waiters = [];
  }
  of(kind: string) { return this.calls.filter((c) => c.kind === kind); }
  /** Resolves on the next terminal report. */
  nextTerminal(): Promise<void> { return new Promise((r) => this.waiters.push(r)); }
}

const instant = () => Promise.resolve();

function makeRunner(opts: Partial<Pick<LocalRunnerOptions, "random" | "sleep" | "handlers" | "slots">> = {}) {
  const reporter = new MockReporter();
  const runner = new LocalRunner({
    slots: opts.slots ?? 1,
    handlers: opts.handlers ?? defaultHandlers,
    reporter,
    sleep: opts.sleep ?? instant,
    random: opts.random ?? (() => 1),
  });
  reporter.runner = runner;
  return { reporter, runner };
}

const slot0 = (runner: LocalRunner): Slot => runner.slots[0]!;

describe("fake handler via LocalRunner", () => {
  test("runs to completion, reporting progress for each step, and frees the slot before succeed", async () => {
    const { reporter, runner } = makeRunner();
    const job = makeJob("fake", { steps: 4 });
    const done = reporter.nextTerminal();
    runner.assign(slot0(runner), job);
    expect(runner.freeSlots()).toHaveLength(0);
    expect(runner.activeJobIds()).toEqual([job.id]);
    await done;

    expect(reporter.of("progress").map((c) => c.args[1])).toEqual([0.25, 0.5, 0.75, 1]);
    expect(reporter.of("progress").at(-1)?.args[2]).toBe("step 4 of 4");
    expect(reporter.of("log").length).toBeGreaterThan(0);
    expect(reporter.of("succeed")).toEqual([{ kind: "succeed", args: [job.id, { steps: 4, stepMs: 500 }] }]);
    expect(reporter.of("fail")).toHaveLength(0);
    expect(reporter.freeAtReport).toEqual([1]); // slot was free when succeed was called
    expect(runner.activeJobIds()).toEqual([]);
  });

  test("fails with a retryable error when the random draw is below failRate", async () => {
    const { reporter, runner } = makeRunner({ random: () => 0 });
    const job = makeJob("fake", { steps: 1 });
    const done = reporter.nextTerminal();
    runner.assign(slot0(runner), job);
    await done;
    expect(reporter.of("fail")).toEqual([{ kind: "fail", args: [job.id, "simulated failure", true] }]);
    expect(runner.freeSlots()).toHaveLength(1);
  });

  test("failRate 0 never fails even when random returns 0", async () => {
    const { reporter, runner } = makeRunner({ random: () => 0 });
    const done = reporter.nextTerminal();
    runner.assign(slot0(runner), makeJob("fake", { steps: 1, failRate: 0 }));
    await done;
    expect(reporter.of("succeed")).toHaveLength(1);
  });
});

describe("LocalRunner error handling", () => {
  test("an unknown job type fails non-retryably", async () => {
    const { reporter, runner } = makeRunner();
    const job = makeJob("nope");
    const done = reporter.nextTerminal();
    runner.assign(slot0(runner), job);
    await done;
    expect(reporter.of("fail")).toEqual([{ kind: "fail", args: [job.id, 'no handler for job type "nope"', false] }]);
  });

  test("a FatalError from a handler is non-retryable; any other error is retryable", async () => {
    const handlers: Record<string, Handler> = {
      fatal: async () => { throw new FatalError("bad input"); },
      generic: async () => { throw new Error("oops"); },
      weird: async () => { throw "a string"; },
    };
    const { reporter, runner } = makeRunner({ handlers, slots: 3 });
    const jobs = [makeJob("fatal"), makeJob("generic"), makeJob("weird")];
    const waits = [reporter.nextTerminal()];
    runner.assign(runner.slots[0]!, jobs[0]!);
    await waits[0];
    const w1 = reporter.nextTerminal(); runner.assign(runner.slots[1]!, jobs[1]!); await w1;
    const w2 = reporter.nextTerminal(); runner.assign(runner.slots[2]!, jobs[2]!); await w2;
    expect(reporter.of("fail").map((c) => [c.args[1], c.args[2]])).toEqual([
      ["bad input", false],
      ["oops", true],
      ["a string", true],
    ]);
  });

  test("assigning to a busy slot throws", () => {
    const { runner } = makeRunner({ sleep: () => new Promise(() => {}) });
    runner.assign(slot0(runner), makeJob());
    expect(() => runner.assign(slot0(runner), makeJob())).toThrow(/busy/);
  });
});

describe("LocalRunner cancellation", () => {
  test("cancel aborts the sleep, frees the slot, and reports only slotFreed", async () => {
    const { reporter, runner } = makeRunner({ sleep: abortableSleep });
    const job = makeJob("fake", { steps: 3, stepMs: 60_000 });
    const done = reporter.nextTerminal();
    runner.assign(slot0(runner), job);
    runner.cancel(job.id);
    await done;
    expect(reporter.of("slotFreed")).toHaveLength(1);
    expect(reporter.of("succeed")).toHaveLength(0);
    expect(reporter.of("fail")).toHaveLength(0);
    expect(runner.freeSlots()).toHaveLength(1);
    expect(runner.activeJobIds()).toEqual([]);
  });

  test("progress and log calls after abort are dropped, and a handler that finishes anyway reports only slotFreed", async () => {
    let ctxRef: Parameters<Handler>[1] | undefined;
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    const stubborn: Handler = async (_job, ctx) => {
      ctxRef = ctx;
      await gate; // ignores ctx.signal entirely
      ctx.progress(1, "done anyway");
      ctx.log("still here");
      return "finished";
    };
    const { reporter, runner } = makeRunner({ handlers: { stubborn } });
    const job = makeJob("stubborn");
    runner.assign(slot0(runner), job);
    runner.cancel(job.id);
    expect(ctxRef?.signal.aborted).toBe(true);
    const done = reporter.nextTerminal();
    release();
    await done;
    expect(reporter.of("progress")).toHaveLength(0);
    expect(reporter.of("log")).toHaveLength(0);
    expect(reporter.of("succeed")).toHaveLength(0);
    expect(reporter.of("slotFreed")).toHaveLength(1);
  });

  test("cancelling an unknown job is a no-op", () => {
    const { runner } = makeRunner();
    expect(() => runner.cancel("nope")).not.toThrow();
  });
});

describe("abortableSleep", () => {
  test("resolves after the delay and rejects with the abort reason when aborted", async () => {
    const ok = new AbortController();
    await expect(abortableSleep(1, ok.signal)).resolves.toBeUndefined();

    const ctl = new AbortController();
    const p = abortableSleep(60_000, ctl.signal);
    ctl.abort(new Error("stop"));
    await expect(p).rejects.toThrow("stop");

    const pre = new AbortController();
    pre.abort(new Error("already"));
    await expect(abortableSleep(1, pre.signal)).rejects.toThrow("already");
  });
});

describe("Scheduler + LocalRunner integration", () => {
  test("five jobs on two slots all succeed with no slot ever holding two jobs", async () => {
    const clock = new VirtualClock(T0);
    const store = new Store(":memory:");
    // Wire the cycle: runner needs the reporter (scheduler), scheduler needs the executor (runner).
    let runner!: LocalRunner;
    const lateReporter: Reporter = {
      progress: (...a) => scheduler.progress(...a),
      succeed: (...a) => scheduler.succeed(...a),
      fail: (...a) => scheduler.fail(...a),
      log: (...a) => scheduler.log(...a),
      release: (...a) => scheduler.release(...a),
      slotFreed: () => scheduler.slotFreed(),
    };
    runner = new LocalRunner({ slots: 2, handlers: defaultHandlers, reporter: lateReporter, sleep: instant, random: () => 1 });
    const scheduler = new Scheduler({ store, clock, policy: new FifoPolicy(), executor: runner, random: () => 0 });

    const maxConcurrent = { value: 0 };
    const terminal = new Set<string>();
    const allDone = new Promise<void>((resolve) => {
      scheduler.subscribe((ev) => {
        if (ev.type !== "job") return;
        maxConcurrent.value = Math.max(maxConcurrent.value, runner.activeJobIds().length);
        if (ev.job.status === "succeeded" || ev.job.status === "failed") terminal.add(ev.job.id);
        if (terminal.size === 5) resolve();
      });
    });

    const ids = Array.from({ length: 5 }, () => scheduler.submit({ type: "fake", payload: { steps: 2 } }).job.id);
    expect(runner.activeJobIds()).toHaveLength(2);
    await allDone;

    for (const id of ids) expect(store.get(id)?.status).toBe("succeeded");
    expect(maxConcurrent.value).toBeLessThanOrEqual(2);
    expect(runner.freeSlots()).toHaveLength(2);
    expect(scheduler.stats().running).toBe(0);
  });
});
