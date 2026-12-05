/**
 * LocalRunner: an Executor that runs handlers in-process on a fixed number
 * of slots. Useful for one-process demos and tests; production execution
 * goes through separate worker processes via the WorkerPool.
 */
import type { Job } from "../db/store";
import type { Executor, Reporter, Slot } from "../scheduler/types";
import { executeJob } from "./execute";
import type { Handler } from "./handlers";

export interface LocalRunnerOptions {
  slots: number;
  handlers: Record<string, Handler>;
  reporter: Reporter;
  workerId?: string;
  /** Injected for tests; defaults to a real abortable sleep. */
  sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
  /** Injected for tests; defaults to Math.random. */
  random?: () => number;
}

interface ActiveJob {
  slotId: string;
  controller: AbortController;
}

export class LocalRunner implements Executor {
  readonly workerId: string;
  readonly slots: Slot[];
  private readonly handlers: Record<string, Handler>;
  private readonly reporter: Reporter;
  private readonly sleepFn?: (ms: number, signal: AbortSignal) => Promise<void>;
  private readonly random?: () => number;

  private readonly busy = new Map<string, string>(); // slotId -> jobId
  private readonly active = new Map<string, ActiveJob>(); // jobId -> run state

  constructor(opts: LocalRunnerOptions) {
    this.workerId = opts.workerId ?? "local";
    this.slots = Array.from({ length: opts.slots }, (_, i) => ({
      id: `${this.workerId}:${i}`,
      workerId: this.workerId,
    }));
    this.handlers = opts.handlers;
    this.reporter = opts.reporter;
    this.sleepFn = opts.sleep;
    this.random = opts.random;
  }

  freeSlots(): Slot[] {
    return this.slots.filter((s) => !this.busy.has(s.id));
  }

  /** Jobs currently executing, for the workers panel. */
  activeJobIds(): string[] {
    return [...this.active.keys()];
  }

  /** Synchronous: the scheduler calls this mid-tick. The work starts on the next microtask. */
  assign(slot: Slot, job: Job): void {
    if (this.busy.has(slot.id)) throw new Error(`slot ${slot.id} assigned while busy`);
    const controller = new AbortController();
    this.busy.set(slot.id, job.id);
    this.active.set(job.id, { slotId: slot.id, controller });
    void this.run(job, controller);
  }

  cancel(jobId: string): void {
    this.active.get(jobId)?.controller.abort(new Error("cancelled"));
  }

  /** Frees the slot before reporting, so one tick records the outcome and refills the slot. */
  private async run(job: Job, controller: AbortController): Promise<void> {
    const result = await executeJob(
      job,
      this.handlers,
      {
        progress: (pct, message) => this.reporter.progress(job.id, pct, message),
        log: (line) => this.reporter.log(job.id, line),
      },
      { signal: controller.signal, sleep: this.sleepFn, random: this.random },
    );
    this.release(job.id);
    switch (result.outcome) {
      case "succeeded":
        this.reporter.succeed(job.id, result.result);
        break;
      case "failed":
        this.reporter.fail(job.id, result.error, result.retryable);
        break;
      case "aborted":
        // Cancelled: the scheduler already wrote `cancelled`; only the slot matters.
        this.reporter.slotFreed();
        break;
    }
  }

  private release(jobId: string): void {
    const state = this.active.get(jobId);
    if (!state) return;
    this.active.delete(jobId);
    this.busy.delete(state.slotId);
  }
}
