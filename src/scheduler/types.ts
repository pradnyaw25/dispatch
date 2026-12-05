import type { Job } from "../db/store";

/**
 * One unit of execution capacity. In step 1 the in-process runner owns a few
 * slots; from step 2 each connected worker contributes `concurrency` slots.
 * The scheduler never knows the difference.
 */
export interface Slot {
  id: string;
  workerId: string;
  /** Job types this slot can run. Undefined means any type. */
  types?: ReadonlySet<string>;
}

/** Scheduler-visible statistics handed to policies. Filled out in step 4. */
export interface Stats {
  running: number;
}

/** One execution of a job, mirroring the job_runs table. */
export interface Run {
  queuedAt: number | null;
  startedAt: number;
  finishedAt: number;
  outcome: "succeeded" | "failed" | "requeued" | "cancelled";
}

export interface PickContext {
  slot: Slot;
  now: number;
  stats: Stats;
}

/**
 * A scheduling policy decides which ready job a free slot should take.
 * `ready` is the eligible set (queued, run_after passed, no pending deps).
 * Return null to leave the slot idle this tick.
 */
export interface Policy {
  name: string;
  pick(ready: Job[], ctx: PickContext): Job | null;
  onFinish?(job: Job, run: Run): void;
}

/** How the scheduler talks to whatever runs jobs. */
export interface Executor {
  freeSlots(): Slot[];
  assign(slot: Slot, job: Job): void;
  cancel(jobId: string): void;
}

/**
 * How a runner reports back. The Scheduler implements this; runners depend on
 * the interface, not the class, which keeps the import graph acyclic.
 */
export interface Reporter {
  progress(jobId: string, pct: number, message?: string): void;
  succeed(jobId: string, result: unknown): void;
  fail(jobId: string, error: string, retryable: boolean): void;
  log(jobId: string, line: string): void;
  /**
   * Give a running job back to the queue without penalty (no backoff), e.g.
   * because its worker disconnected. Fails the job instead once attempts are
   * exhausted, since every claim counts as an attempt.
   */
  release(jobId: string, reason: string): void;
  slotFreed(): void;
}

/**
 * What the scheduler broadcasts. `job` is a full snapshot after a state
 * change; `log` is a line from a running job. Logs are not persisted: the
 * server keeps a bounded ring buffer per job for the UI to replay.
 */
export type SchedulerEvent =
  | { type: "job"; job: Job }
  | { type: "log"; jobId: string; line: string; at: number };
