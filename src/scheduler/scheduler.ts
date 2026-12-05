/**
 * Scheduler: sits between the Store and an Executor and decides when a job
 * becomes eligible and which job goes to which slot.
 *
 * Event-driven: `tick()` runs on job submitted, job finished, slot freed and
 * on a timer. Exactly one timer is armed at a time, for the next moment
 * anything could change (currently the earliest future `run_after`; leases
 * and cron join that `min` in later steps). No polling.
 */
import type { Job, NewJobInput, Store } from "../db/store";
import type { Clock } from "./clock";
import type { Executor, Policy, Reporter, Run, SchedulerEvent, Stats } from "./types";

export interface SchedulerOptions {
  store: Store;
  clock: Clock;
  policy: Policy;
  executor: Executor;
  /** How long a claim is valid before the reaper may take it back. Default 15s. */
  leaseMs?: number;
  /** Base for retry backoff: run_after = now + base * 2^attempts + jitter. Default 1s. */
  backoffBaseMs?: number;
  /** Source of jitter in [0, 1). Inject `() => 0` for deterministic tests. */
  random?: () => number;
}

export type SchedulerListener = (event: SchedulerEvent) => void;

export class Scheduler implements Reporter {
  private readonly store: Store;
  private readonly clock: Clock;
  private readonly executor: Executor;
  private readonly leaseMs: number;
  private readonly backoffBaseMs: number;
  private readonly random: () => number;
  private policy: Policy;

  private ticking = false;
  private dirty = false;
  private cancelTimer: (() => void) | null = null;
  private readonly listeners = new Set<SchedulerListener>();
  /** Jobs this scheduler has assigned and not yet seen finish. */
  private readonly running = new Map<string, { startedAt: number; queuedAt: number | null }>();

  constructor(opts: SchedulerOptions) {
    this.store = opts.store;
    this.clock = opts.clock;
    this.executor = opts.executor;
    this.policy = opts.policy;
    this.leaseMs = opts.leaseMs ?? 15_000;
    this.backoffBaseMs = opts.backoffBaseMs ?? 1_000;
    this.random = opts.random ?? Math.random;
  }

  // ---- observation -------------------------------------------------------

  /** Receive every job state change and log line. Returns an unsubscribe function. */
  subscribe(fn: SchedulerListener): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  get policyName(): string {
    return this.policy.name;
  }

  /** Swap the policy at runtime (the scheduler lab's policy switcher). */
  setPolicy(policy: Policy): void {
    this.policy = policy;
    this.tick();
  }

  stats(): Stats {
    return { running: this.running.size };
  }

  // ---- commands ----------------------------------------------------------

  submit(input: NewJobInput): { job: Job; created: boolean } {
    const result = this.store.insert(input, this.clock.now());
    if (result.created) this.emit({ type: "job", job: result.job });
    this.tick();
    return result;
  }

  /** Cancel a queued or running job. Returns the updated job, or undefined if it was already terminal. */
  cancel(jobId: string): Job | undefined {
    const now = this.clock.now();
    const result = this.store.cancel(jobId, now);
    if (!result) return undefined;
    if (result.previousStatus === "running") {
      this.finishRun(result.job, now, "cancelled");
      this.executor.cancel(jobId);
    }
    this.emit({ type: "job", job: result.job });
    this.tick();
    return result.job;
  }

  // ---- Reporter: what runners call back ---------------------------------

  progress(jobId: string, pct: number, message?: string): void {
    const now = this.clock.now();
    this.store.updateProgress({ id: jobId, pct, message }, now);
    const job = this.store.get(jobId);
    if (job && job.status === "running") this.emit({ type: "job", job });
  }

  succeed(jobId: string, result: unknown): void {
    const now = this.clock.now();
    const job = this.store.succeed(jobId, result, now);
    // undefined means the job was cancelled underneath the runner; the
    // store already ignored the late result.
    if (job) {
      this.finishRun(job, now, "succeeded");
      this.emit({ type: "job", job });
    }
    this.running.delete(jobId);
    this.tick();
  }

  fail(jobId: string, error: string, retryable: boolean): void {
    const now = this.clock.now();
    const before = this.store.get(jobId);
    if (before && before.status === "running") {
      let after: Job | undefined;
      let outcome: Run["outcome"];
      if (retryable && before.attempts < before.maxAttempts) {
        const backoff =
          this.backoffBaseMs * 2 ** before.attempts + Math.floor(this.random() * this.backoffBaseMs);
        after = this.store.requeue(jobId, now + backoff, error, now);
        outcome = "requeued";
      } else {
        after = this.store.fail(jobId, error, now);
        outcome = "failed";
      }
      if (after) {
        this.finishRun(after, now, outcome);
        this.emit({ type: "job", job: after });
      }
    }
    this.running.delete(jobId);
    this.tick();
  }

  log(jobId: string, line: string): void {
    this.emit({ type: "log", jobId, line, at: this.clock.now() });
  }

  slotFreed(): void {
    this.tick();
  }

  // ---- the loop ----------------------------------------------------------

  /**
   * Assign ready jobs to free slots, then re-arm the timer.
   *
   * Re-entrant-safe: `executor.assign` may synchronously report completion,
   * which calls back into `tick`. That inner call only marks `dirty`; the
   * outer loop runs one more pass instead of nesting.
   */
  tick(): void {
    if (this.ticking) {
      this.dirty = true;
      return;
    }
    this.ticking = true;
    let now = this.clock.now();
    try {
      do {
        this.dirty = false;
        now = this.clock.now();
        this.pass(now);
      } while (this.dirty);
    } finally {
      this.ticking = false;
    }
    this.rearm(now);
  }

  private pass(now: number): void {
    const ready = this.store.loadReady(now);
    if (ready.length === 0) return;
    const stats = this.stats();

    for (const slot of this.executor.freeSlots()) {
      while (ready.length > 0) {
        const pick = this.policy.pick(ready, { slot, now, stats });
        if (pick === null) break; // policy leaves this slot idle

        // Remove the pick whether or not the claim succeeds: a failed claim
        // means it was cancelled or taken, and this slot tries the next one.
        const idx = ready.indexOf(pick);
        if (idx === -1) throw new Error(`policy ${this.policy.name} returned a job not in the ready set`);
        ready.splice(idx, 1);

        const claimed = this.store.claim(pick.id, slot.workerId, now + this.leaseMs, now);
        if (!claimed) continue;

        this.running.set(claimed.id, { startedAt: now, queuedAt: claimed.queuedAt });
        stats.running++;
        this.executor.assign(slot, claimed);
        this.emit({ type: "job", job: claimed });
        break; // slot is busy now
      }
      if (ready.length === 0) break;
    }
  }

  /** Arm the single timer for the next moment something could become eligible. */
  private rearm(now: number): void {
    this.cancelTimer?.();
    this.cancelTimer = null;
    const next = this.store.nextRunAfter(now);
    if (next === null) return;
    this.cancelTimer = this.clock.setTimer(next, () => {
      this.cancelTimer = null;
      this.tick();
    });
  }

  /** Cancel the armed timer. Call on shutdown. */
  stop(): void {
    this.cancelTimer?.();
    this.cancelTimer = null;
  }

  // ---- internals ---------------------------------------------------------

  private finishRun(job: Job, now: number, outcome: Run["outcome"]): void {
    const started = this.running.get(job.id);
    this.running.delete(job.id);
    if (!this.policy.onFinish) return;
    this.policy.onFinish(job, {
      queuedAt: started?.queuedAt ?? job.queuedAt,
      startedAt: started?.startedAt ?? now,
      finishedAt: now,
      outcome,
    });
  }

  private emit(event: SchedulerEvent): void {
    for (const fn of this.listeners) fn(event);
  }
}
