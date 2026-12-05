import type { Job } from "../src/db/store";
import type { Executor, Reporter, Slot } from "../src/scheduler/types";

/** A Reporter that only records what it was told. */
export class RecordingReporter implements Reporter {
  readonly calls: Array<{ kind: string; args: unknown[] }> = [];
  /** Optional hook run on every call, e.g. to inspect executor state at that instant. */
  onCall?: (kind: string) => void;

  progress(jobId: string, pct: number, message?: string) { this.record("progress", [jobId, pct, message]); }
  succeed(jobId: string, result: unknown) { this.record("succeed", [jobId, result]); }
  fail(jobId: string, error: string, retryable: boolean) { this.record("fail", [jobId, error, retryable]); }
  log(jobId: string, line: string) { this.record("log", [jobId, line]); }
  release(jobId: string, reason: string) { this.record("release", [jobId, reason]); }
  slotFreed() { this.record("slotFreed", []); }

  of(kind: string) { return this.calls.filter((c) => c.kind === kind); }
  private record(kind: string, args: unknown[]) {
    this.calls.push({ kind, args });
    this.onCall?.(kind);
  }
}

/** Poll until `cond` returns a truthy value, or fail after timeoutMs. */
export async function waitFor<T>(cond: () => T | undefined | false | null, timeoutMs = 3000, label = "condition"): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = cond();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await Bun.sleep(5);
  }
}

/**
 * Test double for an Executor. Holds N slots, records assignments, and lets
 * tests drive completion through the Reporter the way a runner would.
 *
 * Slots are freed *before* reporting, matching the contract real runners
 * follow so one tick both records the outcome and refills the slot.
 */
export class FakeExecutor implements Executor {
  readonly slots: Slot[];
  readonly busy = new Map<string, string>(); // slotId -> jobId
  readonly assigned: Array<{ slot: Slot; job: Job }> = [];
  readonly cancelled: string[] = [];
  reporter!: Reporter;
  /** Optional hook run synchronously inside assign (for re-entrancy tests). */
  onAssign?: (slot: Slot, job: Job) => void;

  constructor(slotCount: number, workerId = "w1") {
    this.slots = Array.from({ length: slotCount }, (_, i) => ({ id: `${workerId}:${i}`, workerId }));
  }

  freeSlots(): Slot[] {
    return this.slots.filter((s) => !this.busy.has(s.id));
  }

  assign(slot: Slot, job: Job): void {
    if (this.busy.has(slot.id)) throw new Error(`slot ${slot.id} assigned while busy`);
    this.busy.set(slot.id, job.id);
    this.assigned.push({ slot, job });
    this.onAssign?.(slot, job);
  }

  cancel(jobId: string): void {
    this.cancelled.push(jobId);
    this.free(jobId);
    this.reporter.slotFreed();
  }

  runningIds(): string[] {
    return [...this.busy.values()];
  }

  finish(jobId: string, result: unknown = null): void {
    this.free(jobId);
    this.reporter.succeed(jobId, result);
  }

  failJob(jobId: string, error: string, retryable: boolean): void {
    this.free(jobId);
    this.reporter.fail(jobId, error, retryable);
  }

  private free(jobId: string): void {
    for (const [slotId, id] of this.busy) {
      if (id === jobId) this.busy.delete(slotId);
    }
  }
}
