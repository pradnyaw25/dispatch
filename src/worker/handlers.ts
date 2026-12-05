/**
 * Job handlers: the code that actually does the work of a job type.
 *
 * A handler gets the job and a context. Everything it needs from the outside
 * world (time, randomness, cancellation, reporting) comes through the context,
 * so handlers run identically under the live runner and under tests with an
 * instant sleep and a fixed random source.
 */
import type { Job } from "../db/store";

export interface HandlerContext {
  /** Fires when the job is cancelled. Handlers should stop promptly. */
  signal: AbortSignal;
  progress(pct: number, message?: string): void;
  log(line: string): void;
  /** Abortable sleep; rejects with the abort reason if cancelled. */
  sleep(ms: number): Promise<void>;
  /** Uniform random in [0, 1). Injected so failures are reproducible in tests. */
  random(): number;
}

export type Handler = (job: Job, ctx: HandlerContext) => Promise<unknown>;

/** A failure worth retrying (network blip, transient resource issue). */
export class RetryableError extends Error {
  override readonly name = "RetryableError";
}

/** A failure that will not go away on retry (bad input, unknown type). */
export class FatalError extends Error {
  override readonly name = "FatalError";
}

/** Sleep that can be interrupted by an AbortSignal. Bun.sleep cannot. */
export function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

export interface FakePayload {
  steps?: number;
  stepMs?: number;
  /** Probability in [0, 1] of a simulated retryable failure after the last step. */
  failRate?: number;
}

/**
 * `fake`: sleeps through N steps reporting progress, then fails at random.
 * The default failRate of 0.1 matches CLAUDE.md ("fails at random ~10%").
 */
export const fakeHandler: Handler = async (job, ctx) => {
  const payload = (job.payload ?? {}) as FakePayload;
  const steps = Math.max(1, Math.floor(payload.steps ?? 5));
  const stepMs = Math.max(0, payload.stepMs ?? 500);
  const failRate = Math.min(1, Math.max(0, payload.failRate ?? 0.1));

  ctx.log(`starting ${steps} steps of ${stepMs}ms`);
  for (let i = 0; i < steps; i++) {
    await ctx.sleep(stepMs);
    ctx.log(`finished step ${i + 1}`);
    ctx.progress((i + 1) / steps, `step ${i + 1} of ${steps}`);
  }
  if (ctx.random() < failRate) {
    throw new RetryableError("simulated failure");
  }
  return { steps, stepMs };
};

export const defaultHandlers: Record<string, Handler> = {
  fake: fakeHandler,
};
