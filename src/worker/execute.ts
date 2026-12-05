/**
 * executeJob: run one job through its handler and classify the outcome.
 *
 * Shared by the in-process LocalRunner and the WebSocket worker process, so
 * both behave identically: same context, same error mapping, same abort
 * handling. Never rejects.
 */
import type { Job } from "../db/store";
import { abortableSleep, FatalError, type Handler, type HandlerContext } from "./handlers";

export type ExecutionOutcome =
  | { outcome: "succeeded"; result: unknown }
  | { outcome: "failed"; error: string; retryable: boolean }
  | { outcome: "aborted" };

export interface ExecuteCallbacks {
  progress(pct: number, message?: string): void;
  log(line: string): void;
}

export interface ExecuteOptions {
  signal: AbortSignal;
  sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
  random?: () => number;
}

export async function executeJob(
  job: Job,
  handlers: Record<string, Handler>,
  callbacks: ExecuteCallbacks,
  opts: ExecuteOptions,
): Promise<ExecutionOutcome> {
  const { signal } = opts;
  const sleep = opts.sleep ?? abortableSleep;
  const ctx: HandlerContext = {
    signal,
    progress: (pct, message) => {
      if (signal.aborted) return; // a handler that ignored the abort must not resurrect anything
      callbacks.progress(Math.min(1, Math.max(0, pct)), message);
    },
    log: (line) => {
      if (signal.aborted) return;
      callbacks.log(line);
    },
    sleep: (ms) => sleep(ms, signal),
    random: opts.random ?? Math.random,
  };

  try {
    const handler = handlers[job.type];
    if (!handler) throw new FatalError(`no handler for job type "${job.type}"`);
    const result = await handler(job, ctx);
    if (signal.aborted) return { outcome: "aborted" };
    return { outcome: "succeeded", result };
  } catch (err) {
    if (signal.aborted) return { outcome: "aborted" };
    const error = err instanceof Error ? err.message : String(err);
    return { outcome: "failed", error, retryable: !(err instanceof FatalError) };
  }
}
