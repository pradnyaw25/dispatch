/**
 * EventHub: fans scheduler events out to SSE subscribers.
 *
 * Knows nothing about HTTP routing. It subscribes to the Scheduler, keeps a
 * bounded in-memory log buffer per job (logs are not persisted), and builds
 * the SSE Response for each connecting browser:
 *
 *   - a `snapshot` event is always sent first, so clients never need
 *     Last-Event-ID replay;
 *   - every event is encoded once and enqueued to each matching subscriber;
 *   - slow subscribers (desiredSize <= 0) are dropped rather than buffered
 *     without bound;
 *   - a comment heartbeat every 15s keeps connections alive and flushes out
 *     dead ones.
 */
import type { Job, Store } from "../db/store";
import type { Scheduler } from "../scheduler/scheduler";
import type { SchedulerEvent } from "../scheduler/types";

export interface WorkerInfo {
  id: string;
  slots: number;
  active: string[];
}

export interface EventHubOptions {
  store: Store;
  workers: () => WorkerInfo[];
  /** 0 disables the heartbeat (tests). Default 15s. */
  heartbeatMs?: number;
  /** Unread frames a subscriber may accumulate before being dropped. Default 256. */
  highWaterMark?: number;
  maxLogLines?: number;
  maxLogJobs?: number;
}

interface Subscriber {
  controller: ReadableStreamDefaultController<Uint8Array>;
  filter: (ev: SchedulerEvent) => boolean;
  /** Firehose subscribers also receive `workers` events. */
  all: boolean;
}

const encoder = new TextEncoder();
const PING = encoder.encode(": ping\n\n");

export function frame(event: string, data: unknown): Uint8Array {
  return encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}

export const SSE_HEADERS = {
  "Content-Type": "text/event-stream",
  "Cache-Control": "no-cache",
  Connection: "keep-alive",
};

export class EventHub {
  private readonly store: Store;
  private readonly workers: () => WorkerInfo[];
  private readonly highWaterMark: number;
  private readonly maxLogLines: number;
  private readonly maxLogJobs: number;

  private readonly subscribers = new Set<Subscriber>();
  private readonly logs = new Map<string, string[]>();
  private heartbeat: ReturnType<typeof setInterval> | null = null;
  private detach: (() => void) | null = null;

  constructor(opts: EventHubOptions) {
    this.store = opts.store;
    this.workers = opts.workers;
    this.highWaterMark = opts.highWaterMark ?? 256;
    this.maxLogLines = opts.maxLogLines ?? 200;
    this.maxLogJobs = opts.maxLogJobs ?? 1000;
    const heartbeatMs = opts.heartbeatMs ?? 15_000;
    if (heartbeatMs > 0) {
      this.heartbeat = setInterval(() => this.broadcast(PING), heartbeatMs);
    }
  }

  /** Start forwarding a scheduler's events. */
  attach(scheduler: Scheduler): void {
    this.detach?.();
    this.detach = scheduler.subscribe((ev) => this.publish(ev));
  }

  subscriberCount(): number {
    return this.subscribers.size;
  }

  logsFor(jobId: string): string[] {
    return this.logs.get(jobId) ?? [];
  }

  /** Deliver one event to every matching subscriber. Public so tests can drive it directly. */
  publish(ev: SchedulerEvent): void {
    let bytes: Uint8Array;
    if (ev.type === "log") {
      this.recordLog(ev.jobId, ev.line);
      bytes = frame("log", { jobId: ev.jobId, line: ev.line, at: ev.at });
    } else {
      bytes = frame("job", ev.job);
    }
    for (const sub of [...this.subscribers]) {
      if (sub.filter(ev)) this.send(sub, bytes);
    }
  }

  /** Tell firehose subscribers the set of workers changed. */
  publishWorkers(): void {
    const bytes = frame("workers", this.workers());
    for (const sub of [...this.subscribers]) {
      if (sub.all) this.send(sub, bytes);
    }
  }

  /** SSE stream of every job, log and workers event, preceded by a snapshot of all jobs and workers. */
  subscribeAll(): Response {
    const snapshot = frame("snapshot", { jobs: this.store.list(), workers: this.workers() });
    return this.response(() => true, snapshot, true);
  }

  /** SSE stream for one job, preceded by a snapshot of the job and its buffered logs. Undefined if unknown. */
  subscribeJob(jobId: string): Response | undefined {
    const job = this.store.get(jobId);
    if (!job) return undefined;
    const snapshot = frame("snapshot", { job, logs: this.logsFor(jobId) });
    const filter = (ev: SchedulerEvent) => (ev.type === "job" ? ev.job.id === jobId : ev.jobId === jobId);
    return this.response(filter, snapshot, false);
  }

  /** Stop the heartbeat, detach from the scheduler and end every stream. */
  close(): void {
    if (this.heartbeat) clearInterval(this.heartbeat);
    this.heartbeat = null;
    this.detach?.();
    this.detach = null;
    for (const sub of [...this.subscribers]) this.drop(sub);
  }

  // ---- internals ---------------------------------------------------------

  private response(filter: Subscriber["filter"], snapshot: Uint8Array, all: boolean): Response {
    return new Response(this.stream(filter, snapshot, all), { headers: SSE_HEADERS });
  }

  /** Exposed for tests that want the raw stream without a Response. */
  stream(filter: Subscriber["filter"], snapshot: Uint8Array, all = false): ReadableStream<Uint8Array> {
    let sub: Subscriber | undefined;
    return new ReadableStream<Uint8Array>(
      {
        start: (controller) => {
          sub = { controller, filter, all };
          controller.enqueue(snapshot);
          this.subscribers.add(sub);
        },
        // Fires when the client disconnects.
        cancel: () => {
          if (sub) this.subscribers.delete(sub);
        },
      },
      new CountQueuingStrategy({ highWaterMark: this.highWaterMark }),
    );
  }

  private broadcast(bytes: Uint8Array): void {
    for (const sub of [...this.subscribers]) this.send(sub, bytes);
  }

  private send(sub: Subscriber, bytes: Uint8Array): void {
    const size = sub.controller.desiredSize;
    // null: the stream is closed. <= 0: the client has highWaterMark unread
    // frames and is too slow to keep up. Drop rather than buffer forever.
    if (size === null || size <= 0) {
      this.drop(sub);
      return;
    }
    try {
      sub.controller.enqueue(bytes);
    } catch {
      this.drop(sub);
    }
  }

  private drop(sub: Subscriber): void {
    this.subscribers.delete(sub);
    try {
      sub.controller.close();
    } catch {
      // already closed or errored
    }
  }

  private recordLog(jobId: string, line: string): void {
    let buf = this.logs.get(jobId);
    if (!buf) {
      if (this.logs.size >= this.maxLogJobs) {
        // Map iterates in insertion order: the first key is the oldest job.
        const oldest = this.logs.keys().next().value;
        if (oldest !== undefined) this.logs.delete(oldest);
      }
      buf = [];
      this.logs.set(jobId, buf);
    }
    buf.push(line);
    if (buf.length > this.maxLogLines) buf.splice(0, buf.length - this.maxLogLines);
  }
}

export type { Job };
