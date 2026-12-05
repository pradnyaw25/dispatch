/**
 * WorkerClient: the worker-process side of the protocol.
 *
 * Connects to the server, announces itself, runs assigned jobs through
 * executeJob, and reports back. Reconnects with backoff; running jobs keep
 * running across a disconnect and are reconciled by the next `hello`.
 * Terminal messages (done/failed) and logs are queued while disconnected;
 * progress is lossy by design and is throttled to ~10/s per job.
 */
import type { Job } from "../db/store";
import { executeJob } from "./execute";
import type { Handler } from "./handlers";
import { parseServerMessage, type ProgressMessage, type WorkerMessage } from "./protocol";

export interface WorkerClientOptions {
  url: string;
  id: string;
  token?: string;
  /** Job types this worker runs. Defaults to every key of `handlers`. */
  types?: string[];
  concurrency: number;
  handlers: Record<string, Handler>;
  sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
  random?: () => number;
  heartbeatMs?: number;
  progressIntervalMs?: number;
  reconnectBaseMs?: number;
  reconnectMaxMs?: number;
  log?: (line: string) => void;
}

type Timer = ReturnType<typeof setTimeout>;

interface Throttle {
  lastSentAt: number;
  pending: ProgressMessage | null;
  timer: Timer | null;
}

export class WorkerClient {
  readonly id: string;
  private readonly opts: WorkerClientOptions;
  private readonly types: string[];
  private readonly heartbeatMs: number;
  private readonly progressIntervalMs: number;
  private readonly reconnectBaseMs: number;
  private readonly reconnectMaxMs: number;
  private readonly log: (line: string) => void;

  private ws: WebSocket | null = null;
  private stopped = true;
  private attempt = 0;
  private reconnectTimer: Timer | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private readonly active = new Map<string, AbortController>();
  private readonly outbox: string[] = [];
  private readonly throttles = new Map<string, Throttle>();
  private connectWaiters: Array<() => void> = [];

  connected = false;

  constructor(opts: WorkerClientOptions) {
    this.opts = opts;
    this.id = opts.id;
    this.types = opts.types ?? Object.keys(opts.handlers);
    // An empty list would mean "every type" on the wire, which is never what
    // a worker with no handlers intends.
    if (this.types.length === 0) throw new Error("WorkerClient needs at least one job type");
    this.heartbeatMs = opts.heartbeatMs ?? 5_000;
    this.progressIntervalMs = opts.progressIntervalMs ?? 100;
    this.reconnectBaseMs = opts.reconnectBaseMs ?? 500;
    this.reconnectMaxMs = opts.reconnectMaxMs ?? 5_000;
    this.log = opts.log ?? (() => {});
  }

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.connect();
  }

  /** Disconnect and stop reconnecting. Running jobs are aborted unless told otherwise. */
  stop({ abortJobs = true }: { abortJobs?: boolean } = {}): void {
    this.stopped = true;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
    this.stopHeartbeat();
    if (abortJobs) {
      for (const ctl of this.active.values()) ctl.abort(new Error("worker stopping"));
    }
    const ws = this.ws;
    this.ws = null;
    this.connected = false;
    ws?.close(1000, "worker stopping");
  }

  /** Resolves once the socket is open and hello has been sent. */
  whenConnected(): Promise<void> {
    if (this.connected) return Promise.resolve();
    return new Promise((resolve) => this.connectWaiters.push(resolve));
  }

  activeJobIds(): string[] {
    return [...this.active.keys()];
  }

  // ---- connection --------------------------------------------------------

  private connect(): void {
    const { url, token } = this.opts;
    const ws = token ? new WebSocket(url, { headers: { Authorization: `Bearer ${token}` } }) : new WebSocket(url);
    this.ws = ws;

    ws.onopen = () => {
      if (this.ws !== ws) return;
      this.connected = true;
      this.attempt = 0;
      this.log(`connected to ${url} as ${this.id}`);
      this.send({ type: "hello", id: this.id, types: this.types, concurrency: this.opts.concurrency, running: this.activeJobIds() }, { queue: false });
      for (const data of this.outbox.splice(0)) ws.send(data);
      this.startHeartbeat();
      for (const resolve of this.connectWaiters.splice(0)) resolve();
    };

    ws.onmessage = (ev) => {
      const msg = parseServerMessage(typeof ev.data === "string" ? ev.data : String(ev.data));
      if (!msg) return;
      if (msg.type === "assign") void this.run(msg.job);
      else this.active.get(msg.jobId)?.abort(new Error("cancelled"));
    };

    ws.onclose = (ev) => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.connected = false;
      this.stopHeartbeat();
      if (!this.stopped) {
        const delay = Math.min(this.reconnectMaxMs, this.reconnectBaseMs * 2 ** this.attempt);
        this.attempt++;
        this.log(`disconnected (${ev.code} ${ev.reason || "no reason"}); reconnecting in ${delay}ms`);
        this.reconnectTimer = setTimeout(() => {
          this.reconnectTimer = null;
          if (!this.stopped) this.connect();
        }, delay);
      }
    };

    ws.onerror = () => {
      // The close event follows and handles reconnection.
    };
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    if (this.heartbeatMs <= 0) return;
    this.heartbeatTimer = setInterval(() => {
      this.send({ type: "heartbeat", jobIds: this.activeJobIds() }, { queue: false });
    }, this.heartbeatMs);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
  }

  /** `queue: true` holds the message until the next connection; progress and heartbeats are dropped instead. */
  private send(msg: WorkerMessage, { queue }: { queue: boolean }): void {
    const data = JSON.stringify(msg);
    if (this.connected && this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(data);
      return;
    }
    if (queue) this.outbox.push(data);
  }

  // ---- jobs --------------------------------------------------------------

  private async run(job: Job): Promise<void> {
    if (this.active.has(job.id)) return; // duplicate assign
    const controller = new AbortController();
    this.active.set(job.id, controller);
    this.log(`assigned ${job.type} ${job.id}`);

    const result = await executeJob(
      job,
      this.opts.handlers,
      {
        progress: (pct, message) => this.progress(job.id, pct, message),
        log: (line) => this.send({ type: "log", jobId: job.id, line }, { queue: true }),
      },
      { signal: controller.signal, sleep: this.opts.sleep, random: this.opts.random },
    );

    this.clearThrottle(job.id);
    this.active.delete(job.id);
    switch (result.outcome) {
      case "succeeded":
        this.send({ type: "done", jobId: job.id, result: result.result }, { queue: true });
        break;
      case "failed":
        this.send({ type: "failed", jobId: job.id, error: result.error, retryable: result.retryable }, { queue: true });
        break;
      case "aborted":
        break; // the server initiated this (or we are stopping); nothing to report
    }
    this.log(`${result.outcome} ${job.id}`);
  }

  /** At most one progress message per job per progressIntervalMs; the latest value wins. */
  private progress(jobId: string, pct: number, message?: string): void {
    const msg: ProgressMessage = { type: "progress", jobId, pct, ...(message !== undefined ? { message } : {}) };
    let t = this.throttles.get(jobId);
    if (!t) {
      t = { lastSentAt: -Infinity, pending: null, timer: null };
      this.throttles.set(jobId, t);
    }
    const now = Date.now();
    const elapsed = now - t.lastSentAt;
    if (elapsed >= this.progressIntervalMs) {
      t.lastSentAt = now;
      t.pending = null;
      this.send(msg, { queue: false });
      return;
    }
    t.pending = msg;
    if (!t.timer) {
      t.timer = setTimeout(() => {
        t.timer = null;
        if (t.pending) {
          t.lastSentAt = Date.now();
          this.send(t.pending, { queue: false });
          t.pending = null;
        }
      }, this.progressIntervalMs - elapsed);
    }
  }

  private clearThrottle(jobId: string): void {
    const t = this.throttles.get(jobId);
    if (t?.timer) clearTimeout(t.timer);
    this.throttles.delete(jobId);
  }
}
