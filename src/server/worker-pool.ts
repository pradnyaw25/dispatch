/**
 * WorkerPool: an Executor whose slots belong to worker processes connected
 * over WebSocket. Each connected worker contributes `concurrency` slots,
 * each tagged with the job types that worker runs.
 *
 * Socket lifecycle is driven from the outside (onOpen / onMessage /
 * onClose), so the pool can be tested with a fake socket object and no
 * network at all.
 */
import type { Store } from "../db/store";
import type { Executor, Reporter, Slot } from "../scheduler/types";
import { parseWorkerMessage, type HelloMessage, type ServerMessage } from "../worker/protocol";
import type { WorkerInfo } from "./events";
import type { Job } from "../db/store";

/** The subset of a server-side WebSocket the pool needs. Bun's ServerWebSocket satisfies it. */
export interface WorkerSocket {
  send(data: string): unknown;
  close(code?: number, reason?: string): unknown;
}

export interface WorkerPoolOptions {
  store: Store;
  reporter: Reporter;
  now: () => number;
  /** Called when a worker joins or leaves, so the UI can refresh its workers panel. */
  onChange?: () => void;
}

interface ConnectedWorker {
  id: string;
  ws: WorkerSocket;
  types: ReadonlySet<string> | undefined;
  concurrency: number;
  active: Set<string>;
  connectedAt: number;
  lastSeen: number;
}

export class WorkerPool implements Executor {
  private readonly store: Store;
  private readonly reporter: Reporter;
  private readonly now: () => number;
  private readonly onChange: () => void;

  private readonly byId = new Map<string, ConnectedWorker>();
  /** null until the socket has said hello. */
  private readonly bySocket = new Map<WorkerSocket, ConnectedWorker | null>();
  private readonly owner = new Map<string, string>(); // jobId -> workerId

  constructor(opts: WorkerPoolOptions) {
    this.store = opts.store;
    this.reporter = opts.reporter;
    this.now = opts.now;
    this.onChange = opts.onChange ?? (() => {});
  }

  // ---- Executor ----------------------------------------------------------

  freeSlots(): Slot[] {
    const slots: Slot[] = [];
    for (const w of this.byId.values()) {
      for (let i = w.active.size; i < w.concurrency; i++) {
        slots.push({ id: `${w.id}:${i}`, workerId: w.id, types: w.types });
      }
    }
    return slots;
  }

  assign(slot: Slot, job: Job): void {
    const w = this.byId.get(slot.workerId);
    if (!w) {
      // Cannot happen within one synchronous tick, but never leave a claimed job stranded.
      this.reporter.release(job.id, `worker ${slot.workerId} is not connected`);
      return;
    }
    w.active.add(job.id);
    this.owner.set(job.id, w.id);
    this.send(w, { type: "assign", job });
  }

  /**
   * Tell the owning worker to abort. The slot is freed right away: a worker
   * reports nothing for an aborted job (the scheduler already wrote
   * `cancelled`), so waiting on it would leak the slot. A late `done` or
   * `failed` for the job is ignored because it is no longer active.
   */
  cancel(jobId: string): void {
    const workerId = this.owner.get(jobId);
    const w = workerId === undefined ? undefined : this.byId.get(workerId);
    if (!w) return;
    this.finish(w, jobId);
    this.send(w, { type: "cancel", jobId });
  }

  // ---- socket lifecycle --------------------------------------------------

  onOpen(ws: WorkerSocket): void {
    this.bySocket.set(ws, null);
  }

  onMessage(ws: WorkerSocket, raw: string): void {
    const w = this.bySocket.get(ws);
    if (w === undefined) return; // not one of ours
    const msg = parseWorkerMessage(raw);
    if (!msg) {
      ws.close(1008, "malformed message");
      return;
    }
    if (w === null) {
      if (msg.type !== "hello") {
        ws.close(1008, "hello expected");
        return;
      }
      this.register(ws, msg);
      return;
    }
    w.lastSeen = this.now();
    switch (msg.type) {
      case "hello":
        ws.close(1008, "duplicate hello");
        return;
      case "heartbeat":
        return; // lastSeen already updated; leases arrive in build step 3
      case "progress":
        if (w.active.has(msg.jobId)) this.reporter.progress(msg.jobId, msg.pct, msg.message);
        return;
      case "log":
        if (w.active.has(msg.jobId)) this.reporter.log(msg.jobId, msg.line);
        return;
      case "done":
        if (!w.active.has(msg.jobId)) return;
        this.finish(w, msg.jobId); // slot is free before the report
        this.reporter.succeed(msg.jobId, msg.result);
        return;
      case "failed":
        if (!w.active.has(msg.jobId)) return;
        this.finish(w, msg.jobId);
        this.reporter.fail(msg.jobId, msg.error, msg.retryable);
        return;
    }
  }

  onClose(ws: WorkerSocket): void {
    const w = this.bySocket.get(ws);
    this.bySocket.delete(ws);
    if (!w) return;
    if (this.byId.get(w.id) !== w) return; // already replaced by a newer connection
    this.byId.delete(w.id);
    const active = [...w.active];
    w.active.clear();
    for (const jobId of active) {
      this.owner.delete(jobId);
      this.reporter.release(jobId, "worker disconnected");
    }
    this.onChange();
  }

  // ---- observation -------------------------------------------------------

  workers(): WorkerInfo[] {
    return [...this.byId.values()]
      .sort((a, b) => a.id.localeCompare(b.id))
      .map((w) => ({ id: w.id, slots: w.concurrency, active: [...w.active] }));
  }

  // ---- internals ---------------------------------------------------------

  /**
   * A worker announced itself. If the id is already connected (a restart or
   * a reconnect racing its own close), the older socket is dropped. Jobs the
   * worker says it is still running are adopted if the store agrees;
   * otherwise it is told to cancel them, because the server has since
   * requeued or cancelled them.
   */
  private register(ws: WorkerSocket, hello: HelloMessage): void {
    const stale = new Set<string>();
    const existing = this.byId.get(hello.id);
    if (existing) {
      for (const id of existing.active) stale.add(id);
      this.bySocket.delete(existing.ws);
      this.byId.delete(hello.id);
      try {
        existing.ws.close(1000, "replaced by a new connection");
      } catch {
        // already gone
      }
    }

    const w: ConnectedWorker = {
      id: hello.id,
      ws,
      types: hello.types.length > 0 ? new Set(hello.types) : undefined,
      concurrency: hello.concurrency,
      active: new Set(),
      connectedAt: this.now(),
      lastSeen: this.now(),
    };
    this.bySocket.set(ws, w);
    this.byId.set(w.id, w);

    for (const jobId of hello.running) {
      const job = this.store.get(jobId);
      if (job && job.status === "running" && job.workerId === w.id) {
        w.active.add(jobId);
        this.owner.set(jobId, w.id);
        stale.delete(jobId);
      } else {
        this.send(w, { type: "cancel", jobId });
      }
    }
    for (const jobId of stale) {
      this.owner.delete(jobId);
      this.reporter.release(jobId, "worker reconnected without the job");
    }

    this.onChange();
    this.reporter.slotFreed(); // new capacity: let the scheduler fill it
  }

  private finish(w: ConnectedWorker, jobId: string): void {
    w.active.delete(jobId);
    this.owner.delete(jobId);
  }

  private send(w: ConnectedWorker, msg: ServerMessage): void {
    try {
      w.ws.send(JSON.stringify(msg));
    } catch {
      // The socket is dead; its close event will release the jobs.
    }
  }
}
