/**
 * Store: the only module that speaks SQL.
 *
 * Two rules:
 *  - The store never reads the wall clock. Every method that records a time
 *    takes `now` from the caller, who gets it from the injected Clock. That
 *    keeps the VirtualClock meaningful for anything touching the database.
 *  - Raw rows (`JobRow`, JSON columns as TEXT) and domain objects (`Job`,
 *    parsed, camelCase) are distinct types, converted once at this boundary.
 */
import { Database, type SQLQueryBindings } from "bun:sqlite";
import { SCHEMA } from "./schema";

export type JobStatus = "queued" | "running" | "succeeded" | "failed" | "cancelled";

/** Raw row shape as SQLite returns it. */
export interface JobRow {
  id: string;
  type: string;
  payload: string;
  queue: string;
  priority: number;
  status: JobStatus;
  progress: number;
  message: string | null;
  attempts: number;
  max_attempts: number;
  worker_id: string | null;
  lease_until: number | null;
  run_after: number;
  deadline: number | null;
  est_ms: number | null;
  resources: string | null;
  dedupe_key: string | null;
  pending_deps: number;
  result: string | null;
  error: string | null;
  created_at: number;
  queued_at: number | null;
  updated_at: number;
}

/** Domain object handed to the scheduler, server and UI. */
export interface Job {
  id: string;
  type: string;
  payload: unknown;
  queue: string;
  priority: number;
  status: JobStatus;
  progress: number;
  message: string | null;
  attempts: number;
  maxAttempts: number;
  workerId: string | null;
  leaseUntil: number | null;
  runAfter: number;
  deadline: number | null;
  estMs: number | null;
  resources: Record<string, number> | null;
  dedupeKey: string | null;
  pendingDeps: number;
  result: unknown;
  error: string | null;
  createdAt: number;
  queuedAt: number | null;
  updatedAt: number;
}

export interface NewJobInput {
  type: string;
  payload: unknown;
  queue?: string;
  priority?: number;
  deadline?: number;
  resources?: Record<string, number>;
  maxAttempts?: number;
  /** Epoch ms before which the job is not eligible. Defaults to 0 (now). */
  runAfter?: number;
  estMs?: number;
  /** Idempotency key: inserting the same key twice returns the existing job. */
  dedupeKey?: string;
}

export interface ProgressUpdate {
  id: string;
  pct: number;
  message?: string | null;
}

export function rowToJob(row: JobRow): Job {
  return {
    id: row.id,
    type: row.type,
    payload: JSON.parse(row.payload),
    queue: row.queue,
    priority: row.priority,
    status: row.status,
    progress: row.progress,
    message: row.message,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    workerId: row.worker_id,
    leaseUntil: row.lease_until,
    runAfter: row.run_after,
    deadline: row.deadline,
    estMs: row.est_ms,
    resources: row.resources === null ? null : JSON.parse(row.resources),
    dedupeKey: row.dedupe_key,
    pendingDeps: row.pending_deps,
    result: row.result === null ? null : JSON.parse(row.result),
    error: row.error,
    createdAt: row.created_at,
    queuedAt: row.queued_at,
    updatedAt: row.updated_at,
  };
}

export class Store {
  private readonly db: Database;

  // Prepared once; bun:sqlite caches statements, and binding by $name keeps
  // the call sites readable.
  private readonly stmts;

  constructor(path: string = ":memory:") {
    this.db = new Database(path, { create: true, strict: true });
    this.db.exec("PRAGMA journal_mode = WAL");
    this.db.exec("PRAGMA synchronous = NORMAL");
    this.db.exec("PRAGMA busy_timeout = 5000");
    this.db.exec(SCHEMA);

    const q = <Row = JobRow>(sql: string) => this.db.query<Row, SQLQueryBindings>(sql);
    this.stmts = {
      insert: q(`
        INSERT INTO jobs (id, type, payload, queue, priority, status, max_attempts, run_after,
                          deadline, est_ms, resources, dedupe_key, created_at, queued_at, updated_at)
        VALUES ($id, $type, $payload, $queue, $priority, 'queued', $maxAttempts, $runAfter,
                $deadline, $estMs, $resources, $dedupeKey, $now, $now, $now)
        ON CONFLICT(dedupe_key) DO NOTHING`),
      byId: q(`SELECT * FROM jobs WHERE id = $id`),
      byDedupeKey: q(`SELECT * FROM jobs WHERE dedupe_key = $key`),
      listAll: q(`SELECT * FROM jobs ORDER BY created_at DESC`),
      listByStatus: q(`SELECT * FROM jobs WHERE status = $status ORDER BY created_at DESC`),
      // Served by the jobs_queue(status, run_after, created_at) index: range
      // scan, no sort.
      loadReady: q(`
        SELECT * FROM jobs
        WHERE status = 'queued' AND run_after <= $now AND pending_deps = 0
        ORDER BY created_at ASC
        LIMIT $limit`),
      // The status guard is what makes claiming atomic: a cancel or a rival
      // claim that landed first makes this return no row.
      claim: q(`
        UPDATE jobs
        SET status = 'running', worker_id = $worker, lease_until = $lease,
            attempts = attempts + 1, updated_at = $now
        WHERE id = $id AND status = 'queued'
        RETURNING *`),
      progress: q(`
        UPDATE jobs SET progress = $pct, message = COALESCE($message, message), updated_at = $now
        WHERE id = $id AND status = 'running'`),
      succeed: q(`
        UPDATE jobs
        SET status = 'succeeded', progress = 1, result = $result, error = NULL, worker_id = NULL,
            lease_until = NULL, updated_at = $now
        WHERE id = $id AND status = 'running'
        RETURNING *`),
      fail: q(`
        UPDATE jobs
        SET status = 'failed', error = $error, worker_id = NULL, lease_until = NULL, updated_at = $now
        WHERE id = $id AND status = 'running'
        RETURNING *`),
      requeue: q(`
        UPDATE jobs
        SET status = 'queued', run_after = $runAfter, error = $error, worker_id = NULL,
            lease_until = NULL, progress = 0, message = NULL, queued_at = $now, updated_at = $now
        WHERE id = $id AND status = 'running'
        RETURNING *`),
      cancel: q(`
        UPDATE jobs
        SET status = 'cancelled', worker_id = NULL, lease_until = NULL, updated_at = $now
        WHERE id = $id AND status IN ('queued', 'running')
        RETURNING *`),
      requeueOrphans: q(`
        UPDATE jobs
        SET status = 'queued', worker_id = NULL, lease_until = NULL, progress = 0, message = NULL,
            queued_at = $now, updated_at = $now
        WHERE status = 'running'`),
      nextRunAfter: q<{ next: number | null }>(`
        SELECT MIN(run_after) AS next FROM jobs WHERE status = 'queued' AND run_after > $now`),
    };
  }

  close(): void {
    this.db.close();
  }

  /**
   * Insert a job. With a dedupeKey that already exists, returns the existing
   * job and `created: false`.
   */
  insert(input: NewJobInput, now: number): { job: Job; created: boolean } {
    const id = Bun.randomUUIDv7();
    const changes = this.stmts.insert.run({
      id,
      type: input.type,
      payload: JSON.stringify(input.payload ?? null),
      queue: input.queue ?? "default",
      priority: input.priority ?? 0,
      maxAttempts: input.maxAttempts ?? 3,
      runAfter: input.runAfter ?? 0,
      deadline: input.deadline ?? null,
      estMs: input.estMs ?? null,
      resources: input.resources ? JSON.stringify(input.resources) : null,
      dedupeKey: input.dedupeKey ?? null,
      now,
    }).changes;

    if (changes === 1) {
      const row = this.stmts.byId.get({ id });
      if (!row) throw new Error(`job ${id} vanished after insert`);
      return { job: rowToJob(row), created: true };
    }
    // ON CONFLICT DO NOTHING fired: the key exists.
    const existing = this.stmts.byDedupeKey.get({ key: input.dedupeKey ?? null });
    if (!existing) throw new Error(`insert of job ${id} made no changes and no dedupe match`);
    return { job: rowToJob(existing), created: false };
  }

  get(id: string): Job | undefined {
    const row = this.stmts.byId.get({ id });
    return row ? rowToJob(row) : undefined;
  }

  list(status?: JobStatus): Job[] {
    const rows = status ? this.stmts.listByStatus.all({ status }) : this.stmts.listAll.all({});
    return rows.map(rowToJob);
  }

  /** Jobs eligible to run at `now`, oldest first. The scheduler's input. */
  loadReady(now: number, limit = 1000): Job[] {
    return this.stmts.loadReady.all({ now, limit }).map(rowToJob);
  }

  /** Atomically move a queued job to running. Returns undefined if it was no longer queued. */
  claim(id: string, workerId: string, leaseUntil: number, now: number): Job | undefined {
    const row = this.stmts.claim.get({ id, worker: workerId, lease: leaseUntil, now });
    return row ? rowToJob(row) : undefined;
  }

  updateProgress(update: ProgressUpdate, now: number): void {
    this.stmts.progress.run({ id: update.id, pct: update.pct, message: update.message ?? null, now });
  }

  /** Apply many progress updates in one transaction. Callers buffer; the store flushes. */
  flushProgress(updates: ProgressUpdate[], now: number): void {
    if (updates.length === 0) return;
    this.db.transaction((batch: ProgressUpdate[]) => {
      for (const u of batch) this.updateProgress(u, now);
    })(updates);
  }

  /** Terminal success. Returns undefined if the job was not running (e.g. cancelled underneath). */
  succeed(id: string, result: unknown, now: number): Job | undefined {
    const row = this.stmts.succeed.get({ id, result: JSON.stringify(result ?? null), now });
    return row ? rowToJob(row) : undefined;
  }

  /** Terminal failure. Returns undefined if the job was not running. */
  fail(id: string, error: string, now: number): Job | undefined {
    const row = this.stmts.fail.get({ id, error, now });
    return row ? rowToJob(row) : undefined;
  }

  /** Put a running job back in the queue, eligible at `runAfter`. Attempts are kept. */
  requeue(id: string, runAfter: number, error: string | null, now: number): Job | undefined {
    const row = this.stmts.requeue.get({ id, runAfter, error, now });
    return row ? rowToJob(row) : undefined;
  }

  /**
   * Cancel a queued or running job. Returns the updated job and the status it
   * had before, so the caller knows whether a worker must be told to abort.
   * Returns undefined if the job was already terminal or does not exist.
   */
  cancel(id: string, now: number): { job: Job; previousStatus: JobStatus } | undefined {
    return this.db.transaction(() => {
      const before = this.stmts.byId.get({ id });
      if (!before) return undefined;
      const row = this.stmts.cancel.get({ id, now });
      if (!row) return undefined;
      return { job: rowToJob(row), previousStatus: before.status };
    })();
  }

  /**
   * Requeue every `running` job. Used at boot while all execution is
   * in-process: nothing can still be running them. Step 3 narrows this to
   * expired leases once separate workers exist. Returns the number requeued.
   */
  requeueOrphans(now: number): number {
    return this.stmts.requeueOrphans.run({ now }).changes;
  }

  /** Earliest future run_after among queued jobs, or null. Used to arm the scheduler timer. */
  nextRunAfter(now: number): number | null {
    return this.stmts.nextRunAfter.get({ now })?.next ?? null;
  }
}
