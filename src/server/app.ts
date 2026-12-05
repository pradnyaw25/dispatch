/**
 * HTTP routes. `createApp` returns a fetch handler with no I/O of its own,
 * so tests can boot it on port 0 with an in-memory store and a VirtualClock.
 *
 * HTTP carries commands (submit, list, cancel). Everything the browser
 * watches arrives over SSE from the EventHub.
 */
import type { Server, ServerWebSocket } from "bun";
import type { JobStatus, NewJobInput, Store } from "../db/store";
import type { Scheduler } from "../scheduler/scheduler";
import type { EventHub, WorkerInfo } from "./events";
import type { WorkerPool } from "./worker-pool";

export interface AppDeps {
  store: Store;
  scheduler: Scheduler;
  hub: EventHub;
  workers: () => WorkerInfo[];
  /** When present, GET /worker upgrades to the worker WebSocket protocol. */
  pool?: WorkerPool;
  /** Bearer token workers must present on the upgrade request. */
  workerToken?: string;
}

const STATUSES: ReadonlySet<string> = new Set<JobStatus>(["queued", "running", "succeeded", "failed", "cancelled"]);

export function json(data: unknown, status = 200): Response {
  return Response.json(data, { status });
}

function badRequest(error: string): Response {
  return json({ error }, 400);
}

type ParseResult = { ok: true; input: NewJobInput } | { ok: false; error: string };

/** Hand-rolled validation for POST /jobs. Returns either the typed input or the first problem found. */
export function parseJobInput(body: unknown, dedupeKey?: string): ParseResult {
  if (typeof body !== "object" || body === null || Array.isArray(body)) {
    return { ok: false, error: "body must be a JSON object" };
  }
  const b = body as Record<string, unknown>;
  if (typeof b.type !== "string" || b.type.length === 0) return { ok: false, error: "type is required" };
  if (b.dependsOn !== undefined) return { ok: false, error: "dependsOn is not supported yet (build step 7)" };

  const input: NewJobInput = { type: b.type, payload: b.payload ?? {} };
  if (dedupeKey) input.dedupeKey = dedupeKey;

  if (b.queue !== undefined) {
    if (typeof b.queue !== "string" || b.queue.length === 0) return { ok: false, error: "queue must be a non-empty string" };
    input.queue = b.queue;
  }
  if (b.priority !== undefined) {
    if (!Number.isInteger(b.priority)) return { ok: false, error: "priority must be an integer" };
    input.priority = b.priority as number;
  }
  if (b.deadline !== undefined) {
    if (typeof b.deadline !== "number" || !Number.isFinite(b.deadline)) return { ok: false, error: "deadline must be epoch ms" };
    input.deadline = b.deadline;
  }
  if (b.runAfter !== undefined) {
    if (typeof b.runAfter !== "number" || !Number.isFinite(b.runAfter)) return { ok: false, error: "runAfter must be epoch ms" };
    input.runAfter = b.runAfter;
  }
  if (b.maxAttempts !== undefined) {
    if (!Number.isInteger(b.maxAttempts) || (b.maxAttempts as number) < 1) return { ok: false, error: "maxAttempts must be a positive integer" };
    input.maxAttempts = b.maxAttempts as number;
  }
  if (b.estMs !== undefined) {
    if (typeof b.estMs !== "number" || b.estMs < 0) return { ok: false, error: "estMs must be a non-negative number" };
    input.estMs = b.estMs;
  }
  if (b.resources !== undefined) {
    const r = b.resources;
    if (typeof r !== "object" || r === null || Array.isArray(r)) return { ok: false, error: "resources must be an object of numbers" };
    for (const [k, v] of Object.entries(r)) {
      if (typeof v !== "number" || !Number.isFinite(v)) return { ok: false, error: `resources.${k} must be a number` };
    }
    input.resources = r as Record<string, number>;
  }
  return { ok: true, input };
}

export function createApp(deps: AppDeps) {
  const { store, scheduler, hub, workers, pool, workerToken } = deps;

  async function postJob(req: Request): Promise<Response> {
    let body: unknown;
    try {
      body = await req.json();
    } catch {
      return badRequest("invalid JSON body");
    }
    const parsed = parseJobInput(body, req.headers.get("Idempotency-Key") ?? undefined);
    if (!parsed.ok) return badRequest(parsed.error);
    const { job, created } = scheduler.submit(parsed.input);
    return json({ id: job.id }, created ? 201 : 200);
  }

  function listJobs(url: URL): Response {
    const status = url.searchParams.get("status");
    if (status !== null && !STATUSES.has(status)) return badRequest(`unknown status "${status}"`);
    return json({ jobs: store.list((status as JobStatus | null) ?? undefined) });
  }

  function getJob(id: string): Response {
    const job = store.get(id);
    return job ? json({ job }) : json({ error: "not found" }, 404);
  }

  function cancelJob(id: string): Response {
    const job = scheduler.cancel(id);
    if (job) return json({ job });
    return store.get(id) ? json({ error: "job is already finished" }, 409) : json({ error: "not found" }, 404);
  }

  function jobEvents(id: string): Response {
    return hub.subscribeJob(id) ?? json({ error: "not found" }, 404);
  }

  /** Accepts `Authorization: Bearer <token>` or `?token=` (for clients that cannot set headers). */
  function workerAuthorized(req: Request, url: URL): boolean {
    if (!workerToken) return false;
    const header = req.headers.get("Authorization") ?? "";
    const presented = header.startsWith("Bearer ") ? header.slice(7) : url.searchParams.get("token");
    return presented === workerToken;
  }

  const JOB_PATH = /^\/jobs\/([^/]+)(?:\/(cancel|events))?$/;

  return {
    /** Bun.serve `fetch`. Returns undefined only after a successful WebSocket upgrade. */
    async fetch(req: Request, server?: Server<undefined>): Promise<Response | undefined> {
      const url = new URL(req.url);
      const { pathname } = url;
      const method = req.method;

      if (pathname === "/worker") {
        if (!pool || !server) return json({ error: "not found" }, 404);
        if (!workerAuthorized(req, url)) return json({ error: "unauthorized" }, 401);
        if (server.upgrade(req)) return undefined;
        return json({ error: "expected a WebSocket upgrade" }, 400);
      }

      if (pathname === "/jobs") {
        if (method === "POST") return postJob(req);
        if (method === "GET") return listJobs(url);
        return json({ error: "method not allowed" }, 405);
      }
      if (pathname === "/events" && method === "GET") return hub.subscribeAll();
      if (pathname === "/workers" && method === "GET") return json({ workers: workers() });

      const m = JOB_PATH.exec(pathname);
      if (m) {
        const id = decodeURIComponent(m[1]!);
        const action = m[2];
        if (!action && method === "GET") return getJob(id);
        if (action === "cancel" && method === "POST") return cancelJob(id);
        if (action === "events" && method === "GET") return jobEvents(id);
        return json({ error: "method not allowed" }, 405);
      }

      return json({ error: "not found" }, 404);
    },

    /** Bun.serve `websocket` handlers, forwarding socket lifecycle to the pool. */
    websocket: {
      open(ws: ServerWebSocket<undefined>) {
        pool?.onOpen(ws);
      },
      message(ws: ServerWebSocket<undefined>, message: string | Buffer) {
        pool?.onMessage(ws, typeof message === "string" ? message : message.toString());
      },
      close(ws: ServerWebSocket<undefined>) {
        pool?.onClose(ws);
      },
    },
  };
}
