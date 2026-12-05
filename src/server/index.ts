/**
 * Entry point: wires Store, RealClock, an Executor, Scheduler and EventHub
 * together and serves HTTP + SSE + the worker WebSocket.
 *
 *   PORT          default 3000
 *   DISPATCH_DB   default dispatch.db
 *   EXECUTOR      "workers" (default): separate worker processes over /worker
 *                 "local": run jobs in this process on SLOTS slots
 *   SLOTS         default 2 (EXECUTOR=local only)
 *   WORKER_TOKEN  default "dev"; workers must present it on connect
 */
import { Store } from "../db/store";
import { RealClock } from "../scheduler/clock";
import { FifoPolicy } from "../scheduler/policies/fifo";
import { Scheduler } from "../scheduler/scheduler";
import type { Executor, Reporter } from "../scheduler/types";
import index from "../web/index.html";
import { defaultHandlers } from "../worker/handlers";
import { LocalRunner } from "../worker/local-runner";
import { createApp } from "./app";
import { EventHub, type WorkerInfo } from "./events";
import { WorkerPool } from "./worker-pool";

const port = Number(Bun.env.PORT ?? 3000);
const dbPath = Bun.env.DISPATCH_DB ?? "dispatch.db";
const executorKind = Bun.env.EXECUTOR === "local" ? "local" : "workers";
const slots = Number(Bun.env.SLOTS ?? 2);
const workerToken = Bun.env.WORKER_TOKEN ?? "dev";
if (!Bun.env.WORKER_TOKEN && executorKind === "workers") {
  console.warn('WORKER_TOKEN not set; using "dev". Set it in production.');
}

const store = new Store(dbPath);
const clock = new RealClock();

// The executor needs the reporter and the scheduler needs the executor.
// Break the cycle with a forwarder that resolves `scheduler` at call time.
let scheduler: Scheduler;
const reporter: Reporter = {
  progress: (id, pct, message) => scheduler.progress(id, pct, message),
  succeed: (id, result) => scheduler.succeed(id, result),
  fail: (id, error, retryable) => scheduler.fail(id, error, retryable),
  log: (id, line) => scheduler.log(id, line),
  release: (id, reason) => scheduler.release(id, reason),
  slotFreed: () => scheduler.slotFreed(),
};

let hub: EventHub;
let executor: Executor;
let workers: () => WorkerInfo[];
let pool: WorkerPool | undefined;

if (executorKind === "local") {
  const runner = new LocalRunner({ slots, handlers: defaultHandlers, reporter });
  executor = runner;
  workers = () => [{ id: runner.workerId, slots: runner.slots.length, active: runner.activeJobIds() }];
} else {
  pool = new WorkerPool({ store, reporter, now: () => clock.now(), onChange: () => hub.publishWorkers() });
  executor = pool;
  workers = () => pool!.workers();
}

scheduler = new Scheduler({ store, clock, policy: new FifoPolicy(), executor });
hub = new EventHub({ store, workers });
hub.attach(scheduler);

const app = createApp({ store, scheduler, hub, workers, pool, workerToken });

// Boot. In local mode nothing can still be running a job from a previous
// process, so requeue every `running` row. With separate workers a
// reconnecting worker reconciles its running jobs itself; jobs whose worker
// never returns are handled by lease expiry in build step 3.
if (executorKind === "local") {
  const orphans = store.requeueOrphans(clock.now());
  if (orphans > 0) console.log(`requeued ${orphans} orphaned running job(s)`);
}

const server = Bun.serve({
  port,
  // Bun closes idle connections after 10s by default, which would cut every
  // SSE stream before the hub's 15s heartbeat. Must exceed the heartbeat.
  idleTimeout: 60,
  // Bun bundles the dashboard's script and stylesheet on request.
  routes: { "/": index },
  fetch: app.fetch,
  websocket: app.websocket,
  error(err) {
    console.error(err);
    return Response.json({ error: "internal error" }, { status: 500 });
  },
});

scheduler.tick();
console.log(
  `dispatch listening on ${server.url} (db=${dbPath}, executor=${executorKind}${executorKind === "local" ? `, slots=${slots}` : ""}, policy=${scheduler.policyName})`,
);
if (executorKind === "workers") {
  console.log(`workers connect to ws://localhost:${server.port}/worker — e.g. WORKER_TOKEN=${workerToken} bun run worker`);
}

let shuttingDown = false;
function shutdown(signal: string) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`\n${signal}: shutting down`);
  scheduler.stop();
  hub.close();
  server.stop(true);
  store.close();
  process.exit(0);
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
