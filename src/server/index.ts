/**
 * Entry point: wires Store, RealClock, LocalRunner, Scheduler and EventHub
 * together and serves HTTP + SSE.
 *
 *   PORT         default 3000
 *   DISPATCH_DB  default dispatch.db
 *   SLOTS        default 2 (in-process execution slots)
 */
import { Store } from "../db/store";
import { RealClock } from "../scheduler/clock";
import { FifoPolicy } from "../scheduler/policies/fifo";
import { Scheduler } from "../scheduler/scheduler";
import type { Reporter } from "../scheduler/types";
import { defaultHandlers } from "../worker/handlers";
import { LocalRunner } from "../worker/local-runner";
import { createApp } from "./app";
import { EventHub } from "./events";
import index from "../web/index.html";

const port = Number(Bun.env.PORT ?? 3000);
const dbPath = Bun.env.DISPATCH_DB ?? "dispatch.db";
const slots = Number(Bun.env.SLOTS ?? 2);

const store = new Store(dbPath);
const clock = new RealClock();

// The runner needs the reporter and the scheduler needs the executor. Break
// the cycle with a forwarder that resolves `scheduler` at call time.
let scheduler: Scheduler;
const reporter: Reporter = {
  progress: (id, pct, message) => scheduler.progress(id, pct, message),
  succeed: (id, result) => scheduler.succeed(id, result),
  fail: (id, error, retryable) => scheduler.fail(id, error, retryable),
  log: (id, line) => scheduler.log(id, line),
  slotFreed: () => scheduler.slotFreed(),
};
const runner = new LocalRunner({ slots, handlers: defaultHandlers, reporter });
scheduler = new Scheduler({ store, clock, policy: new FifoPolicy(), executor: runner });

const workers = () => [{ id: runner.workerId, slots: runner.slots.length, active: runner.activeJobIds() }];
const hub = new EventHub({ store, workers });
hub.attach(scheduler);

const app = createApp({ store, scheduler, hub, workers });

// Boot: nothing can still be running an in-process job from a previous
// process, so put every `running` row back in the queue, then pick up work.
const orphans = store.requeueOrphans(clock.now());
if (orphans > 0) console.log(`requeued ${orphans} orphaned running job(s)`);

const server = Bun.serve({
  port,
  // Bun closes idle connections after 10s by default, which would cut every
  // SSE stream before the hub's 15s heartbeat. Must exceed the heartbeat.
  idleTimeout: 60,
  // Bun bundles the dashboard's script and stylesheet on request.
  routes: { "/": index },
  fetch: app.fetch,
  error(err) {
    console.error(err);
    return Response.json({ error: "internal error" }, { status: 500 });
  },
});

scheduler.tick();
console.log(`dispatch listening on ${server.url} (db=${dbPath}, slots=${slots}, policy=${scheduler.policyName})`);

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
