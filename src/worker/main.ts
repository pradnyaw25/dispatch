/**
 * Worker process entry point.
 *
 *   DISPATCH_URL   default ws://localhost:3000/worker
 *   WORKER_ID      default w-<hostname>-<pid>
 *   WORKER_TOKEN   default dev (must match the server)
 *   TYPES          comma-separated job types; default: every handler
 *   CONCURRENCY    default 2
 */
import { hostname } from "node:os";
import { WorkerClient } from "./client";
import { defaultHandlers } from "./handlers";

const types = Bun.env.TYPES?.split(",").map((t) => t.trim()).filter(Boolean);

const client = new WorkerClient({
  url: Bun.env.DISPATCH_URL ?? "ws://localhost:3000/worker",
  id: Bun.env.WORKER_ID ?? `w-${hostname()}-${process.pid}`,
  token: Bun.env.WORKER_TOKEN ?? "dev",
  types: types && types.length > 0 ? types : undefined,
  concurrency: Math.max(1, Number(Bun.env.CONCURRENCY ?? 2)),
  handlers: defaultHandlers,
  log: (line) => console.log(`[${new Date().toISOString()}] ${line}`),
});

client.start();

function shutdown(signal: string) {
  console.log(`\n${signal}: stopping worker (${client.activeJobIds().length} job(s) in flight)`);
  client.stop();
  setTimeout(() => process.exit(0), 50);
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
