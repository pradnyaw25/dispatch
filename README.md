# Dispatch

A job queue with live progress and an experimental **task scheduler**, built on [Bun](https://bun.com).

Dispatch is a learning project. The point is to explore scheduling policies, not just to ship a queue: the scheduler is a pluggable module between SQLite and the workers, and every policy will run against the same workloads in a deterministic simulator.

## How it works

```
 Browser --POST /jobs--> [ Bun server: HTTP · SSE · WS ] <--WS-- Worker processes
 Browser <--SSE-------- [ Scheduler · bun:sqlite      ]
```

- **HTTP** carries commands: submit, list, cancel.
- **SSE** carries everything the browser watches: a full snapshot on connect, then job patches, log lines and worker changes.
- **WebSocket** connects worker processes: `assign` and `cancel` go down, `progress`, `log`, `heartbeat`, `done` and `failed` come up.
- **SQLite** (WAL mode) is the single source of truth. Claims are atomic `UPDATE ... WHERE status = 'queued' RETURNING *`.
- The **Scheduler** is event-driven: one `tick()` on submit, finish, slot freed or timer, with exactly one timer armed for the next interesting moment. No polling. Every time-dependent decision goes through an injected `Clock`, so tests and the simulator run on a `VirtualClock` with no real timers.

Job lifecycle: `queued -> running -> succeeded | failed | cancelled`, with `running -> queued` on a retryable failure (exponential backoff with jitter) or when a worker disconnects.

## Quick start

```bash
bun install
```

Start the server (dashboard at http://localhost:3000):

```bash
WORKER_TOKEN=dev bun run dev
```

Start one or more workers in other terminals:

```bash
WORKER_TOKEN=dev bun run worker
```

Submit a job from the dashboard, or with curl:

```bash
curl -s -X POST localhost:3000/jobs -H 'Content-Type: application/json' \
  -d '{"type":"fake","payload":{"steps":5,"stepMs":500,"failRate":0.1}}'
```

Watch everything as it happens:

```bash
curl -N localhost:3000/events
```

For a single-process demo with no worker, run the server with `EXECUTOR=local`.

### Configuration

| Variable | Default | Meaning |
|---|---|---|
| `PORT` | `3000` | HTTP port |
| `DISPATCH_DB` | `dispatch.db` | SQLite file |
| `EXECUTOR` | `workers` | `workers` (separate processes over `/worker`) or `local` (in-process) |
| `SLOTS` | `2` | In-process slots when `EXECUTOR=local` |
| `WORKER_TOKEN` | `dev` | Bearer token workers must present |

Worker process: `DISPATCH_URL` (default `ws://localhost:3000/worker`), `WORKER_ID`, `WORKER_TOKEN`, `CONCURRENCY` (default 2), `TYPES` (comma-separated job types; default all handlers).

## API

| Route | Purpose |
|---|---|
| `POST /jobs` | `{type, payload, queue?, priority?, deadline?, resources?, maxAttempts?, runAfter?}` → `{id}`. Supports `Idempotency-Key`. |
| `GET /jobs?status=` | List jobs, optionally filtered |
| `GET /jobs/:id` | One job |
| `POST /jobs/:id/cancel` | Cancel a queued or running job |
| `GET /events` | SSE: `snapshot`, then `job`, `log`, `workers` |
| `GET /jobs/:id/events` | SSE: `snapshot` with buffered logs, then that job's events |
| `GET /workers` | Connected workers and their active jobs |
| `GET /worker` | WebSocket upgrade for workers (`Authorization: Bearer <token>`) |

## Status

Following the build order in [CLAUDE.md](CLAUDE.md):

- [x] **1.** Clock abstraction, FIFO scheduler, SQLite store, in-process `fake` jobs, SSE dashboard
- [x] **2.** Separate worker processes over WebSocket, typed slots, batched progress writes
- [ ] **3.** Leases, heartbeats, reaper ([design](docs/step-3-leases.md))
- [ ] **4.** Deterministic simulator and metrics; FIFO vs priority vs aging
- [ ] **5.** Queues with weights and limits, deficit round-robin, token bucket
- [ ] **6.** Cron schedules with misfire, overlap and DST tests
- [ ] **7.** Dependencies (DAGs), shortest-job-first, earliest-deadline-first, bin packing; `resize` and `transcode` handlers
- [ ] **8.** Scheduler lab page, chaos test, load test

## Development

```bash
bun test
```

```bash
bun check
```

Layout: `src/db` (schema, store), `src/scheduler` (clock, scheduler, policies), `src/server` (HTTP, SSE hub, worker pool), `src/worker` (handlers, execution core, worker client), `src/web` (dashboard), `test/`.

All scheduler, store and pool tests run on a `VirtualClock` and an in-memory database. The end-to-end tests boot a real server on a random port and connect real worker clients over WebSocket.
