# Dispatch

A job queue with live progress plus an experimental **task scheduler**, built on **Bun**.
Learning project: the point is to explore scheduling policies, not just ship a queue.

## Stack
- Bun (`Bun.serve`, built-in WebSocket, `bun:sqlite` in WAL mode), TypeScript
- No framework. Vanilla JS + `EventSource` for the UI.
- Workers are separate Bun processes.

## Architecture
- **HTTP** = commands (submit, list, cancel)
- **SSE** = everything the browser watches (job list, per-job progress/logs, scheduler metrics)
- **WebSocket** = server <-> workers (bidirectional: assign/cancel down, progress/heartbeat/results up)
- **SQLite** = single source of truth
- **Scheduler module** sits between the DB and workers: decides *when* a job becomes eligible and *which* job goes to *which* worker. Pluggable policies + a deterministic simulator.

```
 Browser --POST /jobs--> [ Bun server: HTTP · SSE · WS ] <--WS-- Workers
 Browser <--SSE-------- [ Scheduler · bun:sqlite      ]
```

## Job lifecycle
`queued -> running -> succeeded | failed | cancelled`
`running -> queued` when the lease expires, the worker dies, or a retryable error happens (with backoff via `run_after`).

## HTTP / SSE / WS API
| Route | Purpose |
|---|---|
| `POST /jobs` | `{type, payload, queue?, priority?, deadline?, resources?, dependsOn?}` -> `{id}`; supports `Idempotency-Key` |
| `GET /jobs` | list, filter by status |
| `POST /jobs/:id/cancel` | cancel queued or running |
| `GET /events` | SSE: all jobs |
| `GET /jobs/:id/events` | SSE: one job + log lines |
| `GET /scheduler/events` | SSE: scheduler metrics |
| `GET /worker` | WS upgrade for workers (token auth) |

SSE events: `snapshot` (full state, always sent first on connect, so no Last-Event-ID replay is needed), `job` (patch), `log`, `metrics`. Heartbeat comment every 15s. Drop slow subscribers (check `controller.desiredSize`).

Worker -> server: `hello {id, types, concurrency, capacity}`, `progress {jobId, pct, message}` (throttled ~10/s by the worker), `log`, `heartbeat {jobIds}`, `done`, `failed {error, retryable}`
Server -> worker: `assign {job}`, `cancel {jobId}`

## Data model
```sql
CREATE TABLE jobs (
  id TEXT PRIMARY KEY, type TEXT NOT NULL, payload TEXT NOT NULL,
  queue TEXT NOT NULL DEFAULT 'default', priority INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'queued', progress REAL NOT NULL DEFAULT 0, message TEXT,
  attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3,
  worker_id TEXT, lease_until INTEGER, run_after INTEGER NOT NULL DEFAULT 0,
  deadline INTEGER, est_ms INTEGER, resources TEXT, dedupe_key TEXT UNIQUE,
  pending_deps INTEGER NOT NULL DEFAULT 0,
  result TEXT, error TEXT, created_at INTEGER NOT NULL, queued_at INTEGER, updated_at INTEGER NOT NULL
);
CREATE INDEX jobs_queue ON jobs(status, run_after, created_at);
CREATE TABLE queues (name TEXT PRIMARY KEY, weight INTEGER NOT NULL DEFAULT 1,
  max_concurrency INTEGER, rate_per_sec REAL, burst INTEGER);
CREATE TABLE job_deps (job_id TEXT, depends_on TEXT, PRIMARY KEY (job_id, depends_on));
CREATE TABLE schedules (id TEXT PRIMARY KEY, name TEXT, cron TEXT NOT NULL, tz TEXT NOT NULL DEFAULT 'UTC',
  template TEXT NOT NULL, next_run_at INTEGER NOT NULL, last_run_at INTEGER,
  misfire TEXT NOT NULL DEFAULT 'run_once',  -- skip | run_once | catch_up
  overlap TEXT NOT NULL DEFAULT 'skip',      -- allow | skip | queue
  enabled INTEGER NOT NULL DEFAULT 1);
CREATE TABLE job_runs (job_id TEXT, type TEXT, queue TEXT, worker_id TEXT,
  queued_at INTEGER, started_at INTEGER, finished_at INTEGER, outcome TEXT);
```
Claiming is atomic: `UPDATE jobs SET status='running', ... WHERE id=? AND status='queued' RETURNING *`.

## Reliability
- **Leases:** a worker heartbeats every 5s and progress also extends the lease. A reaper requeues expired leases, or fails the job once attempts run out.
- Worker WS close -> requeue its jobs.
- On server boot, requeue `running` jobs with expired leases.
- Retry backoff: `run_after = now + 2^attempts * 1000 + jitter`.
- Progress is broadcast immediately and flushed to SQLite at most once per second (batched transaction).
- Cancelling a running job: send `cancel` to the worker, which aborts via `AbortController`; the reaper is the fallback.

## Scheduler
Event-driven `tick()` on: job submitted, job finished, worker free/connected, timer. Only one timer is armed, for `min(next schedule, next run_after, next lease expiry)`. No polling.

```ts
interface Clock { now(): number; setTimer(at: number, fn: () => void): void }   // injected -> enables simulation
interface Policy {
  name: string;
  pick(ready: Job[], ctx: { slot: Slot; now: number; stats: Stats }): Job | null;
  onFinish?(job: Job, run: Run): void;
}
```
`tick`: materialize due cron schedules -> load ready jobs (queued, `run_after <= now`, `pending_deps = 0`) -> for each free slot: filter by resource fit + limits -> `policy.pick` -> claim by id -> consume limits -> assign -> re-arm timer.

**Limits (applied before the policy):** per-queue token bucket, per-queue/per-type concurrency, dedupe keys.
**Dependencies:** when a job succeeds, decrement `pending_deps` on its dependents. When it fails, cancel its dependents.

**Policies to implement:** FIFO (baseline) · strict priority · priority + aging · weighted fair (deficit round-robin over `queues.weight`) · shortest-job-first (`est_ms` from a moving average over `job_runs`) · earliest-deadline-first · resource-aware bin packing.

**Cron:** 5-field parser (write our own or use `croner`), evaluated in the schedule's `tz`. Must have tests for DST in America/New_York (spring-forward gap, fall-back repeat), misfire policies, overlap policies, and optional jitter.

**Simulator:** reuses the real `Scheduler` with a `VirtualClock`, `:memory:` SQLite, fake workers, and a seeded random number generator. A workload spec covers arrival rates, duration distributions, deadlines, resources, and burst floods. It runs every policy on the same workload and prints a comparison table.

**Metrics** (sim + live): wait p50/p95/p99 overall and per queue, throughput, utilization, deadline miss rate, Jain's fairness index vs weights, max wait (starvation).

## Job types
1. `fake`: steps with `Bun.sleep`, reports progress, fails at random ~10% of the time
2. `resize`: `sharp`, several output sizes
3. `transcode`: `ffmpeg -progress pipe:1 -nostats`, progress from `out_time_us` / ffprobe duration, cancel = `proc.kill()`

## UI
- Jobs page: submit form, live table (status pill, progress bar, message, worker, elapsed, cancel), job drawer with live log
- Workers panel: connected workers and how busy they are
- Scheduler lab: per-queue wait sparklines, utilization, deadline misses, runtime policy switcher

## Build order
1. `Clock` abstraction, `Scheduler` with FIFO, SQLite, in-process `fake` jobs, SSE dashboard
2. Separate worker process over WS (`hello`/`assign`/`progress`/`done`)
3. Leases, heartbeats, reaper, retries/backoff, cancellation
4. Simulator + metrics; FIFO vs priority vs aging
5. Queues with weights/limits, DRR, token bucket
6. Cron schedules with misfire/overlap/DST tests
7. Dependencies (DAGs), SJF, EDF, bin packing; `resize`/`transcode` handlers
8. Scheduler lab page; chaos test (kill workers mid-job), load test (5 workers, 500 jobs)

## Conventions
- `bun test` for tests; scheduler/cron/policies must be testable with `VirtualClock` (no real timers in unit tests)
- Layout: `src/server`, `src/scheduler` (`policies/`, `cron.ts`, `limits.ts`, `sim/`), `src/worker`, `src/web`, `test/`
