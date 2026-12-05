# Build step 3: leases, heartbeats, reaper

Status: **deferred** (walkthrough written 2026-12-04, not implemented).
Steps 1 and 2 are committed. Retries with backoff and cancellation from the
CLAUDE.md step 3 list already exist; this document covers what is left.

## The problem leases solve

A job's `lease_until` is set at claim time and never touched again. If a
worker's socket closes, the pool releases its jobs, which covers crashes and
clean exits. It does not cover a worker whose process is alive but wedged, or
a network partition where TCP takes minutes to notice. Those jobs stay
`running` forever. A lease is a promise with an expiry: the worker must keep
renewing it, and if it stops, the server takes the job back.

Numbers from CLAUDE.md: 5 second heartbeat, 15 second lease, so a worker can
miss two heartbeats before losing its jobs.

## Changes by layer

### Store (`src/db/store.ts`, `src/db/schema.ts`)

- `extendLeases(jobIds, leaseUntil, now)`: one
  `UPDATE ... WHERE id IN (...) AND status = 'running'`. Build the placeholder
  list from the array length; `bun:sqlite` has no array binding.
- `expiredLeases(now)`: `SELECT * FROM jobs WHERE status = 'running' AND lease_until <= ?`.
- `nextLeaseExpiry(now)`: `SELECT MIN(lease_until) ... WHERE status = 'running'`,
  `null` when nothing is running.
- Add `CREATE INDEX jobs_lease ON jobs(status, lease_until)`. The existing
  index starts with `run_after` and does not help these queries.
- The progress statement also sets `lease_until = $lease`; `flushProgress`
  gains a `leaseUntil` parameter. Progress extends the lease via the
  once-per-second flush.

### Scheduler (`src/scheduler/scheduler.ts`, `types.ts`)

- `heartbeat(jobIds)` joins `Reporter`. Calls `extendLeases` with
  `now + leaseMs` and updates `leaseUntil` on cached running jobs. No emit.
- `reap(now)` runs at the start of every tick, before `loadReady`. Each
  expired job is released with reason "lease expired" and, unlike a release
  from a disconnect, `executor.cancel(id)` is also called: the worker may be
  alive and must stop, and the pool must drop the job from that worker's
  active set so a late `done` is ignored. Split `release` into the public
  method the pool calls and a private one with a `notifyExecutor` flag.
- `rearm` takes `min(nextRunAfter, nextLeaseExpiry)`.
- `flushProgress` passes `now + leaseMs` through.
- Boot: because ticks reap, a restart automatically requeues running jobs
  whose lease expired. Keep `requeueOrphans` for `EXECUTOR=local` only.

### WorkerPool (`src/server/worker-pool.ts`)

- On `heartbeat`, forward only ids in that worker's active set to
  `reporter.heartbeat`.
- `sweep(now)`: close any worker whose `lastSeen` is older than the lease
  length, then call `onClose` on it to release its jobs (with `FakeSocket`,
  `close()` does not fire `onClose`; `onClose` is idempotent). Without this a
  silent worker keeps advertising free slots. Give the pool a `Clock` and arm
  one timer per sweep interval while any worker is connected.

### LocalRunner (`src/worker/local-runner.ts`)

In-process jobs never heartbeat, so a local job longer than 15 seconds would
be reaped. Add `heartbeatMs` (default 5000, 0 disables) with a real
`setInterval` calling `reporter.heartbeat(activeJobIds())`, and a public
`sendHeartbeat()` for tests.

### WorkerClient

Already sends `heartbeat { jobIds }` every 5 seconds. Nothing to do.

## Tests

- Store: `extendLeases` touches only running rows among the ids;
  `expiredLeases` / `nextLeaseExpiry`; a progress flush moves `lease_until`.
- Scheduler (VirtualClock): timer armed at `now + leaseMs` after a claim;
  heartbeat pushes the lease and the timer; advancing past the lease with no
  heartbeat reaps (queued, error "lease expired", `executor.cancel` called,
  slot free); reaped job at `maxAttempts` fails; progress flush keeps a
  non-heartbeating job alive; two jobs with different leases reap only the
  expired one and re-arm for the other.
- Pool: heartbeat with a foreign id forwards only owned ids; `sweep` closes a
  stale worker and releases its jobs; a recently heartbeating worker survives.
- End to end: scheduler `leaseMs: 300`, `WorkerClient` with `heartbeatMs: 0`
  on a blocking job; advance the VirtualClock past the lease and assert the
  job is released and the worker got `cancel`. Then `heartbeatMs: 50`,
  advancing the clock in small steps while real heartbeats arrive, and assert
  the job stays `running`.
