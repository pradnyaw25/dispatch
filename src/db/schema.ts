/**
 * Database schema. Mirrors the data model in CLAUDE.md.
 *
 * All five tables are created up front even though early build steps only
 * use `jobs`; it costs nothing and avoids a migration later.
 */
export const SCHEMA = `
CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY, type TEXT NOT NULL, payload TEXT NOT NULL,
  queue TEXT NOT NULL DEFAULT 'default', priority INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'queued', progress REAL NOT NULL DEFAULT 0, message TEXT,
  attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3,
  worker_id TEXT, lease_until INTEGER, run_after INTEGER NOT NULL DEFAULT 0,
  deadline INTEGER, est_ms INTEGER, resources TEXT, dedupe_key TEXT UNIQUE,
  pending_deps INTEGER NOT NULL DEFAULT 0,
  result TEXT, error TEXT, created_at INTEGER NOT NULL, queued_at INTEGER, updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, run_after, created_at);

CREATE TABLE IF NOT EXISTS queues (name TEXT PRIMARY KEY, weight INTEGER NOT NULL DEFAULT 1,
  max_concurrency INTEGER, rate_per_sec REAL, burst INTEGER);

CREATE TABLE IF NOT EXISTS job_deps (job_id TEXT, depends_on TEXT, PRIMARY KEY (job_id, depends_on));

CREATE TABLE IF NOT EXISTS schedules (id TEXT PRIMARY KEY, name TEXT, cron TEXT NOT NULL, tz TEXT NOT NULL DEFAULT 'UTC',
  template TEXT NOT NULL, next_run_at INTEGER NOT NULL, last_run_at INTEGER,
  misfire TEXT NOT NULL DEFAULT 'run_once',  -- skip | run_once | catch_up
  overlap TEXT NOT NULL DEFAULT 'skip',      -- allow | skip | queue
  enabled INTEGER NOT NULL DEFAULT 1);

CREATE TABLE IF NOT EXISTS job_runs (job_id TEXT, type TEXT, queue TEXT, worker_id TEXT,
  queued_at INTEGER, started_at INTEGER, finished_at INTEGER, outcome TEXT);
`;
