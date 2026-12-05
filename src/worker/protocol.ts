/**
 * Wire protocol between the server and worker processes, over WebSocket.
 * Every message is one JSON object with a `type` field.
 *
 *   worker -> server: hello, progress, log, heartbeat, done, failed
 *   server -> worker: assign, cancel
 *
 * Parsing is by hand and strict: a malformed message yields undefined, and
 * the receiving side closes the socket rather than guessing.
 */
import type { Job } from "../db/store";

export interface HelloMessage {
  type: "hello";
  id: string;
  /** Job types this worker runs. Empty means every type. */
  types: string[];
  concurrency: number;
  /** Jobs still executing on this worker, for reconciliation after a reconnect. */
  running: string[];
}
export interface ProgressMessage {
  type: "progress";
  jobId: string;
  pct: number;
  message?: string;
}
export interface LogMessage {
  type: "log";
  jobId: string;
  line: string;
}
export interface HeartbeatMessage {
  type: "heartbeat";
  jobIds: string[];
}
export interface DoneMessage {
  type: "done";
  jobId: string;
  result: unknown;
}
export interface FailedMessage {
  type: "failed";
  jobId: string;
  error: string;
  retryable: boolean;
}
export type WorkerMessage =
  | HelloMessage
  | ProgressMessage
  | LogMessage
  | HeartbeatMessage
  | DoneMessage
  | FailedMessage;

export interface AssignMessage {
  type: "assign";
  job: Job;
}
export interface CancelMessage {
  type: "cancel";
  jobId: string;
}
export type ServerMessage = AssignMessage | CancelMessage;

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const isString = (v: unknown): v is string => typeof v === "string";
const isStringArray = (v: unknown): v is string[] => Array.isArray(v) && v.every(isString);
const isFiniteNumber = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);

function parseJson(raw: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    return undefined;
  }
}

export function parseWorkerMessage(raw: string): WorkerMessage | undefined {
  const m = parseJson(raw);
  if (!isObject(m) || !isString(m.type)) return undefined;
  switch (m.type) {
    case "hello":
      if (!isString(m.id) || m.id.length === 0) return undefined;
      if (!isStringArray(m.types) || !isStringArray(m.running)) return undefined;
      if (!Number.isInteger(m.concurrency) || (m.concurrency as number) < 1) return undefined;
      return { type: "hello", id: m.id, types: m.types, concurrency: m.concurrency as number, running: m.running };
    case "progress":
      if (!isString(m.jobId) || !isFiniteNumber(m.pct)) return undefined;
      if (m.message !== undefined && !isString(m.message)) return undefined;
      return { type: "progress", jobId: m.jobId, pct: m.pct, ...(m.message !== undefined ? { message: m.message } : {}) };
    case "log":
      if (!isString(m.jobId) || !isString(m.line)) return undefined;
      return { type: "log", jobId: m.jobId, line: m.line };
    case "heartbeat":
      if (!isStringArray(m.jobIds)) return undefined;
      return { type: "heartbeat", jobIds: m.jobIds };
    case "done":
      if (!isString(m.jobId)) return undefined;
      return { type: "done", jobId: m.jobId, result: m.result ?? null };
    case "failed":
      if (!isString(m.jobId) || !isString(m.error) || typeof m.retryable !== "boolean") return undefined;
      return { type: "failed", jobId: m.jobId, error: m.error, retryable: m.retryable };
    default:
      return undefined;
  }
}

export function parseServerMessage(raw: string): ServerMessage | undefined {
  const m = parseJson(raw);
  if (!isObject(m) || !isString(m.type)) return undefined;
  switch (m.type) {
    case "assign":
      if (!isObject(m.job) || !isString(m.job.id) || !isString(m.job.type)) return undefined;
      return { type: "assign", job: m.job as unknown as Job };
    case "cancel":
      if (!isString(m.jobId)) return undefined;
      return { type: "cancel", jobId: m.jobId };
    default:
      return undefined;
  }
}
