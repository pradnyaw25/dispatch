import { describe, expect, test } from "bun:test";
import { parseServerMessage, parseWorkerMessage } from "../src/worker/protocol";

const enc = (v: unknown) => JSON.stringify(v);

describe("parseWorkerMessage", () => {
  test("accepts every valid message shape", () => {
    expect(parseWorkerMessage(enc({ type: "hello", id: "w1", types: ["fake"], concurrency: 2, running: [] })))
      .toEqual({ type: "hello", id: "w1", types: ["fake"], concurrency: 2, running: [] });
    expect(parseWorkerMessage(enc({ type: "progress", jobId: "j", pct: 0.5, message: "half" })))
      .toEqual({ type: "progress", jobId: "j", pct: 0.5, message: "half" });
    expect(parseWorkerMessage(enc({ type: "progress", jobId: "j", pct: 1 }))).toEqual({ type: "progress", jobId: "j", pct: 1 });
    expect(parseWorkerMessage(enc({ type: "log", jobId: "j", line: "hi" }))).toEqual({ type: "log", jobId: "j", line: "hi" });
    expect(parseWorkerMessage(enc({ type: "heartbeat", jobIds: ["a", "b"] }))).toEqual({ type: "heartbeat", jobIds: ["a", "b"] });
    expect(parseWorkerMessage(enc({ type: "done", jobId: "j", result: { n: 1 } }))).toEqual({ type: "done", jobId: "j", result: { n: 1 } });
    expect(parseWorkerMessage(enc({ type: "done", jobId: "j" }))).toEqual({ type: "done", jobId: "j", result: null });
    expect(parseWorkerMessage(enc({ type: "failed", jobId: "j", error: "boom", retryable: true })))
      .toEqual({ type: "failed", jobId: "j", error: "boom", retryable: true });
  });

  test("rejects malformed messages", () => {
    const bad = [
      "not json",
      enc(null),
      enc([]),
      enc({}),
      enc({ type: "nope" }),
      enc({ type: "hello", id: "", types: [], concurrency: 1, running: [] }),
      enc({ type: "hello", id: "w", types: "fake", concurrency: 1, running: [] }),
      enc({ type: "hello", id: "w", types: [], concurrency: 0, running: [] }),
      enc({ type: "hello", id: "w", types: [], concurrency: 1.5, running: [] }),
      enc({ type: "hello", id: "w", types: [], concurrency: 1 }),
      enc({ type: "progress", jobId: "j", pct: "half" }),
      enc({ type: "progress", jobId: "j", pct: NaN }),
      enc({ type: "progress", jobId: "j", pct: 1, message: 5 }),
      enc({ type: "log", jobId: "j" }),
      enc({ type: "heartbeat", jobIds: [1] }),
      enc({ type: "done" }),
      enc({ type: "failed", jobId: "j", error: "e" }),
      enc({ type: "failed", jobId: "j", error: 1, retryable: true }),
    ];
    for (const raw of bad) expect(parseWorkerMessage(raw)).toBeUndefined();
  });
});

describe("parseServerMessage", () => {
  test("accepts assign and cancel, rejects the rest", () => {
    expect(parseServerMessage(enc({ type: "assign", job: { id: "j", type: "fake" } }))).toEqual({ type: "assign", job: { id: "j", type: "fake" } as never });
    expect(parseServerMessage(enc({ type: "cancel", jobId: "j" }))).toEqual({ type: "cancel", jobId: "j" });
    for (const raw of ["x", enc({ type: "assign" }), enc({ type: "assign", job: { id: 1 } }), enc({ type: "cancel" }), enc({ type: "hello" })]) {
      expect(parseServerMessage(raw)).toBeUndefined();
    }
  });
});
