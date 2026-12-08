import { describe, expect, it, vi } from "vitest";
import { Queue, QueueDuplicateIdError, QueueTimeoutError } from "../src/index.js";
import { sleep } from "./helpers.js";

describe("execution and lifecycle regressions", () => {
  it.each(["timeout", "cancel"] as const)("holds the slot until a %s handler settles", async (mode) => {
    const queue = new Queue<number>({ concurrency: 1, unrefTimers: false });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const starts: number[] = [];
    queue.process(async (job) => {
      starts.push(job.data);
      if (job.data === 1) await gate;
    });
    const first = queue.add(1, mode === "timeout" ? { timeout: 5 } : {});
    queue.add(2);
    await sleep(20);
    if (mode === "cancel") queue.cancel(first.id);
    await sleep(5);
    try {
      expect(first.signal.aborted).toBe(true);
      expect(queue.active).toBe(1);
      expect(starts).toEqual([1]);
    } finally { release(); }
    await queue.onIdle();
    expect(starts).toEqual([1, 2]);
    expect(queue.failed).toBe(1);
    expect(queue.completed).toBe(1);
  });

  it("uses a fresh signal when retrying a timed-out attempt", async () => {
    const queue = new Queue<number>({ retryDelay: 1, unrefTimers: false });
    const signals: AbortSignal[] = [];
    queue.process(async (job) => {
      signals.push(job.signal);
      if (job.attempts === 1) await sleep(30);
      else expect(job.signal.aborted).toBe(false);
    });
    queue.add(1, { timeout: 10, retries: 1 });
    await queue.onIdle();
    expect(signals).toHaveLength(2);
    expect(signals[0]?.reason).toBeInstanceOf(QueueTimeoutError);
    expect(signals[1]?.aborted).toBe(false);
    expect(queue.completed).toBe(1);
  });

  it("isolates throwing listeners and telemetry from job accounting", async () => {
    const queue = new Queue<number>({ defaultRetries: 2, telemetry: {
      onSpan: () => { throw new Error("telemetry"); },
    } });
    const handler = vi.fn(() => undefined);
    const completed = vi.fn();
    queue.on("active", () => { throw new Error("active"); });
    queue.on("completed", () => { throw new Error("completed"); });
    queue.on("completed", completed);
    queue.process(handler);
    queue.add(1);
    queue.add(2);
    await queue.onIdle();
    expect(handler).toHaveBeenCalledTimes(2);
    expect(completed).toHaveBeenCalledTimes(2);
    expect(queue.active).toBe(0);
    expect(queue.failed).toBe(0);
    expect(queue.completed).toBe(2);
  });

  it("rolls back registry state for invalid bulk input", () => {
    const queue = new Queue<number>();
    expect(() => queue.addBulk([
      { data: 1, options: { id: "first" } },
      { data: 2, options: { id: "first" } },
    ])).toThrow(QueueDuplicateIdError);
    expect(queue.getJob("first")).toBeUndefined();
    expect(queue.size).toBe(0);
    expect(() => queue.add(3, { id: "first" })).not.toThrow();
    queue.clear();
  });

  it("does not confuse a removed job with a new job sharing its ID", async () => {
    const queue = new Queue<number>();
    const seen: number[] = [];
    queue.add(1, { id: "same" });
    queue.remove("same");
    queue.add(2, { id: "same", priority: 10 });
    queue.process(job => { seen.push(job.data); });
    await queue.onIdle();
    expect(seen).toEqual([2]);
    expect(queue.size).toBe(0);
  });

  it("resolves idle waiters after clearing or removing the last job", async () => {
    const queue = new Queue<number>();
    const job = queue.add(1);
    const idle = queue.onIdle();
    queue.remove(job.id);
    await idle;
    queue.add(2, { delay: 10000 });
    const nextIdle = queue.onIdle();
    queue.clear();
    await nextIdle;
    expect(queue.size).toBe(0);
  });

  it("terminates cleanly if the retry policy throws", async () => {
    const queue = new Queue<number>({
      defaultRetries: 1,
      shouldRetry: () => { throw new Error("policy"); },
    });
    queue.process(() => { throw new Error("handler"); });
    queue.add(1);
    await queue.onIdle();
    expect(queue.active).toBe(0);
    expect(queue.failed).toBe(1);
    expect(queue.size).toBe(0);
  });

  it("does not spend a rate-limit token on an empty drain", async () => {
    const queue = new Queue<number>({ rateLimit: { max: 1, perMs: 10000 } });
    queue.process(() => undefined);
    queue.add(1);
    expect(queue.active).toBe(1);
    await queue.onIdle();
  });
});
