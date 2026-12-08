import { performance } from "node:perf_hooks";
import { describe, expect, it, vi } from "vitest";
import {
  Queue, QueueAbortedError, QueueClosedError,
  QueueDuplicateIdError, QueueFullError, QueueTimeoutError,
} from "../src/index.js";
import { IndexedHeap } from "../src/indexed-heap.js";

describe("queue hardening", () => {
  it("removes indexed heap entries in both directions and keeps positions in sync", () => {
    const objects = Array.from({ length: 512 }, (_, value) => ({ value, heapIndex: -1 }));
    const heap = new IndexedHeap<(typeof objects)[number]>((a, b) => a.value - b.value);
    const remaining = new Set<number>();
    let seed = 0x7d394e2;
    for (let i = 0; i < 4000; i++) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      const item = (seed >>> 6) % 512;
      if (remaining.has(item)) {
        expect(heap.remove(objects[item]!)).toBe(true);
        remaining.delete(item);
      } else {
        heap.push(objects[item]!);
        remaining.add(item);
      }
      if (i % 7 === 0) {
        const first = [...remaining].sort((a, b) => a - b)[0];
        expect(heap.pop()?.value).toBe(first);
        if (first !== undefined) remaining.delete(first);
      }
      expect(heap.size).toBe(remaining.size);
    }
    const result = Array.from({ length: remaining.size }, () => heap.pop()?.value);
    expect(result).toEqual([...remaining].sort((a, b) => a - b));
    heap.push(objects[10]!);
    heap.clear();
    heap.push(objects[10]!);
    expect(heap.remove(objects[10]!)).toBe(true);
    expect(heap.remove(objects[10]!)).toBe(false);
  });

  it("keeps ready ordering under repeated churn and limits live jobs", async () => {
    const queue = new Queue<number>({ maxSize: 64 }).pause();
    const seen: number[] = [];
    queue.process((job) => { seen.push(job.data); });
    for (let i = 0; i < 63; i++) queue.add(i, { priority: i % 4 });
    for (let i = 0; i < 20_000; i++) {
      queue.add(-1, { id: "scratch", priority: -1 });
      expect(queue.remove("scratch")).toBe(true);
    }
    expect(queue.pending).toBe(63);
    queue.add(63, { priority: 3 });
    expect(() => queue.add(64)).toThrow(QueueFullError);
    await queue.close();
    expect(seen).toEqual(Array.from({ length: 64 }, (_, i) => i)
      .sort((a, b) => b % 4 - a % 4 || a - b));
  });

  it("does not rearm the same delayed timer; removing its head wakes the next job", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    const clock = vi.spyOn(performance, "now").mockImplementation(() => Date.now());
    const timer = vi.spyOn(globalThis, "setTimeout");
    try {
      const queue = new Queue<number>();
      const seen: number[] = [];
      queue.process((job) => { seen.push(job.data); });
      queue.add(100, { delay: 10, id: "head" });
      for (let i = 1; i <= 50; i++) queue.add(i, { delay: i + 20 });
      expect(timer).toHaveBeenCalledTimes(1);
      expect(queue.remove("head")).toBe(true);
      expect(timer).toHaveBeenCalledTimes(2);
      await vi.advanceTimersByTimeAsync(100);
      expect(seen).toEqual(Array.from({ length: 50 }, (_, i) => i + 1));
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      timer.mockRestore();
      clock.mockRestore();
      vi.useRealTimers();
    }
  });

  it("aborts pending signals and still respects the running slot on abortive close", async () => {
    const queue = new Queue<number>();
    let release!: () => void;
    const hold = new Promise<void>((resolve) => { release = resolve; });
    const seen: number[] = [];
    queue.process(async (job) => { seen.push(job.data); await hold; });
    const active = queue.add(1);
    const ready = queue.add(2);
    const delayed = queue.add(3, { delay: 50_000 });
    await Promise.resolve();
    const closing = queue.close({ abort: true });
    expect(queue.closed).toBe(true);
    expect(queue.pending).toBe(0);
    expect(queue.active).toBe(1);
    for (const job of [active, ready, delayed]) {
      expect(job.signal.reason).toBeInstanceOf(QueueAbortedError);
    }
    expect(() => queue.add(4)).toThrow(QueueClosedError);
    expect(() => queue.addBulk([])).toThrow(QueueClosedError);
    release();
    await closing;
    await queue.close();
    expect(seen).toEqual([1]);
    expect(queue.failed).toBe(3);
  });

  it("does not abort jobs submitted from a clear cancellation listener", async () => {
    const queue = new Queue<number>({ concurrency: 2 });
    const results: number[] = [];
    queue.process(async (job) => {
      if (job.data === 1) {
        await new Promise<void>((resolve) => {
          job.signal.addEventListener("abort", () => {
            queue.add(2);
            resolve();
          }, { once: true });
        });
      }
      results.push(job.data);
    });
    queue.add(1);
    await Promise.resolve();
    queue.clear({ abortActive: true });
    await queue.onIdle();
    expect(results.sort((a, b) => a - b)).toEqual([1, 2]);
    expect(queue.failed).toBe(1);
    expect(queue.completed).toBe(1);
  });

  it("refuses a drain with no handler without closing admissions", async () => {
    const queue = new Queue<number>().pause();
    queue.add(1);
    await expect(queue.close()).rejects.toThrow("no handler");
    expect(queue.closed).toBe(false);
    queue.process(() => {});
    await queue.close();
    expect(queue.completed).toBe(1);
    expect(queue.size).toBe(0);
  });

  it("does not accept stale admission when a bulk ID factory re-enters", () => {
    const queue = new Queue<number>({ maxSize: 2, idFactory: () => {
      queue.add(9, { id: "side-effect" });
      return "generated";
    } });
    expect(() => queue.addBulk([{ data: 1 }, { data: 2, options: { id: "two" } }]))
      .toThrow(QueueFullError);
    expect(queue.getJob("generated")).toBeUndefined();
    expect(queue.pending).toBe(1);
  });

  it("does not overwrite an ID added while preparing a later bulk item", () => {
    const queue = new Queue<number>({ idFactory: () => {
      queue.add(9, { id: "first" });
      return "generated";
    } });
    expect(() => queue.addBulk([{ data: 1, options: { id: "first" } }, { data: 2 }]))
      .toThrow(QueueDuplicateIdError);
    expect(queue.getJob("first")?.data).toBe(9);
    expect(queue.pending).toBe(1);
  });

  it("reports async observer failures without corrupting completion", async () => {
    const warning = vi.spyOn(process, "emitWarning").mockImplementation(() => {});
    try {
      const queue = new Queue<number>({ telemetry: { onSpan: async () => {
        throw new Error("async telemetry");
      } } });
      queue.once("completed", async () => { throw new Error("async listener"); });
      queue.process(() => {});
      queue.add(1);
      queue.add(2);
      await queue.onIdle();
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(queue.completed).toBe(2);
      expect(queue.failed).toBe(0);
      expect(warning.mock.calls.map(([message]) => message)).toEqual([
        "Queue callback threw: async listener",
        "Queue callback threw: async telemetry",
        "Queue callback threw: async telemetry",
      ]);
    } finally { warning.mockRestore(); }
  });

  it("detects timeouts even when the JS turn prevents the timer from firing", async () => {
    const queue = new Queue<number>();
    const failed = vi.fn();
    queue.on("failed", failed);
    queue.process(() => {
      const end = performance.now() + 15;
      while (performance.now() < end) { /* deliberate test-only blocker */ }
    });
    queue.add(1, { timeout: 5 });
    await queue.onIdle();
    expect(failed.mock.calls[0]?.[0].error).toBeInstanceOf(QueueTimeoutError);
    expect(queue.completed).toBe(0);
    expect(queue.failed).toBe(1);
  });

  it("keeps the previous handler after invalid replacement options", async () => {
    const queue = new Queue<number>();
    const handler = vi.fn();
    queue.process(handler);
    expect(() => queue.process(() => {}, { concurrency: 0 })).toThrow(RangeError);
    queue.add(1);
    await queue.onIdle();
    expect(handler).toHaveBeenCalledOnce();
  });

  it("keeps capacity and strict serialization over 5,000 mixed jobs and retries", async () => {
    const queue = new Queue<number>({ retryDelay: 0 }).pause();
    let running = 0;
    let peak = 0;
    const received = new Map<number, number>();
    queue.process(async (job) => {
      running++;
      peak = Math.max(peak, running);
      try {
        received.set(job.data, (received.get(job.data) ?? 0) + 1);
        await Promise.resolve();
        if (job.data % 5 === 0 && job.attempts === 1) throw new Error("retry");
      } finally { running--; }
    });
    queue.addBulk(Array.from({ length: 5000 }, (_, i) => ({
      data: i, options: { id: String(i), retries: 1, priority: i % 4 },
    })));
    for (let i = 0; i < 5000; i += 10) queue.cancel(String(i));
    await queue.close();
    expect(peak).toBe(1);
    expect(queue.completed).toBe(4500);
    expect(queue.failed).toBe(500);
    expect(queue.size).toBe(0);
    for (let i = 0; i < 5000; i++) {
      expect(received.get(i) ?? 0).toBe(i % 10 === 0 ? 0 : i % 5 === 0 ? 2 : 1);
    }
  });
});
