import { describe, expect, it, vi } from "vitest";
import { Queue, QueueFullError, QueueTimeoutError } from "../src/index.js";
import { sleep, waitForDrain, waitUntil } from "./helpers.js";

describe("Queue", () => {
  it("processes jobs in FIFO order", async () => {
    const queue = new Queue<number>();
    const seen: number[] = [];

    queue.add(1);
    queue.add(2);
    queue.add(3);
    queue.process((job) => {
      seen.push(job.data);
    });

    await waitForDrain(queue);

    expect(seen).toEqual([1, 2, 3]);
    expect(queue.completed).toBe(3);
    expect(queue.failed).toBe(0);
  });

  it("processes higher priority jobs first and preserves FIFO for ties", async () => {
    const queue = new Queue<string>();
    const seen: string[] = [];

    queue.add("low", { priority: -1 });
    queue.add("normal-a");
    queue.add("high", { priority: 10 });
    queue.add("normal-b");
    queue.process((job) => {
      seen.push(`${job.data}:${job.priority}`);
    });

    await waitForDrain(queue);

    expect(seen).toEqual(["high:10", "normal-a:0", "normal-b:0", "low:-1"]);
  });

  it("uses defaultPriority when a job does not define priority", async () => {
    const queue = new Queue<string>({ defaultPriority: 3 });
    const job = queue.add("defaulted");

    expect(job.priority).toBe(3);
  });

  it("does not preempt active jobs when a higher priority job is added", async () => {
    const queue = new Queue<string>({ concurrency: 1 });
    const seen: string[] = [];

    queue.process(async (job) => {
      seen.push(job.data);
      await sleep(job.data === "active" ? 15 : 1);
    });

    queue.add("active", { priority: 0 });
    await waitUntil(() => queue.active === 1);
    queue.add("high", { priority: 100 });

    await waitForDrain(queue);

    expect(seen).toEqual(["active", "high"]);
  });

  it("orders pending jobs by priority while a worker is busy", async () => {
    const queue = new Queue<string>({ concurrency: 1 });
    const seen: string[] = [];

    queue.process(async (job) => {
      seen.push(job.data);
      await sleep(job.data === "first" ? 15 : 1);
    });

    queue.add("first");
    await waitUntil(() => queue.active === 1);
    queue.add("low", { priority: -10 });
    queue.add("high", { priority: 10 });
    queue.add("normal");

    await waitForDrain(queue);

    expect(seen).toEqual(["first", "high", "normal", "low"]);
  });

  it("does not exceed the configured concurrency", async () => {
    const queue = new Queue<number>({ concurrency: 2 });
    let active = 0;
    let maxActive = 0;

    queue.process(async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await sleep(10);
      active -= 1;
    });

    for (let index = 0; index < 8; index += 1) {
      queue.add(index);
    }

    await waitForDrain(queue);

    expect(maxActive).toBeLessThanOrEqual(2);
    expect(queue.completed).toBe(8);
  });

  it("retries failed jobs and emits retry events", async () => {
    const queue = new Queue<string>({ retryDelay: 1 });
    const retryEvents: number[] = [];
    let attempts = 0;

    queue.on("retry", ({ nextAttempt }) => {
      retryEvents.push(nextAttempt);
    });

    queue.process(async () => {
      attempts += 1;

      if (attempts < 3) {
        throw new Error("try again");
      }
    });

    queue.add("payload", { retries: 2 });

    await waitForDrain(queue);

    expect(attempts).toBe(3);
    expect(retryEvents).toEqual([2, 3]);
    expect(queue.completed).toBe(1);
    expect(queue.failed).toBe(0);
  });

  it("uses defaultRetries when job retries are not provided", async () => {
    const queue = new Queue<string>({ defaultRetries: 1, retryDelay: 1 });
    let attempts = 0;

    queue.process(() => {
      attempts += 1;
      throw new Error("always fails");
    });

    queue.add("payload");
    await waitForDrain(queue);

    expect(attempts).toBe(2);
    expect(queue.failed).toBe(1);
  });

  it("lets per-job retries override defaultRetries", async () => {
    const queue = new Queue<string>({ defaultRetries: 3, retryDelay: 1 });
    let attempts = 0;

    queue.process(() => {
      attempts += 1;
      throw new Error("always fails");
    });

    queue.add("payload", { retries: 0 });
    await waitForDrain(queue);

    expect(attempts).toBe(1);
    expect(queue.failed).toBe(1);
  });

  it("fails jobs when timeout is exceeded", async () => {
    const queue = new Queue<string>();
    const failed = vi.fn();

    queue.on("failed", failed);
    queue.process(async () => {
      await sleep(20);
    });

    queue.add("slow", { timeout: 1 });

    await waitForDrain(queue);

    expect(queue.completed).toBe(0);
    expect(queue.failed).toBe(1);
    expect(failed).toHaveBeenCalledTimes(1);
    expect(failed.mock.calls[0]?.[0].error).toBeInstanceOf(QueueTimeoutError);
  });

  it("uses defaultTimeout when a job does not define timeout", async () => {
    const queue = new Queue<string>({ defaultTimeout: 1 });

    queue.process(async () => {
      await sleep(20);
    });

    queue.add("slow");
    await waitForDrain(queue);

    expect(queue.failed).toBe(1);
  });

  it("lets per-job timeout override defaultTimeout", async () => {
    const queue = new Queue<string>({ defaultTimeout: 1 });

    queue.process(async () => {
      await sleep(5);
    });

    queue.add("less-slow", { timeout: 30 });
    await waitForDrain(queue);

    expect(queue.completed).toBe(1);
    expect(queue.failed).toBe(0);
  });

  it("honors delayed jobs", async () => {
    const queue = new Queue<string>();
    const startedAt: number[] = [];
    const createdAt = Date.now();

    queue.process((job) => {
      startedAt.push(Date.now() - createdAt);
      expect(job.data).toBe("later");
    });

    queue.add("later", { delay: 20 });

    await waitForDrain(queue);

    expect(startedAt[0]).toBeGreaterThanOrEqual(15);
  });

  it("applies priority after delayed jobs become ready", async () => {
    const queue = new Queue<string>();
    const seen: string[] = [];

    queue.pause();
    queue.add("delayed-low", { delay: 5, priority: -1 });
    queue.add("delayed-high", { delay: 5, priority: 5 });
    queue.process((job) => {
      seen.push(job.data);
    });

    await sleep(10);
    queue.resume();
    await waitForDrain(queue);

    expect(seen).toEqual(["delayed-high", "delayed-low"]);
  });

  it("pauses and resumes processing", async () => {
    const queue = new Queue<number>();
    const seen: number[] = [];

    queue.pause();
    queue.process((job) => {
      seen.push(job.data);
    });

    queue.add(1);
    queue.add(2);
    await sleep(5);

    expect(seen).toEqual([]);
    expect(queue.pending).toBe(2);

    queue.resume();
    await waitForDrain(queue);

    expect(seen).toEqual([1, 2]);
  });

  it("clears pending and delayed jobs without cancelling active jobs", async () => {
    const queue = new Queue<string>({ concurrency: 1 });
    const seen: string[] = [];

    queue.process(async (job) => {
      seen.push(job.data);
      await sleep(10);
    });

    queue.add("active");
    await waitUntil(() => queue.active === 1);
    queue.add("pending");
    queue.add("delayed", { delay: 50 });

    expect(queue.pending).toBe(2);

    queue.clear();
    expect(queue.pending).toBe(0);
    expect(queue.active).toBe(1);

    await waitForDrain(queue);

    expect(seen).toEqual(["active"]);
    expect(queue.completed).toBe(1);
  });

  it("processes jobs added after an initial drain", async () => {
    const queue = new Queue<number>();
    const seen: number[] = [];

    queue.process((job) => {
      seen.push(job.data);
    });

    queue.add(1);
    await waitForDrain(queue);
    queue.add(2);
    await waitForDrain(queue);

    expect(seen).toEqual([1, 2]);
  });

  it("allows process options to override constructor concurrency", async () => {
    const queue = new Queue<number>({ concurrency: 1 });
    let active = 0;
    let maxActive = 0;

    queue.process(
      async () => {
        active += 1;
        maxActive = Math.max(maxActive, active);
        await sleep(10);
        active -= 1;
      },
      { concurrency: 3 }
    );

    for (let index = 0; index < 6; index += 1) {
      queue.add(index);
    }

    await waitForDrain(queue);

    expect(maxActive).toBe(3);
  });

  it("enforces maxSize", () => {
    const queue = new Queue<number>({ maxSize: 1 });

    queue.add(1);

    expect(() => queue.add(2)).toThrow(QueueFullError);
  });

  it("includes active jobs in maxSize", async () => {
    const queue = new Queue<number>({ maxSize: 1 });

    queue.process(async () => {
      await sleep(10);
    });

    queue.add(1);
    await waitUntil(() => queue.active === 1);

    expect(() => queue.add(2)).toThrow(QueueFullError);

    await waitForDrain(queue);
  });

  it("processes a sync handler that throws without leaking #running", async () => {
    const queue = new Queue<number>();

    queue.process(() => {
      throw new Error("sync boom");
    });

    queue.add(1);
    await waitForDrain(queue);

    expect(queue.failed).toBe(1);
    expect(queue.active).toBe(0);

    queue.add(2);
    await waitForDrain(queue);

    expect(queue.failed).toBe(2);
    expect(queue.active).toBe(0);
  });

  it("delayed jobs use a monotonic clock so wall-clock jumps do not stall them", async () => {
    const queue = new Queue<string>();
    const seen: string[] = [];
    const realDateNow = Date.now;
    const offset = 60_000;

    try {
      queue.process((job) => {
        seen.push(job.data);
      });

      queue.add("delayed", { delay: 20 });

      Date.now = () => realDateNow.call(Date) - offset;

      await waitForDrain(queue);

      expect(seen).toEqual(["delayed"]);
    } finally {
      Date.now = realDateNow;
    }
  });

  it("unrefs the delayed-jobs timer by default so it does not keep the event loop alive", () => {
    const realSetTimeout = globalThis.setTimeout;
    const handles: NodeJS.Timeout[] = [];
    const spy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((
      callback: (...args: unknown[]) => void,
      delay?: number,
      ...args: unknown[]
    ) => {
      const handle = realSetTimeout(callback, delay, ...args);
      handles.push(handle);
      return handle;
    }) as typeof setTimeout);

    try {
      const queue = new Queue<number>();
      queue.add(1, { delay: 60_000 });

      expect(handles.length).toBeGreaterThan(0);
      const timer = handles.at(-1) as NodeJS.Timeout;
      expect(timer.hasRef()).toBe(false);

      queue.clear();
    } finally {
      spy.mockRestore();
    }
  });

  it("keeps the delayed-jobs timer referenced when unrefTimers is false", () => {
    const realSetTimeout = globalThis.setTimeout;
    const handles: NodeJS.Timeout[] = [];
    const spy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((
      callback: (...args: unknown[]) => void,
      delay?: number,
      ...args: unknown[]
    ) => {
      const handle = realSetTimeout(callback, delay, ...args);
      handles.push(handle);
      return handle;
    }) as typeof setTimeout);

    try {
      const queue = new Queue<number>({ unrefTimers: false });
      queue.add(1, { delay: 60_000 });

      expect(handles.length).toBeGreaterThan(0);
      const timer = handles.at(-1) as NodeJS.Timeout;
      expect(timer.hasRef()).toBe(true);

      queue.clear();
    } finally {
      spy.mockRestore();
    }
  });

  it("cleans ready queue references after completed jobs are consumed", async () => {
    const queue = new Queue<number>();

    for (let index = 0; index < 1_100; index += 1) {
      queue.add(index);
    }

    queue.process(() => undefined);
    await waitForDrain(queue);

    expect(queue.pending).toBe(0);
    expect(queue.active).toBe(0);
    expect(queue.completed).toBe(1_100);
    expect(queue.size).toBe(0);
  });
});
