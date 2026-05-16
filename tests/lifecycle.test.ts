import { describe, expect, it, vi } from "vitest";
import { Queue, QueueAbortedError, QueueDuplicateIdError } from "../src/index.js";
import { sleep, waitForDrain, waitUntil } from "./helpers.js";

describe("Queue lifecycle", () => {
  it("onIdle() resolves immediately when the queue is already idle", async () => {
    const queue = new Queue<number>();
    queue.process(() => undefined);
    await expect(queue.onIdle()).resolves.toBeUndefined();
  });

  it("onIdle() waits until all jobs finish", async () => {
    const queue = new Queue<number>();
    const seen: number[] = [];

    queue.process((job) => {
      seen.push(job.data);
    });

    queue.add(1);
    queue.add(2);
    queue.add(3);

    await queue.onIdle();

    expect(seen).toEqual([1, 2, 3]);
    expect(queue.completed).toBe(3);
  });

  it("clear() without abortActive does not abort running jobs", async () => {
    const queue = new Queue<string>({ concurrency: 1 });
    const seen: string[] = [];

    queue.process(async (job) => {
      seen.push(job.data);
      await sleep(30);
    });

    queue.add("active");
    await waitUntil(() => queue.active === 1);
    queue.add("pending");
    queue.clear();

    expect(queue.pending).toBe(0);
    expect(queue.active).toBe(1);

    await waitForDrain(queue);
    expect(seen).toEqual(["active"]);
    expect(queue.completed).toBe(1);
  });

  it("clear({ abortActive: true }) aborts running jobs via signal", async () => {
    const queue = new Queue<string>();
    let signalAborted = false;

    queue.process(async (job) => {
      await new Promise<void>((resolve) => {
        job.signal.addEventListener("abort", () => {
          signalAborted = true;
          resolve();
        });
      });
    });

    queue.add("work");
    await waitUntil(() => queue.active === 1);
    queue.clear({ abortActive: true });

    await sleep(20);
    expect(signalAborted).toBe(true);
  });

  it("clear() with delayed jobs does not leave a timer that keeps the process alive", () => {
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
      const timerBefore = handles.at(-1) as NodeJS.Timeout;
      expect(timerBefore.hasRef()).toBe(false);

      queue.clear();
    } finally {
      spy.mockRestore();
    }
  });

  it("duplicate job id throws QueueDuplicateIdError", () => {
    const queue = new Queue<string>();
    queue.add("a", { id: "same-id" });
    expect(() => queue.add("b", { id: "same-id" })).toThrow(QueueDuplicateIdError);
  });

  it("duplicate id is allowed after the original job completes", async () => {
    const queue = new Queue<string>();
    queue.process(() => undefined);
    queue.add("first", { id: "reuse-id" });
    await waitForDrain(queue);

    expect(() => queue.add("second", { id: "reuse-id" })).not.toThrow();
    await waitForDrain(queue);
    expect(queue.completed).toBe(2);
  });

  it("process() called twice emits a process warning", async () => {
    const queue = new Queue<string>();
    const warnings: { name: string; message: string; code?: string }[] = [];

    const onWarning = (w: { name: string; message: string; code?: string }) => {
      warnings.push(w);
    };

    globalThis.process.on("warning", onWarning);

    try {
      queue.process(() => undefined);
      queue.process(() => undefined);

      // process.emitWarning fires on next tick — wait for it
      await new Promise((resolve) => setImmediate(resolve));
    } finally {
      globalThis.process.off("warning", onWarning);
    }

    expect(warnings.some((w) => w.name === "QueueWarning")).toBe(true);
  });

  it("delay exceeding 2^31 - 1 ms throws RangeError", () => {
    const queue = new Queue<number>();
    expect(() => queue.add(1, { delay: 2_147_483_648 })).toThrow(RangeError);
  });

  it("cancelled pending jobs do not reduce cancelled active job count", async () => {
    const queue = new Queue<number>({ concurrency: 1 });

    queue.process(async () => {
      await sleep(50);
    });

    queue.add(1);
    await waitUntil(() => queue.active === 1);
    const pending = queue.add(2);

    queue.cancel(pending.id);

    await waitForDrain(queue);

    expect(queue.completed).toBe(1);
    expect(queue.failed).toBe(1);
  });

  it("stress test: 10k jobs with concurrency 50 all complete", async () => {
    const queue = new Queue<number>({ concurrency: 50 });

    queue.process(() => undefined);

    for (let i = 0; i < 10_000; i++) {
      queue.add(i);
    }

    await waitForDrain(queue);

    expect(queue.completed).toBe(10_000);
    expect(queue.failed).toBe(0);
    expect(queue.pending).toBe(0);
    expect(queue.active).toBe(0);
  }, 15_000);

  it("error event is emitted even without a user error listener", async () => {
    const queue = new Queue<string>();
    const failed = vi.fn();

    queue.on("failed", failed);
    queue.process(() => {
      throw new Error("unlistened");
    });

    queue.add("payload");
    await waitForDrain(queue);

    expect(failed).toHaveBeenCalledTimes(1);
    expect(queue.failed).toBe(1);
  });

  it("cancelled job that is pending emits error event alongside failed", async () => {
    const queue = new Queue<string>();
    const errorEvents: unknown[] = [];

    queue.on("error", (e) => errorEvents.push(e));

    queue.add("x", { id: "cancel-me", delay: 500 });
    queue.cancel("cancel-me");

    await sleep(5);

    expect(queue.failed).toBe(1);
    expect(errorEvents[0]).toBeInstanceOf(QueueAbortedError);

    queue.clear();
  });
});
