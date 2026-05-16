import { describe, expect, it, vi } from "vitest";
import { Queue, QueueAbortedError, QueueTimeoutError } from "../src/index.js";
import { sleep, waitForDrain } from "./helpers.js";

describe("Queue cancellation", () => {
  it("cancel() of an active job sets signal.aborted and counts as failed", async () => {
    const queue = new Queue<string>();
    let capturedSignal: AbortSignal | undefined;

    queue.process(async (job) => {
      capturedSignal = job.signal;
      await sleep(100);
    });

    const job = queue.add("work");
    // Give the handler time to start
    await sleep(10);
    expect(queue.active).toBe(1);

    const result = queue.cancel(job.id);
    expect(result).toBe(true);

    await waitForDrain(queue);

    expect(capturedSignal?.aborted).toBe(true);
    expect(capturedSignal?.reason).toBeInstanceOf(QueueAbortedError);
    expect(queue.failed).toBe(1);
    expect(queue.completed).toBe(0);
    expect(queue.active).toBe(0);
  });

  it("cancel() of a ready job removes it and emits failed without calling the handler", async () => {
    const queue = new Queue<string>({ concurrency: 1 });
    const handler = vi.fn(async () => {
      await sleep(50);
    });
    const failed = vi.fn();

    queue.on("failed", failed);
    queue.process(handler);

    queue.add("blocker");
    const pending = queue.add("pending-cancel");

    await sleep(5);
    expect(queue.active).toBe(1);
    expect(queue.pending).toBe(1);

    const result = queue.cancel(pending.id);
    expect(result).toBe(true);
    expect(queue.pending).toBe(0);

    await waitForDrain(queue);

    expect(handler).toHaveBeenCalledTimes(1);
    expect(failed).toHaveBeenCalledTimes(1);
    expect(failed.mock.calls[0]?.[0].error).toBeInstanceOf(QueueAbortedError);
    expect(queue.failed).toBe(1);
  });

  it("cancel() of a delayed job removes it and emits failed", async () => {
    const queue = new Queue<string>();
    const failed = vi.fn();

    queue.on("failed", failed);
    queue.process(() => undefined);

    const job = queue.add("delayed", { delay: 500 });
    expect(queue.pending).toBe(1);

    queue.cancel(job.id);
    expect(queue.pending).toBe(0);

    await sleep(5);

    expect(failed).toHaveBeenCalledTimes(1);
    expect(failed.mock.calls[0]?.[0].error).toBeInstanceOf(QueueAbortedError);
    expect(queue.failed).toBe(1);
  });

  it("cancel() returns false for unknown job ids", () => {
    const queue = new Queue<string>();
    expect(queue.cancel("nonexistent")).toBe(false);
  });

  it("timeout aborts the signal with QueueTimeoutError", async () => {
    const queue = new Queue<string>();
    let capturedSignal: AbortSignal | undefined;

    queue.process(async (job) => {
      capturedSignal = job.signal;
      await sleep(200);
    });

    queue.add("slow", { timeout: 20 });
    await waitForDrain(queue);

    expect(capturedSignal?.aborted).toBe(true);
    expect(capturedSignal?.reason).toBeInstanceOf(QueueTimeoutError);
    expect(queue.failed).toBe(1);
  });

  it("cancelled active jobs do not retry even when retries remain", async () => {
    const queue = new Queue<string>({ defaultRetries: 3 });

    queue.process(async () => {
      await sleep(100);
    });

    const job = queue.add("retriable");
    await sleep(10);
    queue.cancel(job.id);
    await waitForDrain(queue);

    expect(queue.failed).toBe(1);
    expect(queue.completed).toBe(0);
  });

  it("job.signal is accessible immediately from the add() snapshot", () => {
    const queue = new Queue<string>();
    const job = queue.add("data");
    expect(job.signal).toBeInstanceOf(AbortSignal);
    expect(job.signal.aborted).toBe(false);
  });
});
