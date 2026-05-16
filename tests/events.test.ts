import { describe, expect, it, vi } from "vitest";
import { Queue } from "../src/index.js";
import { waitForDrain } from "./helpers.js";

describe("Queue events", () => {
  it("emits active and completed events with job snapshots and handler result", async () => {
    const queue = new Queue<string>();
    const active = vi.fn();
    const completed = vi.fn();

    queue.on("active", active);
    queue.on("completed", completed);
    queue.process((job) => `done:${job.data}:${job.priority}`);
    queue.add("mail", { id: "job-1", priority: 7 });

    await waitForDrain(queue);

    expect(active).toHaveBeenCalledTimes(1);
    expect(active.mock.calls[0]?.[0]).toMatchObject({
      id: "job-1",
      data: "mail",
      priority: 7,
      attempts: 1
    });
    expect(active.mock.calls[0]?.[0].startedAt).toEqual(expect.any(Number));

    expect(completed).toHaveBeenCalledTimes(1);
    expect(completed.mock.calls[0]?.[0]).toMatchObject({
      id: "job-1",
      data: "mail",
      priority: 7,
      attempts: 1
    });
    expect(completed.mock.calls[0]?.[1]).toBe("done:mail:7");
  });

  it("emits retry with the failed attempt and next attempt metadata", async () => {
    const queue = new Queue<string>({ retryDelay: 1 });
    const retry = vi.fn();
    let attempts = 0;

    queue.on("retry", retry);
    queue.process(() => {
      attempts += 1;

      if (attempts === 1) {
        throw new Error("temporary");
      }
    });

    queue.add("payload", { retries: 1, priority: 2 });
    await waitForDrain(queue);

    expect(retry).toHaveBeenCalledTimes(1);
    expect(retry.mock.calls[0]?.[0]).toMatchObject({
      delay: 1,
      nextAttempt: 2,
      job: {
        data: "payload",
        priority: 2,
        attempts: 1
      }
    });
    expect(retry.mock.calls[0]?.[0].error).toBeInstanceOf(Error);
    expect(queue.completed).toBe(1);
  });

  it("emits failed and error after retries are exhausted when an error listener exists", async () => {
    const queue = new Queue<string>();
    const failure = new Error("permanent");
    const failed = vi.fn();
    const error = vi.fn();

    queue.on("failed", failed);
    queue.on("error", error);
    queue.process(() => {
      throw failure;
    });

    queue.add("payload");
    await waitForDrain(queue);

    expect(failed).toHaveBeenCalledTimes(1);
    expect(failed.mock.calls[0]?.[0]).toMatchObject({
      job: {
        data: "payload",
        attempts: 1
      },
      error: failure
    });
    expect(error).toHaveBeenCalledWith(failure);
  });

  it("does not throw when error event has no user listener (internal no-op listener prevents uncaughtException)", async () => {
    const queue = new Queue<string>();
    const failed = vi.fn();

    queue.on("failed", failed);
    queue.process(() => {
      throw new Error("handled by failed event");
    });

    queue.add("payload");
    await waitForDrain(queue);

    expect(failed).toHaveBeenCalledTimes(1);
    expect(queue.failed).toBe(1);
  });

  it("always emits error event when a job fails, even without a user error listener", async () => {
    const queue = new Queue<string>();
    const failure = new Error("always");
    const errorEvents: unknown[] = [];

    queue.on("error", (e) => errorEvents.push(e));
    queue.process(() => {
      throw failure;
    });

    queue.add("payload");
    await waitForDrain(queue);

    expect(errorEvents).toContain(failure);
  });

  it("supports removing event listeners with off", async () => {
    const queue = new Queue<string>();
    const completed = vi.fn();

    queue.on("completed", completed);
    queue.off("completed", completed);
    queue.process(() => undefined);
    queue.add("payload");

    await waitForDrain(queue);

    expect(completed).not.toHaveBeenCalled();
  });

  it("emits drain after all pending, delayed and active jobs finish", async () => {
    const queue = new Queue<string>();
    const drain = vi.fn();

    queue.on("drain", drain);
    queue.process(() => undefined);
    queue.add("one");
    queue.add("two", { delay: 1 });

    await waitForDrain(queue);

    expect(drain).toHaveBeenCalled();
    expect(queue.pending).toBe(0);
    expect(queue.active).toBe(0);
  });
});
