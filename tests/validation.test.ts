import { describe, expect, it } from "vitest";
import { Queue, QueueFullError, QueueDuplicateIdError } from "../src/index.js";
import { waitForDrain } from "./helpers.js";

describe("Queue validation and public contract", () => {
  it("returns a public job snapshot from add", () => {
    const queue = new Queue<{ value: number }>();
    const data = { value: 1 };
    const job = queue.add(data, { id: "custom-id", priority: -2 });

    expect(job).toMatchObject({
      id: "custom-id",
      data,
      priority: -2,
      attempts: 0
    });
    expect(job.enqueuedAt).toEqual(expect.any(Number));
    expect(job.createdAt).toBe(job.enqueuedAt);
    expect(job.startedAt).toBeUndefined();
    expect(job.signal).toBeInstanceOf(AbortSignal);
    expect(job.signal.aborted).toBe(false);
  });

  it("rejects invalid queue options", () => {
    expect(() => new Queue({ concurrency: 0 })).toThrow(RangeError);
    expect(() => new Queue({ concurrency: 1.5 })).toThrow(RangeError);
    expect(() => new Queue({ maxSize: 0 })).toThrow(RangeError);
    expect(() => new Queue({ defaultRetries: -1 })).toThrow(RangeError);
    expect(() => new Queue({ defaultTimeout: 0 })).toThrow(RangeError);
    expect(() => new Queue({ retryDelay: -1 })).toThrow(RangeError);
    expect(() => new Queue({ defaultPriority: 0.5 })).toThrow(RangeError);
  });

  it("rejects invalid add options", () => {
    const queue = new Queue<string>();

    expect(() => queue.add("payload", { delay: -1 })).toThrow(RangeError);
    expect(() => queue.add("payload", { delay: 1.5 })).toThrow(RangeError);
    expect(() => queue.add("payload", { retries: -1 })).toThrow(RangeError);
    expect(() => queue.add("payload", { timeout: 0 })).toThrow(RangeError);
    expect(() => queue.add("payload", { priority: Number.NaN })).toThrow(RangeError);
    expect(() => queue.add("payload", { priority: 1.25 })).toThrow(RangeError);
  });

  it("rejects invalid process arguments", () => {
    const queue = new Queue<string>();

    expect(() => queue.process(undefined as never)).toThrow(TypeError);
    expect(() => queue.process(() => undefined, { concurrency: 0 })).toThrow(RangeError);
  });

  it("keeps counters accurate across success and failure", async () => {
    const queue = new Queue<string>();

    queue.process((job) => {
      if (job.data === "fail") {
        throw new Error("boom");
      }
    });

    queue.add("ok");
    queue.add("fail");

    await waitForDrain(queue);

    expect(queue.completed).toBe(1);
    expect(queue.failed).toBe(1);
    expect(queue.pending).toBe(0);
    expect(queue.active).toBe(0);
    expect(queue.size).toBe(0);
  });

  it("does not mutate the snapshot returned by add", async () => {
    const queue = new Queue<string>();
    const job = queue.add("payload");

    queue.process(() => undefined);
    await waitForDrain(queue);

    expect(job.attempts).toBe(0);
    expect(job.startedAt).toBeUndefined();
    expect(queue.completed).toBe(1);
  });

  it("throws QueueFullError with the configured maxSize", () => {
    const queue = new Queue<string>({ maxSize: 1 });

    queue.add("one");

    try {
      queue.add("two");
      throw new Error("Expected queue.add to throw.");
    } catch (error) {
      expect(error).toBeInstanceOf(QueueFullError);
      expect((error as Error).message).toContain("maxSize is 1");
    }
  });

  it("throws QueueDuplicateIdError when adding a job with an existing id", () => {
    const queue = new Queue<string>();
    queue.add("first", { id: "dup" });
    expect(() => queue.add("second", { id: "dup" })).toThrow(QueueDuplicateIdError);
  });

  it("uses crypto.randomUUID() format for auto-generated ids", () => {
    const queue = new Queue<number>();
    const job = queue.add(42);
    expect(job.id).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i
    );
  });

  it("accepts a custom idFactory option", () => {
    let counter = 0;
    const queue = new Queue<number>({ idFactory: () => `custom-${++counter}` });

    const job1 = queue.add(1);
    const job2 = queue.add(2);

    expect(job1.id).toBe("custom-1");
    expect(job2.id).toBe("custom-2");
  });

  it("job snapshot includes delay and timeout when provided", () => {
    const queue = new Queue<string>();
    const job = queue.add("x", { delay: 100, timeout: 500 });

    expect(job.delay).toBe(100);
    expect(job.timeout).toBe(500);

    queue.clear();
  });
});
