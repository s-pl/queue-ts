import { describe, expect, it, vi } from "vitest";
import { Queue } from "../src/index.js";
import { waitForDrain } from "./helpers.js";

describe("Retry backoff and shouldRetry", () => {
  it("uses fixed delay by default", async () => {
    const queue = new Queue<string>({ retryDelay: 10 });
    const delays: number[] = [];

    queue.on("retry", ({ delay }) => {
      delays.push(delay);
    });

    queue.process(() => {
      throw new Error("fail");
    });

    queue.add("job", { retries: 2 });
    await waitForDrain(queue);

    expect(delays).toEqual([10, 10]);
    expect(queue.failed).toBe(1);
  });

  it("exponential backoff doubles delay per attempt", async () => {
    const queue = new Queue<string>({
      retryDelay: 10,
      retryBackoff: "exponential",
    });
    const delays: number[] = [];

    queue.on("retry", ({ delay }) => {
      delays.push(delay);
    });

    queue.process(() => {
      throw new Error("fail");
    });

    queue.add("job", { retries: 3 });
    await waitForDrain(queue);

    // attempt 1 → 10ms, attempt 2 → 20ms, attempt 3 → 40ms
    expect(delays).toEqual([10, 20, 40]);
    expect(queue.failed).toBe(1);
  });

  it("retryJitter adds randomness without making delay negative", async () => {
    const queue = new Queue<string>({
      retryDelay: 100,
      retryBackoff: "exponential",
      retryJitter: 0.5,
    });
    const delays: number[] = [];

    queue.on("retry", ({ delay }) => {
      delays.push(delay);
    });

    queue.process(() => {
      throw new Error("fail");
    });

    queue.add("job", { retries: 1 });
    await waitForDrain(queue);

    expect(delays[0]).toBeGreaterThanOrEqual(0);
    expect(delays[0]).toBeLessThanOrEqual(200);
  });

  it("computeRetryDelay overrides built-in backoff", async () => {
    const computeRetryDelay = vi.fn(({ attempt }: { attempt: number }) => attempt * 5);

    const queue = new Queue<string>({
      retryDelay: 10,
      computeRetryDelay,
    });
    const delays: number[] = [];

    queue.on("retry", ({ delay }) => {
      delays.push(delay);
    });

    queue.process(() => {
      throw new Error("fail");
    });

    queue.add("job", { retries: 2 });
    await waitForDrain(queue);

    expect(computeRetryDelay).toHaveBeenCalledTimes(2);
    expect(delays).toEqual([5, 10]);
    expect(queue.failed).toBe(1);
  });

  it("shouldRetry returning false stops retries immediately", async () => {
    let callCount = 0;
    const queue = new Queue<string>({
      retryDelay: 1,
      shouldRetry: () => false,
    });

    queue.process(() => {
      callCount += 1;
      throw new Error("fail");
    });

    queue.add("job", { retries: 5 });
    await waitForDrain(queue);

    expect(callCount).toBe(1);
    expect(queue.failed).toBe(1);
  });

  it("shouldRetry receives the error and current attempt count", async () => {
    const shouldRetry = vi.fn((error: unknown, attempt: number) => {
      return attempt < 2;
    });

    const queue = new Queue<string>({
      retryDelay: 1,
      shouldRetry,
    });

    queue.process(() => {
      throw new Error("conditional");
    });

    queue.add("job", { retries: 5 });
    await waitForDrain(queue);

    expect(shouldRetry).toHaveBeenCalled();
    expect(shouldRetry.mock.calls[0]?.[0]).toBeInstanceOf(Error);
    expect(queue.failed).toBe(1);
    expect(queue.completed).toBe(0);
  });
});
