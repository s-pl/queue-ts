import { describe, expect, it } from "vitest";
import { Queue } from "../src/index.js";
import { waitForDrain } from "./helpers.js";

describe("rateLimit option", () => {
  it("limits throughput to max jobs per window", async () => {
    const queue = new Queue<number>({
      concurrency: 10,
      rateLimit: { max: 2, perMs: 100 },
    });
    const starts: number[] = [];

    queue.process(() => {
      starts.push(Date.now());
    });

    for (let i = 0; i < 6; i++) {
      queue.add(i);
    }

    const begin = Date.now();
    await waitForDrain(queue);
    const elapsed = Date.now() - begin;

    expect(queue.completed).toBe(6);
    // 6 jobs at 2/100ms = 3 windows → at least 200ms total
    expect(elapsed).toBeGreaterThanOrEqual(180);
  }, 5_000);

  it("without rateLimit all jobs start immediately", async () => {
    const queue = new Queue<number>({ concurrency: 10 });
    queue.process(() => undefined);

    const begin = Date.now();
    for (let i = 0; i < 10; i++) queue.add(i);
    await waitForDrain(queue);

    const elapsed = Date.now() - begin;
    // All 10 jobs run at once; should be well under 100ms
    expect(elapsed).toBeLessThan(200);
  });

  it("throws RangeError for invalid rateLimit options", () => {
    expect(() => new Queue({ rateLimit: { max: 0, perMs: 100 } })).toThrow(RangeError);
    expect(() => new Queue({ rateLimit: { max: 1, perMs: 0 } })).toThrow(RangeError);
  });
});
