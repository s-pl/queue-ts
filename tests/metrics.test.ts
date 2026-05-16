import { describe, expect, it } from "vitest";
import { Queue } from "../src/index.js";
import { sleep, waitForDrain } from "./helpers.js";

describe("queue.metrics()", () => {
  it("returns zeros before any jobs run", () => {
    const queue = new Queue<number>();
    queue.process(() => undefined);

    const m = queue.metrics();

    expect(m.completed).toBe(0);
    expect(m.failed).toBe(0);
    expect(m.pending).toBe(0);
    expect(m.active).toBe(0);
    expect(m.throughput).toBe(0);
    expect(m.avgWaitTime).toBe(0);
    expect(m.avgProcessingTime).toBe(0);
  });

  it("tracks completed and failed counts", async () => {
    const queue = new Queue<string>();

    queue.process((job) => {
      if (job.data === "fail") throw new Error("boom");
    });

    queue.add("ok");
    queue.add("fail");
    await waitForDrain(queue);

    const m = queue.metrics();
    expect(m.completed).toBe(1);
    expect(m.failed).toBe(1);
  });

  it("avgProcessingTime is close to handler sleep duration", async () => {
    const queue = new Queue<number>({ concurrency: 5 });
    const JOBS = 20;
    const SLEEP = 20;

    queue.process(async () => {
      await sleep(SLEEP);
    });

    for (let i = 0; i < JOBS; i++) {
      queue.add(i);
    }

    await waitForDrain(queue);

    const m = queue.metrics();

    expect(m.completed).toBe(JOBS);
    expect(m.avgProcessingTime).toBeGreaterThanOrEqual(SLEEP * 0.5);
    expect(m.avgProcessingTime).toBeLessThan(SLEEP * 5);
  }, 10_000);

  it("throughput is positive after jobs complete and resets after each call", async () => {
    const queue = new Queue<number>({ concurrency: 10 });
    queue.process(() => undefined);

    for (let i = 0; i < 10; i++) queue.add(i);
    await waitForDrain(queue);

    const m1 = queue.metrics();
    expect(m1.throughput).toBeGreaterThan(0);

    // No jobs ran since last call
    await sleep(50);
    const m2 = queue.metrics();
    expect(m2.throughput).toBe(0);
    expect(m2.completed).toBe(10);
  });

  it("reflects live pending and active counts", async () => {
    const queue = new Queue<number>({ concurrency: 2 });
    let resolvers: Array<() => void> = [];

    queue.process(
      () =>
        new Promise<void>((resolve) => {
          resolvers.push(resolve);
        })
    );

    queue.add(1);
    queue.add(2);
    queue.add(3);

    // Wait for the 2 active jobs to start
    await new Promise((r) => setTimeout(r, 20));

    const m = queue.metrics();
    expect(m.active).toBe(2);
    expect(m.pending).toBe(1);

    // Resolve the 2 active jobs (job 3 will start next)
    resolvers.forEach((r) => r());
    resolvers = [];

    // Wait for job 3 to start, then resolve it
    await new Promise((r) => setTimeout(r, 20));
    resolvers.forEach((r) => r());

    await waitForDrain(queue);
  });
});
