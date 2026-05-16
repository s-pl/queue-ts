import { describe, expect, it, vi } from "vitest";
import { Queue, QueueFullError } from "../src/index.js";
import { waitForDrain } from "./helpers.js";

describe("Queue.addBulk()", () => {
  it("enqueues all items and fires a single drain", async () => {
    const queue = new Queue<number>();
    const seen: number[] = [];

    queue.process((job) => {
      seen.push(job.data);
    });

    // Register AFTER process() so the initial empty-queue drain is not counted
    const drain = vi.fn();
    queue.on("drain", drain);

    const jobs = queue.addBulk([
      { data: 1 },
      { data: 2 },
      { data: 3 },
    ]);

    expect(jobs).toHaveLength(3);
    await waitForDrain(queue);

    expect(seen).toEqual([1, 2, 3]);
    expect(drain).toHaveBeenCalledTimes(1);
    expect(queue.completed).toBe(3);
  });

  it("returns snapshots with correct ids and data", () => {
    const queue = new Queue<string>();

    const jobs = queue.addBulk([
      { data: "a", options: { id: "id-a" } },
      { data: "b", options: { id: "id-b" } },
    ]);

    expect(jobs[0]?.id).toBe("id-a");
    expect(jobs[0]?.data).toBe("a");
    expect(jobs[1]?.id).toBe("id-b");
    expect(jobs[1]?.data).toBe("b");
  });

  it("respects priority ordering across bulk-added jobs", async () => {
    const queue = new Queue<string>();
    const seen: string[] = [];

    queue.process((job) => {
      seen.push(job.data);
    });

    queue.addBulk([
      { data: "low", options: { priority: -1 } },
      { data: "high", options: { priority: 10 } },
      { data: "normal" },
    ]);

    await waitForDrain(queue);

    expect(seen).toEqual(["high", "normal", "low"]);
  });

  it("rejects entire batch when an item has an invalid option (all-or-nothing)", () => {
    const queue = new Queue<number>();

    expect(() =>
      queue.addBulk([
        { data: 1 },
        { data: 2, options: { delay: -1 } },
      ])
    ).toThrow(RangeError);

    expect(queue.pending).toBe(0);
    expect(queue.size).toBe(0);
  });

  it("throws QueueFullError when the batch would exceed maxSize", () => {
    const queue = new Queue<number>({ maxSize: 2 });

    expect(() =>
      queue.addBulk([{ data: 1 }, { data: 2 }, { data: 3 }])
    ).toThrow(QueueFullError);

    expect(queue.size).toBe(0);
  });

  it("returns an empty array for an empty input", async () => {
    const queue = new Queue<number>();
    queue.process(() => undefined);

    const result = queue.addBulk([]);
    expect(result).toEqual([]);
  });
});
