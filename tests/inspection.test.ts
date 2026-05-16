import { describe, expect, it } from "vitest";
import { Queue } from "../src/index.js";
import { sleep, waitForDrain, waitUntil } from "./helpers.js";

describe("Queue.getJob() and Queue.remove()", () => {
  it("getJob() returns a snapshot for a ready job", () => {
    const queue = new Queue<string>();
    queue.add("data", { id: "my-job" });

    const job = queue.getJob("my-job");
    expect(job).toBeDefined();
    expect(job?.id).toBe("my-job");
    expect(job?.data).toBe("data");
    expect(job?.attempts).toBe(0);
  });

  it("getJob() returns a snapshot for an active job", async () => {
    const queue = new Queue<string>();

    queue.process(async () => {
      await sleep(50);
    });

    queue.add("active-data", { id: "active-job" });
    await waitUntil(() => queue.active === 1);

    const job = queue.getJob("active-job");
    expect(job).toBeDefined();
    expect(job?.id).toBe("active-job");

    await waitForDrain(queue);
  });

  it("getJob() returns a snapshot for a delayed job", () => {
    const queue = new Queue<string>();
    queue.add("delayed-data", { id: "delayed-job", delay: 500 });

    const job = queue.getJob("delayed-job");
    expect(job).toBeDefined();
    expect(job?.id).toBe("delayed-job");

    queue.clear();
  });

  it("getJob() returns undefined for unknown ids", () => {
    const queue = new Queue<string>();
    expect(queue.getJob("nonexistent")).toBeUndefined();
  });

  it("getJob() returns undefined after a job completes", async () => {
    const queue = new Queue<string>();
    queue.process(() => undefined);
    queue.add("data", { id: "done-job" });

    await waitForDrain(queue);
    expect(queue.getJob("done-job")).toBeUndefined();
  });

  it("remove() removes a ready job without emitting failed", () => {
    const queue = new Queue<string>();
    const failed = vi.fn();
    queue.on("failed", failed);

    queue.add("data", { id: "ready-job" });
    const result = queue.remove("ready-job");

    expect(result).toBe(true);
    expect(queue.pending).toBe(0);
    expect(queue.getJob("ready-job")).toBeUndefined();
    expect(failed).not.toHaveBeenCalled();
    expect(queue.failed).toBe(0);
  });

  it("remove() removes a delayed job without emitting failed", () => {
    const queue = new Queue<string>();
    const failed = vi.fn();
    queue.on("failed", failed);

    queue.add("data", { id: "delayed-job", delay: 500 });
    const result = queue.remove("delayed-job");

    expect(result).toBe(true);
    expect(queue.pending).toBe(0);
    expect(failed).not.toHaveBeenCalled();

    queue.clear();
  });

  it("remove() returns false for unknown ids", () => {
    const queue = new Queue<string>();
    expect(queue.remove("unknown")).toBe(false);
  });

  it("remove() returns false for active jobs (use cancel() instead)", async () => {
    const queue = new Queue<string>();

    queue.process(async () => {
      await sleep(50);
    });

    queue.add("data", { id: "active-job" });
    await waitUntil(() => queue.active === 1);

    expect(queue.remove("active-job")).toBe(false);
    expect(queue.active).toBe(1);

    await waitForDrain(queue);
  });

  it("remove() returns false on a second call for the same id", () => {
    const queue = new Queue<string>();
    queue.add("data", { id: "once-job" });

    expect(queue.remove("once-job")).toBe(true);
    expect(queue.remove("once-job")).toBe(false);
  });
});

// vi is imported via globals:false so we need to import it explicitly
import { vi } from "vitest";
