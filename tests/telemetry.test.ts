import { describe, expect, it, vi } from "vitest";
import { Queue } from "../src/index.js";
import { waitForDrain } from "./helpers.js";

describe("telemetry.onSpan", () => {
  it("receives one span per completed job with success: true", async () => {
    const onSpan = vi.fn();
    const queue = new Queue<number>({ telemetry: { onSpan } });

    queue.process((job) => job.data * 2);
    queue.add(1);
    queue.add(2);

    await waitForDrain(queue);

    expect(onSpan).toHaveBeenCalledTimes(2);
    expect(onSpan.mock.calls[0]?.[0]).toMatchObject({
      event: "job",
      success: true,
    });
    expect(onSpan.mock.calls[0]?.[0].durationMs).toBeGreaterThanOrEqual(0);
    expect(typeof onSpan.mock.calls[0]?.[0].jobId).toBe("string");
  });

  it("receives one span per failed job with success: false", async () => {
    const onSpan = vi.fn();
    const queue = new Queue<string>({ telemetry: { onSpan } });

    queue.process(() => {
      throw new Error("fail");
    });

    queue.add("x");
    await waitForDrain(queue);

    expect(onSpan).toHaveBeenCalledTimes(1);
    expect(onSpan.mock.calls[0]?.[0].success).toBe(false);
  });

  it("does not call onSpan for retried attempts, only the final outcome", async () => {
    const onSpan = vi.fn();
    let calls = 0;

    const queue = new Queue<string>({
      retryDelay: 1,
      telemetry: { onSpan },
    });

    queue.process(() => {
      calls += 1;
      if (calls < 3) throw new Error("not yet");
    });

    queue.add("x", { retries: 2 });
    await waitForDrain(queue);

    // 3 attempts, but only 1 final span (on success)
    expect(onSpan).toHaveBeenCalledTimes(1);
    expect(onSpan.mock.calls[0]?.[0].success).toBe(true);
  });

  it("works without a telemetry option (no errors)", async () => {
    const queue = new Queue<number>();
    queue.process(() => undefined);
    queue.add(1);
    await waitForDrain(queue);
    expect(queue.completed).toBe(1);
  });
});
