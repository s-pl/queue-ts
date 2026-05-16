import type { Queue } from "../src/index.js";

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

export const waitForDrain = <T>(queue: Queue<T>) =>
  new Promise<void>((resolve) => {
    if (queue.pending === 0 && queue.active === 0) {
      resolve();
      return;
    }

    queue.once("drain", () => {
      resolve();
    });
  });

export const waitUntil = async (predicate: () => boolean, timeout = 250) => {
  const startedAt = Date.now();

  while (!predicate()) {
    if (Date.now() - startedAt > timeout) {
      throw new Error("Timed out waiting for condition.");
    }

    await sleep(1);
  }
};
