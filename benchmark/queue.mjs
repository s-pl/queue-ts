// Build first; optionally compare another build with a path to its dist/index.js.
import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const { Queue } = await import(process.argv[2]
  ? pathToFileURL(resolve(process.argv[2])).href
  : new URL("../dist/index.js", import.meta.url).href);
const jobs = Number(process.env.JOBS ?? 100_000);
const trials = Number(process.env.TRIALS ?? 5);
if (!Number.isSafeInteger(jobs) || jobs < 1 || !Number.isSafeInteger(trials) || trials < 1) {
  throw new RangeError("JOBS and TRIALS must be positive safe integers.");
}
const median = (values) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
const measure = async (label, run) => {
  const ms = [];
  const memory = [];
  for (let i = 0; i <= trials; i++) {
    global.gc?.();
    const before = process.memoryUsage().heapUsed;
    const start = performance.now();
    const retained = await run();
    const elapsed = performance.now() - start;
    global.gc?.();
    const heap = process.memoryUsage().heapUsed - before;
    // Keep the queue alive until the heap measurement.
    if (retained.pending < 0) throw new Error("Invalid queue size");
    retained.clear();
    if (i > 0) {
      ms.push(elapsed);
      memory.push(heap / 1024 / 1024);
    }
  }
  console.log(JSON.stringify({ scenario: label, jobs, trials, medianMs: +median(ms).toFixed(2),
    retainedMiB: global.gc ? +median(memory).toFixed(2) : null }));
};

console.log(JSON.stringify({ node: process.version, platform: process.platform, arch: process.arch }));
await measure("serial-drain", async () => {
  const queue = new Queue().pause();
  queue.process(() => {});
  for (let i = 0; i < jobs; i++) queue.add(i, { id: String(i) });
  queue.resume();
  await queue.onIdle();
  if (queue.completed !== jobs) throw new Error("Lost jobs");
  return queue;
});
await measure("paused-cancel-churn", () => {
  const queue = new Queue({ maxSize: 64 }).pause();
  queue.add(0, { id: "anchor", priority: 10 });
  for (let i = 0; i < jobs; i++) {
    queue.add(i, { id: "scratch" });
    if (!queue.remove("scratch")) throw new Error("Job was not removed");
  }
  if (queue.pending !== 1) throw new Error("Unexpected pending count");
  return queue;
});
await measure("delayed-cancel-churn", () => {
  const queue = new Queue({ maxSize: 64 }).pause();
  queue.add(0, { id: "anchor", delay: 60_000 });
  for (let i = 0; i < jobs; i++) {
    queue.add(i, { id: "scratch", delay: 120_000 });
    if (!queue.remove("scratch")) throw new Error("Job was not removed");
  }
  if (queue.pending !== 1) throw new Error("Unexpected pending count");
  return queue;
});
