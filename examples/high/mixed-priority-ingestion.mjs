import { Queue } from "../../dist/index.js";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const waitForDrain = (queue) =>
  new Promise((resolve) => {
    if (queue.pending === 0 && queue.active === 0) {
      resolve();
      return;
    }

    queue.once("drain", resolve);
  });

const queue = new Queue({
  concurrency: 10,
  maxSize: 1_000,
  defaultRetries: 1,
  retryDelay: 25
});

const processedByPriority = new Map();

queue.process(async (job) => {
  await sleep(3);
  const count = processedByPriority.get(job.priority) ?? 0;
  processedByPriority.set(job.priority, count + 1);
});

for (let id = 1; id <= 300; id += 1) {
  const priority = id % 50 === 0 ? 100 : id % 5 === 0 ? 10 : 0;
  queue.add({ id, source: `stream-${id % 8}` }, { priority });
}

await waitForDrain(queue);

const summary = [...processedByPriority.entries()]
  .sort(([left], [right]) => right - left)
  .map(([priority, count]) => `priority ${priority}: ${count}`)
  .join(", ");

console.log(`Completed: ${queue.completed}`);
console.log(summary);
