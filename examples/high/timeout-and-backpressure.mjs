import { Queue, QueueFullError } from "../../dist/index.js";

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
  concurrency: 5,
  maxSize: 25,
  defaultRetries: 1,
  retryDelay: 20,
  defaultTimeout: 40
});

let rejected = 0;

queue.on("failed", ({ job, error }) => {
  console.log(`Failed job ${job.id} for item ${job.data.id}: ${error.message}`);
});

queue.process(async (job) => {
  const duration = job.data.slow ? 100 : 10;
  await sleep(duration);
});

for (let id = 1; id <= 60; id += 1) {
  try {
    queue.add({ id, slow: id % 13 === 0 }, { priority: id % 10 === 0 ? 20 : 0 });
  } catch (error) {
    if (error instanceof QueueFullError) {
      rejected += 1;
      continue;
    }

    throw error;
  }
}

await waitForDrain(queue);

console.log(`Completed: ${queue.completed}`);
console.log(`Failed: ${queue.failed}`);
console.log(`Rejected by backpressure: ${rejected}`);
