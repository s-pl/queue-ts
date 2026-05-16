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
  concurrency: 25,
  maxSize: 2_000,
  defaultTimeout: 1_000
});

let imported = 0;
const startedAt = Date.now();

queue.process(async (job) => {
  await sleep(2);
  imported += job.data.rows.length;
});

for (let batch = 0; batch < 200; batch += 1) {
  const rows = Array.from({ length: 50 }, (_, index) => ({
    id: batch * 50 + index + 1,
    value: `row-${batch}-${index}`
  }));

  queue.add({ batch, rows });
}

await waitForDrain(queue);

const elapsed = Date.now() - startedAt;
console.log(`Imported rows: ${imported}`);
console.log(`Completed batches: ${queue.completed}`);
console.log(`Elapsed: ${elapsed}ms`);
