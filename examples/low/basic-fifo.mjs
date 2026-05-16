import { Queue } from "../../dist/index.js";

const waitForDrain = (queue) =>
  new Promise((resolve) => {
    if (queue.pending === 0 && queue.active === 0) {
      resolve();
      return;
    }

    queue.once("drain", resolve);
  });

const queue = new Queue({ concurrency: 1 });
const processed = [];

queue.process((job) => {
  processed.push(job.data);
  console.log(`Processed ${job.data}`);
});

queue.add("first");
queue.add("second");
queue.add("third");

await waitForDrain(queue);

console.log(`Order: ${processed.join(" -> ")}`);
console.log(`Completed: ${queue.completed}`);
