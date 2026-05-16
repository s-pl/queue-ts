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

const queue = new Queue({ concurrency: 1 });

queue.pause();
queue.process((job) => {
  console.log(`Processed ${job.data}`);
});

queue.add("queued while paused");
queue.add("queued while still paused");

console.log(`Pending before resume: ${queue.pending}`);
await sleep(100);
console.log(`Pending after waiting: ${queue.pending}`);

queue.resume();
await waitForDrain(queue);

console.log(`Completed: ${queue.completed}`);
