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
const startedAt = Date.now();

queue.process((job) => {
  const elapsed = Date.now() - startedAt;
  console.log(`${elapsed}ms: ${job.data}`);
});

queue.add("send welcome notification");
queue.add("send follow-up reminder", { delay: 100 });
queue.add("send final reminder", { delay: 200 });

await waitForDrain(queue);

console.log(`Completed: ${queue.completed}`);
