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

const fakeApiCall = async (customerId) => {
  await sleep(50);
  return { customerId, synced: true };
};

const queue = new Queue({ concurrency: 3, defaultTimeout: 500 });
let active = 0;
let maxActive = 0;

queue.process(async (job) => {
  active += 1;
  maxActive = Math.max(maxActive, active);
  const result = await fakeApiCall(job.data.customerId);
  active -= 1;
  return result;
});

queue.on("completed", (job, result) => {
  console.log(`Synced customer ${result.customerId} from job ${job.id}`);
});

for (let customerId = 1; customerId <= 10; customerId += 1) {
  queue.add({ customerId });
}

await waitForDrain(queue);

console.log(`Completed: ${queue.completed}`);
console.log(`Maximum concurrent API calls: ${maxActive}`);
