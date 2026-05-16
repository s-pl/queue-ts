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
const delivered = [];

queue.add({ user: "standard-1", channel: "email" });
queue.add({ user: "vip-1", channel: "sms" }, { priority: 20 });
queue.add({ user: "standard-2", channel: "email" });
queue.add({ user: "admin", channel: "sms" }, { priority: 50 });
queue.add({ user: "low-priority-report", channel: "email" }, { priority: -10 });

queue.process((job) => {
  delivered.push(job.data.user);
  console.log(`Delivered ${job.data.channel} notification to ${job.data.user}`);
});

await waitForDrain(queue);

console.log(`Delivery order: ${delivered.join(" -> ")}`);
