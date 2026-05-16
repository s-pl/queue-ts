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

const attemptsByEndpoint = new Map();

const deliverWebhook = async (endpoint) => {
  await sleep(20);
  const attempts = attemptsByEndpoint.get(endpoint) ?? 0;
  attemptsByEndpoint.set(endpoint, attempts + 1);

  if (endpoint.includes("unstable") && attempts < 2) {
    throw new Error(`Temporary delivery failure for ${endpoint}`);
  }

  return { endpoint, delivered: true };
};

const queue = new Queue({
  concurrency: 2,
  defaultRetries: 3,
  retryDelay: 50,
  defaultTimeout: 500
});

queue.on("retry", ({ job, nextAttempt }) => {
  console.log(`Retrying ${job.data.endpoint}, next attempt ${nextAttempt}`);
});

queue.on("failed", ({ job, error }) => {
  console.error(`Webhook failed permanently for ${job.data.endpoint}:`, error);
});

queue.process(async (job) => deliverWebhook(job.data.endpoint));

queue.add({ endpoint: "https://example.test/webhooks/orders" });
queue.add({ endpoint: "https://unstable.example.test/webhooks/invoices" });
queue.add({ endpoint: "https://unstable.example.test/webhooks/users" });

await waitForDrain(queue);

console.log(`Completed: ${queue.completed}`);
console.log(`Failed: ${queue.failed}`);
