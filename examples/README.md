# Examples

This directory contains executable workload examples for `lightq-node`.

Build the package before running them:

```sh
npm install
npm run build
```

Then run any example with Node.js:

```sh
node examples/low/basic-fifo.mjs
node examples/medium/retrying-webhooks.mjs
node examples/high/bulk-import.mjs
```

## Levels

- `low`: small, direct examples for basic queue behavior.
- `medium`: realistic application workflows with concurrency, retries and priorities.
- `high`: larger local workloads that show backpressure, mixed priorities and throughput.

The examples are intentionally dependency-free. They simulate external systems
with small asynchronous functions so the queue behavior remains easy to inspect.
