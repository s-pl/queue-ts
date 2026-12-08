# lightq-node

A tiny, fast, in-memory job queue for Node.js. Zero runtime dependencies. Full TypeScript support. Works in any Node.js ≥ 20 project — CommonJS or ESM.

## Features

- **Concurrency control** — run N jobs at a time
- **Priority scheduling** — higher priority jobs run first; ties broken by FIFO order
- **Delayed jobs** — schedule a job to start after a delay
- **Retries** — automatic retries with fixed or exponential backoff + jitter + conditional policy
- **Timeouts** — per-job or global timeout; handler receives an `AbortSignal`
- **Cancellation** — cancel any job by ID, before or during execution
- **Inspection** — `getJob(id)`, `remove(id)`, `addBulk(items)`, `onIdle()`
- **Rate limiting** — cap jobs started per time window
- **Metrics** — throughput, average wait time, average processing time
- **Telemetry** — plug in any custom tracer via `onSpan`
- **Backpressure** — `maxSize` throws `QueueFullError` when the queue is full
- **Pause / Resume / Clear**
- **Typed events** — `active`, `completed`, `failed`, `retry`, `drain`, `error`
- **Zero runtime dependencies**
- **Dual ESM + CJS build** with full TypeScript types

## What this library does NOT do

- **No persistence** — jobs are lost if the process restarts
- **No distribution** — single process only; use BullMQ for Redis-backed distributed queues
- **Cancellation is cooperative** — `job.signal` is aborted, but the queue retains the concurrency slot until the handler settles. A handler that never settles will keep its slot occupied.

---

## Installation

```bash
npm install lightq-node
```

---

## Quick start

```ts
import { Queue } from "lightq-node";

interface Payload { userId: string; email: string }

const queue = new Queue<Payload, void>({ concurrency: 3 });

queue.process(async (job) => {
  await sendEmail(job.data.email);
});

queue.add({ userId: "u1", email: "alice@example.com" });
queue.add({ userId: "u2", email: "bob@example.com" }, { priority: 10 });
queue.add({ userId: "u3", email: "carol@example.com" }, { delay: 5000 });

await queue.onIdle();
console.log(`Done. Completed: ${queue.completed}`);
```

---

## API Reference

### `new Queue<TData, TResult>(options?)`

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `concurrency` | `number` | `1` | Max jobs running simultaneously |
| `maxSize` | `number` | `∞` | Max pending + active; throws `QueueFullError` when full |
| `defaultRetries` | `number` | `0` | Retry count applied to every job unless overridden |
| `defaultTimeout` | `number` | — | Timeout in ms applied to every job unless overridden |
| `defaultPriority` | `number` | `0` | Priority applied to jobs without an explicit `priority` |
| `retryDelay` | `number` | `100` | Base delay in ms between retry attempts |
| `retryBackoff` | `'fixed' \| 'exponential'` | `'fixed'` | `'exponential'` doubles the delay per attempt |
| `retryJitter` | `number` | `0` | Fraction (0–1) of ±random jitter added to retry delay |
| `computeRetryDelay` | `(ctx) => number` | — | Fully custom retry delay; overrides `retryBackoff`/`retryJitter` |
| `shouldRetry` | `(error, attempt) => boolean` | — | Return `false` to stop retrying early |
| `idFactory` | `() => string` | `crypto.randomUUID` | Custom job ID generator |
| `unrefTimers` | `boolean` | `true` | Unref internal timers so they don't keep the process alive |
| `rateLimit` | `{ max, perMs }` | — | Max jobs started per time window |
| `telemetry` | `{ onSpan? }` | — | Called after each job completes or fails |

### `queue.add(data, options?): Job<TData>`

Adds a job to the queue. Returns an immutable snapshot.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `id` | `string` | UUID v4 | Custom job ID; throws `QueueDuplicateIdError` if in use |
| `priority` | `number` | `defaultPriority` | Higher = runs sooner |
| `delay` | `number` | `0` | Milliseconds to wait before the job becomes ready |
| `retries` | `number` | `defaultRetries` | Override retry count for this job |
| `timeout` | `number` | `defaultTimeout` | Override timeout in ms for this job |

Throws `QueueFullError` when at capacity.
Throws `RangeError` if `delay > 2^31 - 1`.

### `queue.addBulk(items): Job<TData>[]`

Adds multiple jobs with a single internal scheduling pass (all-or-nothing validation).

```ts
const jobs = queue.addBulk([
  { data: "a" },
  { data: "b", options: { priority: 5 } },
]);
```

### `queue.process(handler, options?): this`

Registers the async handler. Can be called before or after `add()`.

```ts
queue.process(async (job) => {
  if (job.signal.aborted) return;
  return await fetchData(job.data, { signal: job.signal });
}, { concurrency: 5 });
```

### `queue.onIdle(): Promise<void>`

Resolves immediately if idle, otherwise waits for the next `drain`.

### `queue.close({ abort }?): Promise<void>`

Permanently stops admission (`queue.closed` becomes true). By default it
resumes a paused queue and drains ready, delayed, and retried jobs. Closing a
nonempty queue without a handler rejects and leaves it open. Calls to `add`
and `addBulk` after closing throw `QueueClosedError`.

Use `close({ abort: true })` to cancel queued jobs and signal running jobs,
including when escalating an earlier graceful close. Both forms wait for
running handlers to **actually settle**. A handler that ignores its signal
and never settles can prevent shutdown; use your application's own shutdown
deadline. Set `unrefTimers: false` if scheduled queue work should keep a
standalone Node process alive.

### `queue.cancel(jobId): boolean`

Cancels a job by ID. Active jobs get `job.signal` aborted with `QueueAbortedError` (no retry, counts as failed). Pending jobs are removed immediately, their signal aborts, and `failed` is emitted.

### `queue.remove(jobId): boolean`

Silently removes a pending (non-active) job in O(log n), releases its queue-held data, and does not emit `failed`.

### `queue.getJob(jobId): Job<TData> | undefined`

Returns a live snapshot while the job is in the queue. Returns `undefined` after it completes or fails.

### `queue.metrics(): MetricsSnapshot`

Returns aggregate performance data. Resets the throughput window on each call.

```ts
const { throughput, avgWaitTime, avgProcessingTime, completed, failed, pending, active } =
  queue.metrics();
```

### `queue.pause() / queue.resume() / queue.clear(options?)`

```ts
queue.pause();                        // stop dequeuing
queue.resume();                       // restart dequeuing
queue.clear();                        // remove all pending jobs
queue.clear({ abortActive: true });   // also abort active jobs
```

### Getters

| Getter | Description |
|--------|-------------|
| `queue.size` | pending + active |
| `queue.pending` | ready + delayed |
| `queue.active` | currently executing |
| `queue.completed` | successfully finished |
| `queue.failed` | permanently failed |

---

## The `Job<TData>` object

```ts
interface Job<T> {
  id: string;
  data: T;
  priority: number;
  attempts: number;       // 0 from add(), 1+ during execution
  enqueuedAt: number;     // Date.now() at enqueue
  createdAt: number;      // deprecated alias for enqueuedAt
  startedAt?: number;     // Date.now() when execution started
  delay?: number;
  timeout?: number;
  signal: AbortSignal;    // per-attempt signal; aborted on timeout or cancel()
}
```

---

## Events

```ts
queue.on("active",    (job) => { });
queue.on("completed", (job, result) => { });
queue.on("failed",    ({ job, error }) => { });
queue.on("retry",     ({ job, error, nextAttempt, delay }) => { });
queue.on("drain",     () => { });
queue.on("error",     (error) => { });
```

`"error"` is always emitted when a job fails. A built-in no-op listener prevents `uncaughtException` if you have no `queue.on("error")`.

---

## Retry and backoff

```ts
const queue = new Queue({
  defaultRetries: 3,
  retryDelay: 200,
  retryBackoff: "exponential",  // 200 → 400 → 800 ms
  retryJitter: 0.25,            // ±25% random spread
  shouldRetry: (error, attempt) => {
    if (error instanceof HttpError && error.status < 500) return false;
    return true;
  },
});
```

Custom delay function:

```ts
const queue = new Queue({
  computeRetryDelay: ({ attempt, baseDelay }) =>
    Math.min(baseDelay * 2 ** attempt, 30_000),
});
```

---

## Rate limiting

```ts
const queue = new Queue({
  concurrency: 20,
  rateLimit: { max: 5, perMs: 1000 },  // max 5 jobs/second
});
```

---

## Telemetry

```ts
const queue = new Queue({
  telemetry: {
    onSpan({ jobId, event, durationMs, success }) {
      myTracer.record({ jobId, durationMs, success });
    },
  },
});
```

`onSpan` is called once per job on its final outcome. Retry attempts are not reported individually.

---

## Cooperative cancellation

Timeouts and cancellation signal the active attempt immediately, but the job is not finalized and its concurrency slot is not released until the handler settles. Handlers should honor the signal and await all their work. A handler that never settles blocks its slot indefinitely; the queue cannot forcibly terminate arbitrary JavaScript. Retried attempts receive a fresh signal; snapshots from earlier attempts retain their original signal.

Synchronous event-listener and telemetry exceptions are isolated from job accounting and reported as `QueueWarning` process warnings. Retry-policy exceptions terminate the job as failed.

```ts
queue.process(async (job) => {
  const response = await fetch(url, { signal: job.signal });
  return response.json();
});

queue.cancel(jobId);
// → job.signal aborted, fetch throws AbortError, job counts as failed
```

---

## TypeScript

```ts
import { Queue, Job, MetricsSnapshot } from "lightq-node";

interface Task { url: string }
interface Result { status: number }

const queue = new Queue<Task, Result>();

queue.process(async (job: Job<Task>): Promise<Result> => {
  const res = await fetch(job.data.url, { signal: job.signal });
  return { status: res.status };
});

queue.on("completed", (job: Job<Task>, result: Result) => {
  console.log(job.data.url, result.status);
});
```

---

## Migration from v0.x

| v0.x | v1.x |
|------|------|
| `Queue<T>` | `Queue<TData, TResult = unknown>` |
| `job.createdAt` | `job.enqueuedAt` (`createdAt` still works as deprecated alias) |
| No `signal` on `Job` | `job.signal: AbortSignal` always present |
| Auto IDs: `${time36}-${counter}` | Auto IDs: UUID v4 |
| Duplicate IDs: silently accepted | Throws `QueueDuplicateIdError` |
| `error` event: only if listener exists | `error` always emitted |
| `delay > 2^31`: broken silently | Throws `RangeError` |
| ESM only | ESM + CJS |

---

## Development checks

```sh
npm ci
npm run typecheck
npm run test:coverage
npm run build
npm run lint:pack
npm run test:package
node --expose-gc benchmark/queue.mjs
```

The benchmark reports median time and retained heap for a serial drain and
for ready/delayed removal churn behind a pending job. Set `JOBS` or `TRIALS`
to change the workload, or pass the absolute path to another ESM bundle to
compare against that build. These are local microbenchmarks, not guarantees
for I/O-bound handlers or cross-process queues.

## License

MIT © 2026 Samuel Ponce Luna
