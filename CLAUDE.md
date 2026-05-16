# lightq-node — Agent Guide

This file gives an AI agent everything it needs to understand, modify, and extend this codebase without reading every file first.

---

## What this project is

`lightq-node` is a tiny, zero-dependency, in-memory job queue for Node.js ≥ 20. It is published to npm as a dual ESM + CJS package with full TypeScript types.

**Key invariants:**
- No runtime dependencies — never add them.
- All scheduling uses `performance.now()` for monotonic time (never `Date.now()` for deltas).
- Internal `setTimeout` handles always call `.unref()` when `unrefTimers: true` (the default).

---

## Source layout

```
src/
  index.ts       Barrel — re-exports everything. Edit when adding new public symbols.
  queue.ts       The Queue<TData, TResult> class. All scheduling logic lives here.
  heap.ts        MinHeap<T> — used for priority scheduling and delayed jobs.
  errors.ts      QueueFullError, QueueTimeoutError, QueueAbortedError, QueueDuplicateIdError.
  types.ts       All public interfaces and types (Job, QueueOptions, MetricsSnapshot, …).
  ids.ts         defaultIdFactory() — wraps crypto.randomUUID().
  validators.ts  positiveInteger, nonNegativeInteger, safeInteger, setTimeoutDelay.

tests/
  helpers.ts         sleep(), waitForDrain(), waitUntil()
  queue.test.ts      Core scheduling: FIFO, priority, concurrency, retries, timeouts, delays
  events.test.ts     Event payloads and semantics
  validation.test.ts Public contract: job snapshots, option validation, counters
  heap.test.ts       MinHeap invariants in isolation
  abort.test.ts      cancel(), signal, timeout abort
  bulk.test.ts       addBulk()
  inspection.test.ts getJob(), remove()
  backoff.test.ts    retryBackoff, retryJitter, computeRetryDelay, shouldRetry
  lifecycle.test.ts  onIdle(), clear(), duplicate IDs, process() warning, stress
  metrics.test.ts    metrics() snapshot
  ratelimit.test.ts  rateLimit option
  telemetry.test.ts  telemetry.onSpan
```

---

## How to run things

```bash
npm test                 # run all tests (vitest)
npm run test:coverage    # run tests with coverage report
npm run typecheck        # tsc --noEmit
npm run build            # tsup → dist/ (ESM + CJS + types)
npm run lint:pack        # publint + attw (package correctness)
```

Tests use **vitest** without globals — always import `{ describe, it, expect, vi }` explicitly.

The test helper `waitForDrain(queue)` is the canonical way to await queue completion. Use it instead of arbitrary `sleep()` calls.

---

## Key design decisions

### Heap-based scheduling
`#ready` and `#delayed` are `MinHeap` instances with custom comparators. Jobs are ordered by priority (descending), then by sequence number (ascending for FIFO). Never iterate the heaps linearly — push/pop/peek only.

### Lazy deletion for cancel/remove
`cancel(id)` and `remove(id)` add the ID to `#removedIds`. Items are only physically removed when they surface at the top of a heap during `#dequeueReady()` or `#moveDueDelayedJobs()`. This keeps heap operations O(log n). The `pending` getter subtracts `#removedIds.size` from heap sizes to report the correct count.

### Job registry
`#registry: Map<string, InternalJob<TData>>` tracks all known jobs (ready + delayed + active). IDs are validated for uniqueness on `add()`. Jobs are removed from the registry when they complete, fail permanently, or are removed/cancelled.

### AbortController per job
Every job gets an `AbortController` at creation. Its `signal` is exposed in `Job<TData>.signal`. On timeout, the signal is aborted with `QueueTimeoutError`; on `cancel()`, with `QueueAbortedError`. `#execute()` uses `Promise.race([handlerPromise, abortPromise, timeoutPromise?])` so handlers that don't check the signal are still forced to reject on timeout/cancel.

### Rate limiting — tumbling window token bucket
`#checkRateLimit()` tracks tokens used in the current time window. When the window is exhausted it schedules `#scheduleRateLimitDrain()` for the start of the next window. This lives inside the `#drain()` while-loop, so it gates each job dispatch.

### Metrics
`performance.now()` timestamps are recorded at enqueue (`enqueuedAtMono`) and at job start (`startedAtMono`). On completion/failure, `waitTime` and `processingTime` are accumulated. `metrics()` returns a snapshot and resets the throughput window counter.

### Telemetry
`options.telemetry.onSpan` is called once per job on its **final** outcome only — not per retry attempt. It fires after the `completed`/`failed` events in `.then`/`.catch` in `#runJob`.

### Error event
A no-op listener `super.on("error", () => {})` is added in the constructor so unhandled job failures never trigger `uncaughtException`. The `"error"` event is always emitted alongside `"failed"`.

---

## Adding a new feature — checklist

1. **Types first** — add new options/interfaces to `src/types.ts`, re-export from `src/index.ts`.
2. **Validate inputs** — use `positiveInteger` / `nonNegativeInteger` / `safeInteger` / `setTimeoutDelay` from `src/validators.ts`.
3. **Implement in `src/queue.ts`** — add private fields, initialize in constructor, integrate into `#drain()` / `#runJob()` / `#execute()` as appropriate.
4. **Write tests** — add a new `tests/<feature>.test.ts`. Import helpers from `./helpers.js`. Always await `waitForDrain(queue)` instead of arbitrary delays.
5. **Update `src/index.ts` barrel** if adding new exported symbols.
6. **Update `CHANGELOG.md`** — follow Keep-a-Changelog format.
7. **Run** `npm run typecheck && npm test && npm run build`.

---

## Common patterns

### Wait for all jobs to finish

```ts
await queue.onIdle();
// or
await new Promise((resolve) => queue.once("drain", resolve));
```

### Cancel a job and handle the failure

```ts
queue.on("failed", ({ job, error }) => {
  if (error instanceof QueueAbortedError) {
    console.log(`Job ${job.id} was cancelled`);
  }
});
queue.cancel(jobId);
```

### Typed result

```ts
const queue = new Queue<InputData, OutputData>();
queue.on("completed", (job, result) => {
  // result is typed as OutputData
});
```

### Bulk add with options

```ts
const jobs = queue.addBulk(
  items.map((item) => ({ data: item, options: { priority: item.urgent ? 10 : 0 } }))
);
```

---

## Things to avoid

- **Don't add runtime dependencies** — the zero-dep constraint is intentional.
- **Don't use `Date.now()` for delay/timing deltas** — use `performance.now()`.
- **Don't call `#drain()` multiple times in the same synchronous turn** — the `#isDraining` flag prevents re-entrancy; respect it.
- **Don't mutate `InternalJob` fields from outside `#runJob` / `#prepareJob`** — treat them as immutable except for `attempts`, `startedAt`, `startedAtMono`.
- **Don't skip `.unref?.()` on new timers** — always check `this.#unrefTimers`.
