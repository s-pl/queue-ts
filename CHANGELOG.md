# Changelog

## Unreleased

- Remove ready and delayed jobs directly from indexed heaps to bound queue-owned retention under cancellation churn.
- Add graceful and abortive `Queue.close()`, with cooperative shutdown and explicit admission rejection.
- Keep async observers from causing unhandled rejections; detect timeouts when synchronous work delays the timer.
- Recheck bulk admission after user ID factories and keep handler updates atomic on invalid options.
- Align Vitest and its coverage provider, add a Node 20/22/24 CI matrix, and include a reproducible benchmark.


All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.3.0] - 2026-05-16

### Added
- `telemetry: { onSpan }` option — called once per job on its final outcome (success or permanent failure). Enables OpenTelemetry, Datadog, or any custom tracer without coupling runtime dependencies.

## [1.2.0] - 2026-05-16

### Added
- `rateLimit: { max, perMs }` option — limits the number of jobs that can *start* per time window using a tumbling-window token bucket. Works independently of `concurrency`.

## [1.1.0] - 2026-05-16

### Added
- `queue.metrics()` — returns `{ completed, failed, pending, active, throughput, avgWaitTime, avgProcessingTime }`. Throughput window resets on each call. Wait and processing times are all-time averages across all finished jobs.

## [1.0.0] - 2026-05-16

### BREAKING CHANGES

- **Dual generic**: `Queue<T>` is now `Queue<TData, TResult = unknown>`. The `completed` event's second argument is typed as `TResult`.
- **`Job` shape**: `createdAt` is renamed to `enqueuedAt`. `createdAt` remains as a deprecated alias pointing to the same value. New fields: `signal`, `delay?`, `timeout?`.
- **`Job.signal`**: every `Job<TData>` now includes an `AbortSignal`. It is aborted when the job times out or `cancel()` is called.
- **ID format**: auto-generated IDs are now UUID v4 (`crypto.randomUUID()`). The previous `${time36}-${counter36}` format is gone.
- **Duplicate IDs**: adding a job with an `id` that already exists in the queue now throws `QueueDuplicateIdError`.
- **`error` event**: always emitted when a job fails (not only when a listener exists). A built-in no-op listener prevents `uncaughtException` when no user listener is attached.
- **`delay > 2^31 - 1 ms`**: now throws `RangeError` instead of silently wrapping in `setTimeout`.
- **Exports**: `examples/` is no longer included in the published tarball.
- **CommonJS**: the package now ships a CJS build (`dist/index.cjs`) alongside the ESM build. Requires updating `package.json` imports from `./dist/index.js` to the new conditional exports.

### Added

- `Queue<TData, TResult>` — second generic types handler return value and `completed` event.
- `queue.addBulk(items)` — enqueues multiple jobs with a single internal scheduling pass.
- `queue.onIdle(): Promise<void>` — resolves when `pending === 0 && active === 0`.
- `queue.cancel(jobId): boolean` — aborts an active or pending job (no retry; counts as failed).
- `queue.remove(jobId): boolean` — silently removes a pending (non-active) job.
- `queue.getJob(jobId): Job<TData> | undefined` — returns the current snapshot of any known job.
- `retryBackoff: 'fixed' | 'exponential'` option for exponential retry delays.
- `retryJitter: number` option (0–1) adds ±jitter to retry delays.
- `computeRetryDelay(ctx)` option — fully custom retry delay function.
- `shouldRetry(error, attempt): boolean` option — conditional retry policy.
- `idFactory?: () => string` option — override the default UUID generator.
- `clear({ abortActive?: boolean })` — optionally aborts active jobs when clearing.
- `QueueAbortedError` and `QueueDuplicateIdError` error classes.
- Dual ESM + CJS build with correct conditional `exports` field.
- Source split: `src/` is now partitioned into `queue.ts`, `heap.ts`, `errors.ts`, `types.ts`, `ids.ts`, `validators.ts`.
- `MinHeap` is now exported (useful for testing and internal tooling).

### Fixed

- Delayed jobs and retry scheduling use `performance.now()` (monotonic clock) instead of `Date.now()`. NTP backward jumps can no longer stall delayed jobs.
- `setTimeout` handles call `.unref()` by default (`unrefTimers: true`) so delayed jobs and timeouts do not keep the Node.js event loop alive.

### Migration guide (v0.x → v1.0)

```ts
// Before
const q = new Queue<string>();
q.on("completed", (job, result) => { /* result: unknown */ });

// After
const q = new Queue<string, MyResultType>();
q.on("completed", (job, result) => { /* result: MyResultType */ });

// Job.createdAt → Job.enqueuedAt (createdAt still works but is deprecated)
q.on("active", (job) => console.log(job.enqueuedAt));

// Handlers can now use job.signal for cooperative cancellation
q.process(async (job) => {
  if (job.signal.aborted) return;
  await doWork(job.signal);
});
```

## [0.3.0] - 2026-05-16

### Added
- `unrefTimers` option in `QueueOptions` (default `true`). When enabled, the internal `setTimeout` handles used for delayed jobs and per-job timeouts call `.unref()` so that pending timers no longer keep the Node.js event loop alive. Pass `unrefTimers: false` to restore the previous behavior.

### Fixed
- Delayed jobs and retry scheduling now use `performance.now()` (a monotonic clock) instead of `Date.now()` for internal time deltas. Previously, an NTP correction or other backwards jump of the system clock could stall delayed jobs indefinitely. Public `Job.createdAt` and `Job.startedAt` continue to use `Date.now()` (wall-clock timestamps).
