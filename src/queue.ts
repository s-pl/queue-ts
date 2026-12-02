import { EventEmitter } from "node:events";
import { performance } from "node:perf_hooks";
import { MinHeap } from "./heap.js";
import {
  QueueFullError,
  QueueTimeoutError,
  QueueAbortedError,
  QueueDuplicateIdError,
} from "./errors.js";
import {
  positiveInteger,
  nonNegativeInteger,
  safeInteger,
  setTimeoutDelay,
} from "./validators.js";
import { defaultIdFactory } from "./ids.js";
import type {
  Job,
  QueueOptions,
  AddOptions,
  ProcessOptions,
  ClearOptions,
  QueueHandler,
  FailedEvent,
  RetryEvent,
  MetricsSnapshot,
  TelemetrySpan,
} from "./types.js";

interface InternalJob<TData> {
  id: string;
  data: TData;
  priority: number;
  attempts: number;
  enqueuedAt: number;
  startedAt?: number;
  delay?: number;
  timeout?: number;
  controller: AbortController;
  cancelled?: boolean;
  firstStartedAtMono?: number;
  processingTime?: number;
  maxRetries: number;
  internalTimeout?: number;
  sequence: number;
  enqueuedAtMono: number;
  startedAtMono?: number;
}

interface DelayedItem<TData> {
  job: InternalJob<TData>;
  dueAt: number;
}

const DEFAULT_CONCURRENCY = 1;
const DEFAULT_RETRY_DELAY = 100;

export class Queue<TData, TResult = unknown> extends EventEmitter {
  #ready = new MinHeap<InternalJob<TData>>((left, right) => {
    if (left.priority !== right.priority) {
      return right.priority - left.priority;
    }
    return left.sequence - right.sequence;
  });

  #delayed = new MinHeap<DelayedItem<TData>>((left, right) => {
    if (left.dueAt !== right.dueAt) {
      return left.dueAt - right.dueAt;
    }
    return left.job.sequence - right.job.sequence;
  });

  #registry = new Map<string, InternalJob<TData>>();
  #removedJobs = new Set<InternalJob<TData>>();
  #activeIds = new Set<string>();

  #handler: QueueHandler<TData, TResult> | undefined;
  #timer: NodeJS.Timeout | undefined;
  #running = 0;
  #paused = false;
  #isDraining = false;
  #idle = true;
  #idleWaiters: Array<() => void> = [];
  #sequence = 0;
  #completed = 0;
  #failed = 0;
  #concurrency: number;
  #maxSize?: number;
  #defaultRetries: number;
  #defaultTimeout?: number;
  #defaultPriority: number;
  #retryDelay: number;
  #retryBackoff: "fixed" | "exponential";
  #retryJitter: number;
  #computeRetryDelayFn:
    | ((ctx: { attempt: number; error: unknown; baseDelay: number }) => number)
    | undefined;
  #shouldRetryFn: ((error: unknown, attempt: number) => boolean) | undefined;
  #idFactory: () => string;
  #unrefTimers: boolean;

  // Metrics
  #totalWaitTime = 0;
  #totalProcessingTime = 0;
  #completedInWindow = 0;
  #metricsWindowStart = performance.now();

  // Rate limiting (tumbling window token bucket)
  #rateLimitMax: number | undefined;
  #rateLimitPerMs: number | undefined;
  #tokensUsed = 0;
  #windowStart = 0;
  #rateLimitTimer: NodeJS.Timeout | undefined;

  // Telemetry
  #telemetryOnSpan: ((span: TelemetrySpan) => void) | undefined;

  constructor(options: QueueOptions = {}) {
    super();

    // No-op error listener so unhandled job failures never trigger uncaughtException
    // even when the user hasn't attached an "error" listener.
    super.on("error", () => {});

    this.#concurrency = positiveInteger(
      options.concurrency ?? DEFAULT_CONCURRENCY,
      "concurrency"
    );
    this.#defaultRetries = nonNegativeInteger(
      options.defaultRetries ?? 0,
      "defaultRetries"
    );
    this.#defaultPriority = safeInteger(
      options.defaultPriority ?? 0,
      "defaultPriority"
    );
    this.#retryDelay = setTimeoutDelay(
      options.retryDelay ?? DEFAULT_RETRY_DELAY,
      "retryDelay"
    );
    this.#retryBackoff = options.retryBackoff ?? "fixed";
    this.#retryJitter = options.retryJitter ?? 0;
    if (!Number.isFinite(this.#retryJitter) || this.#retryJitter < 0 || this.#retryJitter > 1) {
      throw new RangeError("retryJitter must be between 0 and 1.");
    }
    this.#computeRetryDelayFn = options.computeRetryDelay;
    this.#shouldRetryFn = options.shouldRetry;
    this.#idFactory = options.idFactory ?? defaultIdFactory;
    this.#unrefTimers = options.unrefTimers ?? true;
    this.#telemetryOnSpan = options.telemetry?.onSpan;

    if (options.rateLimit !== undefined) {
      this.#rateLimitMax = positiveInteger(options.rateLimit.max, "rateLimit.max");
      this.#rateLimitPerMs = setTimeoutDelay(positiveInteger(options.rateLimit.perMs, "rateLimit.perMs"), "rateLimit.perMs");
      this.#windowStart = performance.now();
    }

    if (options.maxSize !== undefined) {
      this.#maxSize = positiveInteger(options.maxSize, "maxSize");
    }

    if (options.defaultTimeout !== undefined) {
      this.#defaultTimeout = setTimeoutDelay(positiveInteger(options.defaultTimeout, "defaultTimeout"), "defaultTimeout");
    }
  }

  // ── Getters ──────────────────────────────────────────────────────────────────

  get size(): number {
    return this.pending + this.active;
  }

  get pending(): number {
    return this.#ready.size + this.#delayed.size - this.#removedJobs.size;
  }

  get active(): number {
    return this.#running;
  }

  get completed(): number {
    return this.#completed;
  }

  get failed(): number {
    return this.#failed;
  }

  // ── Public API ────────────────────────────────────────────────────────────────

  add(data: TData, options: AddOptions = {}): Job<TData> {
    const { job, delay } = this.#prepareJob(data, options);
    this.#registry.set(job.id, job);
    const snapshot = this.#enqueueJob(job, delay);
    this.#drain();
    return snapshot;
  }

  addBulk(items: Array<{ data: TData; options?: AddOptions }>): Job<TData>[] {
    if (
      this.#maxSize !== undefined &&
      this.size + items.length > this.#maxSize
    ) {
      throw new QueueFullError(this.#maxSize);
    }

    // First pass: validate and prepare all items (all-or-nothing)
    const prepared: Array<{ job: InternalJob<TData>; delay: number }> = [];
    const ids = new Set<string>();
    for (const { data, options = {} } of items) {
      const item = this.#prepareJob(data, options);
      if (ids.has(item.job.id)) throw new QueueDuplicateIdError(item.job.id);
      ids.add(item.job.id);
      prepared.push(item);
    }

    // Second pass: enqueue all (single #drain at the end)
    const results: Job<TData>[] = [];
    for (const { job, delay } of prepared) {
      this.#registry.set(job.id, job);
      results.push(this.#enqueueJob(job, delay));
    }

    this.#drain();
    return results;
  }

  process(handler: QueueHandler<TData, TResult>, options: ProcessOptions = {}): this {
    if (typeof handler !== "function") {
      throw new TypeError("Queue handler must be a function.");
    }

    if (this.#handler !== undefined) {
      globalThis.process.emitWarning(
        "Queue.process() called with a handler already set; replacing.",
        "QueueWarning"
      );
    }

    this.#handler = handler;

    if (options.concurrency !== undefined) {
      this.#concurrency = positiveInteger(options.concurrency, "concurrency");
    }

    this.#drain();
    return this;
  }

  pause(): this {
    this.#paused = true;
    return this;
  }

  resume(): this {
    this.#paused = false;
    this.#drain();
    return this;
  }

  clear(options: ClearOptions = {}): this {
    if (options.abortActive) {
      for (const id of this.#activeIds) {
        const job = this.#registry.get(id);
        if (job !== undefined) {
          job.cancelled = true;
          job.controller.abort(new QueueAbortedError(id));
        }
      }
    }

    for (const id of this.#registry.keys()) {
      if (!this.#activeIds.has(id)) this.#registry.delete(id);
    }
    this.#ready.clear();
    this.#delayed.clear();
    this.#removedJobs.clear();
    this.#clearTimer();
    if (this.#rateLimitTimer !== undefined) {
      clearTimeout(this.#rateLimitTimer);
      this.#rateLimitTimer = undefined;
    }
    this.#drain();
    return this;
  }

  getJob(id: string): Job<TData> | undefined {
    const job = this.#registry.get(id);
    return job !== undefined ? publicJob(job) : undefined;
  }

  remove(id: string): boolean {
    const job = this.#registry.get(id);
    if (job === undefined || this.#activeIds.has(id)) {
      return false;
    }

    this.#registry.delete(id);
    this.#removedJobs.add(job);
    this.#drain();
    return true;
  }

  cancel(id: string): boolean {
    const job = this.#registry.get(id);
    if (job === undefined) {
      return false;
    }

    if (this.#activeIds.has(id)) {
      // Active: abort the controller — the .catch in #runJob will handle cleanup
      job.cancelled = true;
      job.controller.abort(new QueueAbortedError(id));
    } else {
      // Pending: remove and immediately fail
      this.#registry.delete(id);
      this.#removedJobs.add(job);
      this.#failed += 1;
      const snapshot = publicJob(job);
      const error = new QueueAbortedError(id);
      this.#notify("failed", { job: snapshot, error });
      this.#notify("error", error);
      this.#drain();
    }

    return true;
  }

  metrics(): MetricsSnapshot {
    const now = performance.now();
    const elapsedSeconds = (now - this.#metricsWindowStart) / 1000;
    const throughput = elapsedSeconds > 0 ? this.#completedInWindow / elapsedSeconds : 0;
    const totalFinished = this.#completed + this.#failed;
    const avgWaitTime = totalFinished > 0 ? this.#totalWaitTime / totalFinished : 0;
    const avgProcessingTime = totalFinished > 0 ? this.#totalProcessingTime / totalFinished : 0;

    this.#metricsWindowStart = now;
    this.#completedInWindow = 0;

    return {
      completed: this.#completed,
      failed: this.#failed,
      pending: this.pending,
      active: this.active,
      throughput,
      avgWaitTime,
      avgProcessingTime,
    };
  }

  onIdle(): Promise<void> {
    if (this.pending === 0 && this.active === 0) {
      return Promise.resolve();
    }

    return new Promise<void>((resolve) => {
      this.#idleWaiters.push(resolve);
    });
  }

  // ── Typed event overloads ─────────────────────────────────────────────────────

  override emit(eventName: "active", job: Job<TData>): boolean;
  override emit(eventName: "completed", job: Job<TData>, result: TResult): boolean;
  override emit(eventName: "failed", event: FailedEvent<TData>): boolean;
  override emit(eventName: "retry", event: RetryEvent<TData>): boolean;
  override emit(eventName: "drain"): boolean;
  override emit(eventName: "error", error: unknown): boolean;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  override emit(eventName: string | symbol, ...args: any[]): boolean {
    return super.emit(eventName, ...args);
  }

  override on(eventName: "active", listener: (job: Job<TData>) => void): this;
  override on(eventName: "completed", listener: (job: Job<TData>, result: TResult) => void): this;
  override on(eventName: "failed", listener: (event: FailedEvent<TData>) => void): this;
  override on(eventName: "retry", listener: (event: RetryEvent<TData>) => void): this;
  override on(eventName: "drain", listener: () => void): this;
  override on(eventName: "error", listener: (error: unknown) => void): this;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  override on(eventName: string | symbol, listener: (...args: any[]) => void): this {
    return super.on(eventName, listener);
  }

  override once(eventName: "active", listener: (job: Job<TData>) => void): this;
  override once(eventName: "completed", listener: (job: Job<TData>, result: TResult) => void): this;
  override once(eventName: "failed", listener: (event: FailedEvent<TData>) => void): this;
  override once(eventName: "retry", listener: (event: RetryEvent<TData>) => void): this;
  override once(eventName: "drain", listener: () => void): this;
  override once(eventName: "error", listener: (error: unknown) => void): this;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  override once(eventName: string | symbol, listener: (...args: any[]) => void): this {
    return super.once(eventName, listener);
  }

  override off(eventName: "active", listener: (job: Job<TData>) => void): this;
  override off(eventName: "completed", listener: (job: Job<TData>, result: TResult) => void): this;
  override off(eventName: "failed", listener: (event: FailedEvent<TData>) => void): this;
  override off(eventName: "retry", listener: (event: RetryEvent<TData>) => void): this;
  override off(eventName: "drain", listener: () => void): this;
  override off(eventName: "error", listener: (error: unknown) => void): this;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  override off(eventName: string | symbol, listener: (...args: any[]) => void): this {
    return super.off(eventName, listener);
  }

  // ── Internal helpers ──────────────────────────────────────────────────────────

  #prepareJob(
    data: TData,
    options: AddOptions
  ): { job: InternalJob<TData>; delay: number } {
    if (this.#maxSize !== undefined && this.size >= this.#maxSize) {
      throw new QueueFullError(this.#maxSize);
    }

    const id = options.id ?? this.#idFactory();

    if (this.#registry.has(id)) {
      throw new QueueDuplicateIdError(id);
    }

    const delay = setTimeoutDelay(options.delay ?? 0, "delay");

    const job: InternalJob<TData> = {
      id,
      data,
      priority: safeInteger(options.priority ?? this.#defaultPriority, "priority"),
      attempts: 0,
      enqueuedAt: Date.now(),
      enqueuedAtMono: performance.now(),
      maxRetries: nonNegativeInteger(options.retries ?? this.#defaultRetries, "retries"),
      sequence: this.#sequence++,
      controller: new AbortController(),
    };

    if (delay > 0) {
      job.delay = delay;
    }

    if (options.timeout !== undefined) {
      job.timeout = setTimeoutDelay(positiveInteger(options.timeout, "timeout"), "timeout");
      job.internalTimeout = job.timeout;
    } else if (this.#defaultTimeout !== undefined) {
      job.timeout = this.#defaultTimeout;
      job.internalTimeout = this.#defaultTimeout;
    }

    return { job, delay };
  }

  #enqueueJob(job: InternalJob<TData>, delay: number): Job<TData> {
    this.#idle = false;
    if (delay > 0) {
      this.#delayed.push({ job, dueAt: performance.now() + delay });
    } else {
      this.#ready.push(job);
    }
    return publicJob(job);
  }

  #drain(): void {
    if (this.#isDraining) {
      return;
    }

    this.#isDraining = true;

    try {
      this.#moveDueDelayedJobs();

      while (
        !this.#paused &&
        this.#handler !== undefined &&
        this.#running < this.#concurrency
      ) {
        const job = this.#dequeueReady();

        if (job === undefined) {
          break;
        }

        if (!this.#checkRateLimit()) {
          this.#ready.push(job);
          break;
        }
        this.#runJob(job);
      }

      this.#scheduleDelayed();
    } finally {
      this.#isDraining = false;
    }
    this.#maybeEmitDrain();
  }

  #dequeueReady(): InternalJob<TData> | undefined {
    while (true) {
      const job = this.#ready.pop();

      if (job === undefined) {
        return undefined;
      }

      if (this.#removedJobs.has(job)) {
        this.#removedJobs.delete(job);
        continue;
      }

      return job;
    }
  }

  #moveDueDelayedJobs(): void {
    const now = performance.now();

    while (true) {
      const next = this.#delayed.peek();

      if (next === undefined || next.dueAt > now) {
        return;
      }

      this.#delayed.pop();

      if (this.#removedJobs.has(next.job)) {
        this.#removedJobs.delete(next.job);
        continue;
      }

      this.#ready.push(next.job);
    }
  }

  #scheduleDelayed(): void {
    this.#clearTimer();

    // Skip already-removed items at the top of the heap
    while (true) {
      const next = this.#delayed.peek();

      if (next === undefined) {
        return;
      }

      if (!this.#removedJobs.has(next.job)) {
        const delay = Math.max(0, next.dueAt - performance.now());
        this.#timer = setTimeout(() => {
          this.#timer = undefined;
          this.#drain();
        }, delay);

        if (this.#unrefTimers) {
          this.#timer.unref?.();
        }

        return;
      }

      // Clean up the removed item from the top of the delayed heap
      this.#delayed.pop();
      this.#removedJobs.delete(next.job);
    }
  }

  #clearTimer(): void {
    if (this.#timer !== undefined) {
      clearTimeout(this.#timer);
      this.#timer = undefined;
    }
  }

  #checkRateLimit(): boolean {
    if (this.#rateLimitMax === undefined) return true;

    const now = performance.now();

    // Advance to the current tumbling window
    if (now >= this.#windowStart + this.#rateLimitPerMs!) {
      const windows = Math.floor((now - this.#windowStart) / this.#rateLimitPerMs!);
      this.#windowStart += windows * this.#rateLimitPerMs!;
      this.#tokensUsed = 0;
    }

    if (this.#tokensUsed >= this.#rateLimitMax) {
      this.#scheduleRateLimitDrain();
      return false;
    }

    this.#tokensUsed += 1;
    return true;
  }

  #scheduleRateLimitDrain(): void {
    if (this.#rateLimitTimer !== undefined) return;
    const nextWindow = this.#windowStart + this.#rateLimitPerMs!;
    const delay = Math.max(0, nextWindow - performance.now());
    this.#rateLimitTimer = setTimeout(() => {
      this.#rateLimitTimer = undefined;
      this.#drain();
    }, delay);
    if (this.#unrefTimers) {
      this.#rateLimitTimer.unref?.();
    }
  }

  // User callbacks must not change the outcome or accounting of a job.
  #notify(event: string, ...args: unknown[]): void {
    for (const listener of this.rawListeners(event)) {
      try {
        Reflect.apply(listener, this, args);
      } catch (error) {
        this.#reportCallbackError(error);
      }
    }
  }

  #reportCallbackError(error: unknown): void {
    globalThis.process.emitWarning(
      "Queue callback threw: " + (error instanceof Error ? error.message : String(error)),
      "QueueWarning"
    );
  }

  #reportSpan(span: TelemetrySpan): void {
    try {
      this.#telemetryOnSpan?.(span);
    } catch (error) {
      this.#reportCallbackError(error);
    }
  }

  #runJob(job: InternalJob<TData>): void {
    const handler = this.#handler;
    if (handler === undefined) {
      this.#ready.push(job);
      return;
    }
    this.#running += 1;
    this.#activeIds.add(job.id);
    // Keep the initial signal exposed by add(); subsequent attempts get a fresh one.
    if (job.attempts > 0) job.controller = new AbortController();
    job.attempts += 1;
    job.startedAt = Date.now();
    job.startedAtMono = performance.now();
    job.firstStartedAtMono ??= job.startedAtMono;
    const exposedJob = publicJob(job);
    this.#notify("active", exposedJob);
    void this.#finishJob(handler, job, exposedJob);
  }

  async #finishJob(
    handler: QueueHandler<TData, TResult>,
    job: InternalJob<TData>,
    exposedJob: Job<TData>
  ): Promise<void> {
    let outcome: { ok: true; result: TResult } | { ok: false; error: unknown };
    try {
      outcome = { ok: true, result: await this.#execute(handler, job) };
    } catch (error) {
      outcome = { ok: false, error };
    }

    const durationMs = performance.now() - job.startedAtMono!;
    job.processingTime = (job.processingTime ?? 0) + durationMs;

    // Evaluate retry policy while the job still owns its slot. A policy callback
    // can cancel the job or throw; neither may leave a phantom registry entry.
    let retryDelay: number | undefined;
    if (!outcome.ok && !job.cancelled &&
        !(outcome.error instanceof QueueAbortedError) &&
        job.attempts <= job.maxRetries) {
      try {
        if (this.#shouldRetryFn?.(outcome.error, job.attempts) ?? true) {
          retryDelay = this.#getRetryDelay(job.attempts, outcome.error);
        }
      } catch (error) {
        outcome = { ok: false, error };
      }
    }
    if (job.cancelled) {
      outcome = { ok: false, error: new QueueAbortedError(job.id) };
      retryDelay = undefined;
    }

    this.#running -= 1;
    this.#activeIds.delete(job.id);
    try {
      if (retryDelay !== undefined && !outcome.ok) {
        this.#delayed.push({ job, dueAt: performance.now() + retryDelay });
        this.#notify("retry", {
          job: exposedJob, error: outcome.error,
          nextAttempt: job.attempts + 1, delay: retryDelay,
        });
        return;
      }

      this.#registry.delete(job.id);
      this.#totalWaitTime += job.firstStartedAtMono! - job.enqueuedAtMono;
      this.#totalProcessingTime += job.processingTime;
      if (outcome.ok) {
        this.#completed += 1;
        this.#completedInWindow += 1;
        this.#notify("completed", exposedJob, outcome.result);
      } else {
        this.#failed += 1;
        this.#notify("failed", { job: exposedJob, error: outcome.error });
        this.#notify("error", outcome.error);
      }
      this.#reportSpan({ jobId: job.id, event: "job", durationMs, success: outcome.ok });
    } finally {
      this.#drain();
    }
  }

  async #execute(
    handler: QueueHandler<TData, TResult>,
    job: InternalJob<TData>
  ): Promise<TResult> {
    const signal = job.controller.signal;
    let timer: NodeJS.Timeout | undefined;
    if (job.internalTimeout !== undefined) {
      timer = setTimeout(() => {
        job.controller.abort(new QueueTimeoutError(job.id, job.internalTimeout!));
      }, job.internalTimeout);
      if (this.#unrefTimers) timer.unref?.();
    }

    // Abort is cooperative. Never release the slot until the handler settles,
    // even if it ignores the signal. This preserves the concurrency invariant.
    try {
      await Promise.resolve();
      if (signal.aborted) throw signal.reason;
      const result = await handler(publicJob(job));
      if (signal.aborted) throw signal.reason;
      return result;
    } catch (error) {
      throw signal.aborted ? signal.reason : error;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  #getRetryDelay(attempt: number, error: unknown): number {
    const baseDelay = this.#retryDelay;

    if (this.#computeRetryDelayFn !== undefined) {
      return setTimeoutDelay(this.#computeRetryDelayFn({ attempt, error, baseDelay }), "retry delay");
    }

    let delay: number;

    if (this.#retryBackoff === "exponential") {
      delay = baseDelay === 0 ? 0 : Math.min(2_147_483_647, baseDelay * Math.pow(2, attempt - 1));
    } else {
      delay = baseDelay;
    }

    if (this.#retryJitter > 0) {
      const jitterRange = delay * this.#retryJitter;
      delay = delay + (Math.random() * 2 - 1) * jitterRange;
    }

    return Math.min(2_147_483_647, Math.max(0, Math.round(delay)));
  }

  #maybeEmitDrain(): void {
    if (this.#running === 0 && this.pending === 0 && !this.#idle) {
      this.#idle = true;
      const waiters = this.#idleWaiters.splice(0);
      for (const resolve of waiters) resolve();
      this.#notify("drain");
    }
  }
}

function publicJob<TData>(job: InternalJob<TData>): Job<TData> {
  const result: Job<TData> = {
    id: job.id,
    data: job.data,
    priority: job.priority,
    attempts: job.attempts,
    enqueuedAt: job.enqueuedAt,
    createdAt: job.enqueuedAt,
    signal: job.controller.signal,
  };

  if (job.startedAt !== undefined) result.startedAt = job.startedAt;
  if (job.delay !== undefined) result.delay = job.delay;
  if (job.timeout !== undefined) result.timeout = job.timeout;

  return result;
}
