export type QueueEvent = "active" | "completed" | "failed" | "retry" | "drain" | "error";

export interface Job<T> {
  id: string;
  data: T;
  priority: number;
  attempts: number;
  enqueuedAt: number;
  /** @deprecated Use enqueuedAt instead. Will be removed in v2. */
  createdAt: number;
  startedAt?: number;
  delay?: number;
  timeout?: number;
  signal: AbortSignal;
}

export interface QueueOptions {
  concurrency?: number;
  maxSize?: number;
  defaultRetries?: number;
  defaultTimeout?: number;
  defaultPriority?: number;
  retryDelay?: number;
  retryBackoff?: "fixed" | "exponential";
  retryJitter?: number;
  computeRetryDelay?: (ctx: { attempt: number; error: unknown; baseDelay: number }) => number;
  shouldRetry?: (error: unknown, attempt: number) => boolean;
  idFactory?: () => string;
  unrefTimers?: boolean;
  rateLimit?: RateLimitOptions;
  telemetry?: { onSpan?: (span: TelemetrySpan) => void };
}

export interface AddOptions {
  id?: string;
  delay?: number;
  priority?: number;
  retries?: number;
  timeout?: number;
}

export interface ProcessOptions {
  concurrency?: number;
}

export interface ClearOptions {
  abortActive?: boolean;
}

export interface CloseOptions {
  /** Cancel pending jobs and signal running handlers instead of draining. */
  abort?: boolean;
}

export interface RateLimitOptions {
  max: number;
  perMs: number;
}

export interface TelemetrySpan {
  jobId: string;
  event: "job";
  durationMs: number;
  success: boolean;
}

export interface MetricsSnapshot {
  completed: number;
  failed: number;
  pending: number;
  active: number;
  /** Jobs completed per second since the last call to metrics() (or since queue creation). */
  throughput: number;
  /** Average milliseconds from enqueue to first execution, across all finished jobs. */
  avgWaitTime: number;
  /** Average milliseconds spent executing, across all finished jobs. */
  avgProcessingTime: number;
}

export type QueueHandler<TData, TResult = unknown> = (
  job: Job<TData>
) => Promise<TResult> | TResult;

export interface FailedEvent<T> {
  job: Job<T>;
  error: unknown;
}

export interface RetryEvent<T> extends FailedEvent<T> {
  nextAttempt: number;
  delay: number;
}
