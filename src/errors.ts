export class QueueFullError extends Error {
  constructor(maxSize: number) {
    super(`Queue is full. maxSize is ${maxSize}.`);
    this.name = "QueueFullError";
  }
}

export class QueueTimeoutError extends Error {
  constructor(jobId: string, timeout: number) {
    super(`Job "${jobId}" timed out after ${timeout}ms.`);
    this.name = "QueueTimeoutError";
  }
}

export class QueueAbortedError extends Error {
  constructor(jobId: string) {
    super(`Job "${jobId}" was cancelled.`);
    this.name = "QueueAbortedError";
  }
}

export class QueueDuplicateIdError extends Error {
  constructor(jobId: string) {
    super(`A job with id "${jobId}" already exists in the queue.`);
    this.name = "QueueDuplicateIdError";
  }
}

export class QueueClosedError extends Error {
  constructor() {
    super("Queue is closed and cannot accept new jobs.");
    this.name = "QueueClosedError";
  }
}
