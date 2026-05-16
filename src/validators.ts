// 2^31 - 1: the maximum delay Node.js setTimeout accepts before wrapping around
const MAX_TIMEOUT_MS = 2_147_483_647;

export function positiveInteger(value: number, fieldName: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${fieldName} must be a positive integer.`);
  }
  return value;
}

export function nonNegativeInteger(value: number, fieldName: string): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${fieldName} must be a non-negative integer.`);
  }
  return value;
}

export function safeInteger(value: number, fieldName: string): number {
  if (!Number.isSafeInteger(value)) {
    throw new RangeError(`${fieldName} must be a safe integer.`);
  }
  return value;
}

export function setTimeoutDelay(value: number, fieldName: string): number {
  nonNegativeInteger(value, fieldName);
  if (value > MAX_TIMEOUT_MS) {
    throw new RangeError(
      `${fieldName} must not exceed ${MAX_TIMEOUT_MS}ms (2^31 - 1). Got ${value}.`
    );
  }
  return value;
}
