import { describe, expect, it } from "vitest";
import { MinHeap } from "../src/index.js";

describe("MinHeap", () => {
  it("returns undefined from pop on an empty heap", () => {
    const heap = new MinHeap<number>((a, b) => a - b);
    expect(heap.pop()).toBeUndefined();
    expect(heap.peek()).toBeUndefined();
    expect(heap.size).toBe(0);
  });

  it("maintains min-heap invariant with 1000 random insertions", () => {
    const heap = new MinHeap<number>((a, b) => a - b);
    const values: number[] = [];

    for (let i = 0; i < 1000; i++) {
      const v = Math.floor(Math.random() * 10_000);
      values.push(v);
      heap.push(v);
    }

    values.sort((a, b) => a - b);

    const extracted: number[] = [];
    while (heap.size > 0) {
      extracted.push(heap.pop() as number);
    }

    expect(extracted).toEqual(values);
  });

  it("peek always returns the current minimum without removing it", () => {
    const heap = new MinHeap<number>((a, b) => a - b);
    heap.push(5);
    heap.push(2);
    heap.push(8);

    expect(heap.peek()).toBe(2);
    expect(heap.size).toBe(3);
    expect(heap.peek()).toBe(2);
  });

  it("handles single element push and pop", () => {
    const heap = new MinHeap<number>((a, b) => a - b);
    heap.push(42);
    expect(heap.peek()).toBe(42);
    expect(heap.pop()).toBe(42);
    expect(heap.size).toBe(0);
  });

  it("resolves ties stably using a secondary comparator key", () => {
    interface Item {
      priority: number;
      seq: number;
    }
    const heap = new MinHeap<Item>((a, b) => {
      if (a.priority !== b.priority) return a.priority - b.priority;
      return a.seq - b.seq;
    });

    heap.push({ priority: 1, seq: 3 });
    heap.push({ priority: 1, seq: 1 });
    heap.push({ priority: 1, seq: 2 });

    expect(heap.pop()?.seq).toBe(1);
    expect(heap.pop()?.seq).toBe(2);
    expect(heap.pop()?.seq).toBe(3);
  });

  it("clears all items", () => {
    const heap = new MinHeap<number>((a, b) => a - b);
    heap.push(1);
    heap.push(2);
    heap.push(3);
    heap.clear();
    expect(heap.size).toBe(0);
    expect(heap.pop()).toBeUndefined();
  });
});
