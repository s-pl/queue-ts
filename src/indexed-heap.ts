/** Internal heap for unique objects that belong to at most one heap at a time. */
export class IndexedHeap<T extends { heapIndex: number }> {
  #items: T[] = [];

  constructor(private readonly compare: (a: T, b: T) => number) {}

  get size(): number {
    return this.#items.length;
  }

  peek(): T | undefined {
    return this.#items[0];
  }

  clear(): void {
    for (const item of this.#items) item.heapIndex = -1;
    this.#items = [];
  }

  push(item: T): void {
    this.#items.push(item);
    this.#up(this.#items.length - 1, item);
  }

  pop(): T | undefined {
    const first = this.#items[0];
    if (first === undefined) return undefined;
    this.#remove(first, 0);
    return first;
  }

  remove(item: T): boolean {
    const index = item.heapIndex;
    if (this.#items[index] !== item) return false;
    this.#remove(item, index);
    return true;
  }

  #remove(item: T, index: number): void {
    const last = this.#items.pop()!;
    item.heapIndex = -1;
    if (index >= this.#items.length) return;
    if (index > 0 && this.compare(last, this.#items[(index - 1) >>> 1]!) < 0) {
      this.#up(index, last);
    } else {
      this.#down(index, last);
    }
  }

  #up(index: number, item: T): void {
    const items = this.#items;
    while (index > 0) {
      const parent = (index - 1) >>> 1;
      const previous = items[parent]!;
      if (this.compare(item, previous) >= 0) break;
      items[index] = previous;
      previous.heapIndex = index;
      index = parent;
    }
    items[index] = item;
    item.heapIndex = index;
  }

  #down(index: number, item: T): void {
    const items = this.#items;
    const length = items.length;
    for (let child = index * 2 + 1; child < length; child = index * 2 + 1) {
      if (child + 1 < length && this.compare(items[child + 1]!, items[child]!) < 0) child++;
      const next = items[child]!;
      if (this.compare(next, item) >= 0) break;
      items[index] = next;
      next.heapIndex = index;
      index = child;
    }
    items[index] = item;
    item.heapIndex = index;
  }
}
