export class MinHeap<T> {
  #items: T[] = [];
  readonly #compare: (left: T, right: T) => number;

  constructor(compare: (left: T, right: T) => number) {
    this.#compare = compare;
  }

  get size(): number {
    return this.#items.length;
  }

  clear(): void {
    this.#items = [];
  }

  peek(): T | undefined {
    return this.#items[0];
  }

  push(item: T): void {
    this.#items.push(item);
    this.#bubbleUp(this.#items.length - 1);
  }

  pop(): T | undefined {
    const first = this.#items[0];

    if (first === undefined) {
      return undefined;
    }

    const last = this.#items.pop();

    if (last !== undefined && this.#items.length > 0) {
      this.#items[0] = last;
      this.#bubbleDown(0);
    }

    return first;
  }

  #bubbleUp(index: number): void {
    let current = index;

    while (current > 0) {
      const parent = Math.floor((current - 1) / 2);

      if (this.#compare(this.#items[current] as T, this.#items[parent] as T) >= 0) {
        return;
      }

      this.#swap(current, parent);
      current = parent;
    }
  }

  #bubbleDown(index: number): void {
    let current = index;

    while (true) {
      const left = current * 2 + 1;
      const right = left + 1;
      let smallest = current;

      if (
        left < this.#items.length &&
        this.#compare(this.#items[left] as T, this.#items[smallest] as T) < 0
      ) {
        smallest = left;
      }

      if (
        right < this.#items.length &&
        this.#compare(this.#items[right] as T, this.#items[smallest] as T) < 0
      ) {
        smallest = right;
      }

      if (smallest === current) {
        return;
      }

      this.#swap(current, smallest);
      current = smallest;
    }
  }

  #swap(left: number, right: number): void {
    const item = this.#items[left] as T;
    this.#items[left] = this.#items[right] as T;
    this.#items[right] = item;
  }
}
