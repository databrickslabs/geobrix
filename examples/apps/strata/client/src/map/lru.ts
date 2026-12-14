/** A map that keeps the most recently used `capacity` entries: a hit moves the key to the back, an insert past capacity drops the front. */
export class LruMap<K, V> {
  private map = new Map<K, V>();
  constructor(readonly capacity: number) {}

  get size(): number {
    return this.map.size;
  }

  get(key: K): V | undefined {
    if (!this.map.has(key)) return undefined;
    const v = this.map.get(key) as V;
    this.map.delete(key);
    this.map.set(key, v);
    return v;
  }

  set(key: K, value: V): this {
    this.map.delete(key);
    this.map.set(key, value);
    while (this.map.size > this.capacity) this.map.delete(this.map.keys().next().value as K);
    return this;
  }

  delete(key: K): boolean {
    return this.map.delete(key);
  }

  /** Drops every entry; returns how many there were. */
  clear(): number {
    const n = this.map.size;
    this.map.clear();
    return n;
  }

  has(key: K): boolean {
    return this.map.has(key);
  }
}
