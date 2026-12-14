/**
 * A least-recently-used map whose entries also expire. A hit moves the key to the back; an insert past capacity
 * drops the front; an entry older than the TTL is gone, so a tile table that was rebuilt shows up without a restart.
 */
export class Lru<V> {
  private map = new Map<string, { value: V; at: number }>();
  constructor(
    readonly capacity: number,
    private readonly ttlMs = Number.POSITIVE_INFINITY,
    private readonly now: () => number = () => Date.now(),
  ) {}

  get size(): number {
    return this.map.size;
  }

  private fresh(key: string): { value: V; at: number } | undefined {
    const e = this.map.get(key);
    if (!e) return undefined;
    if (this.now() - e.at >= this.ttlMs) {
      this.map.delete(key);
      return undefined;
    }
    return e;
  }

  /** Drops every entry; returns how many there were. */
  clear(): number {
    const n = this.map.size;
    this.map.clear();
    return n;
  }

  has(key: string): boolean {
    return this.fresh(key) !== undefined;
  }

  get(key: string): V | undefined {
    const e = this.fresh(key);
    if (!e) return undefined;
    this.map.delete(key);
    this.map.set(key, e);
    return e.value;
  }

  set(key: string, value: V): void {
    this.map.delete(key);
    this.map.set(key, { value, at: this.now() });
    while (this.map.size > this.capacity) {
      const oldest = this.map.keys().next();
      if (oldest.done) break;
      this.map.delete(oldest.value);
    }
  }
}
