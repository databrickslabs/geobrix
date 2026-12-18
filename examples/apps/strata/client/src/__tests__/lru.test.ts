import { expect, test } from "vitest";
import { LruMap } from "../map/lru";

test("keeps the most recently used entries: an insert past capacity drops the oldest, and a read keeps an entry", () => {
  const m = new LruMap<string, number>(3);
  m.set("a", 1).set("b", 2).set("c", 3);
  expect(m.get("a")).toBe(1);
  m.set("d", 4);
  expect(m.size).toBe(3);
  expect(m.has("b")).toBe(false);
  expect([m.get("a"), m.get("c"), m.get("d")]).toEqual([1, 3, 4]);
  m.set("c", 30);
  expect(m.size).toBe(3);
  expect(m.get("c")).toBe(30);
  expect(m.delete("a")).toBe(true);
  expect(m.get("a")).toBeUndefined();
  expect(m.size).toBe(2);
});
