import { tableFromIPC } from "apache-arrow";
import { describe, expect, test } from "vitest";
import { wireArrow } from "../dev/wireTypes";

describe("the fixture server's Arrow", () => {
  test("a TIMESTAMP column goes out as Timestamp(MICROSECOND), the other columns as they were inferred", () => {
    const t = tableFromIPC(wireArrow([{ measured_at: "2026-12-15T08:30:15.250Z", n: 5, s: "x" }, { measured_at: null, n: 6, s: "y" }]));
    expect(String(t.schema.fields[0].type)).toBe("Timestamp<MICROSECOND>");
    expect(t.getChild("measured_at")!.get(0)).toBe(Date.UTC(2026, 11, 15, 8, 30, 15, 250));
    expect(t.getChild("measured_at")!.get(1)).toBeNull();
    expect(t.getChild("n")!.toArray()).toEqual(Float64Array.from([5, 6]));
    expect(t.getChild("s")!.get(0)).toBe("x");
  });
  test("a column of that name that holds no time stays as it is", () => {
    const t = tableFromIPC(wireArrow([{ measured_at: "not a time" }]));
    expect(String(t.schema.fields[0].type)).toMatch(/Utf8/);
  });
});
