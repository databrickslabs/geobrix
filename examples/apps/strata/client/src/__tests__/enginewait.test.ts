import { describe, expect, test } from "vitest";
import { chipText, waitKind, type EngineWait } from "../map/promptWords";
import type { Unserved } from "../map/telemetry";

const gaps = (n: number, reason = "timeout"): Unserved[] => Array.from({ length: n }, (_, i) => ({ key: `12/${i}/1`, tileset: "naip", reason }));
const wait = (o: Partial<EngineWait> = {}): EngineWait => ({ state: "running", sinceMs: 18_000, served: 0, fallbackOn: false, waited: false, ...o });

describe("what the chip says while an engine is slow", () => {
  test("without a state it says what it always has", () => {
    expect(chipText("dbsql", gaps(36), false)).toBe("DBSQL: 36 tiles still slow");
    expect(chipText("dbsql", gaps(1), false)).toBe("DBSQL: 1 tile still slow");
    expect(chipText("dbsql", gaps(36), false, null)).toBe("DBSQL: 36 tiles still slow");
    expect(chipText("dbsql", gaps(0), true)).toBe("DBSQL: all tiles served");
    expect(chipText("dbsql", gaps(0), false)).toBeNull();
  });

  test("a warehouse that is starting or stopped is said to be starting, with the wait and the tiles waiting", () => {
    for (const state of ["starting", "stopped"] as const) {
      expect(chipText("dbsql", gaps(36), true, wait({ state, sinceMs: 42_000 }))).toBe("DBSQL: the warehouse is starting, waiting on its first answer · 42 s (36 tiles waiting)");
    }
    expect(chipText("rt", gaps(1), true, wait({ state: "starting", sinceMs: 3_000 }))).toBe("Lakehouse RT: the warehouse is starting, waiting on its first answer · 3 s (1 tile waiting)");
  });

  test("a Lakebase compute that is waking or idle is said to be waking up", () => {
    for (const state of ["waking", "idle"] as const) {
      expect(chipText("lakebase", gaps(8), true, wait({ state, sinceMs: 12_000 }))).toBe("Lakebase: the compute is waking up · 12 s (8 tiles waiting)");
    }
    expect(chipText("lakebase", gaps(1), true, wait({ state: "waking", sinceMs: 1_000 }))).toBe("Lakebase: the compute is waking up · 1 s (1 tile waiting)");
  });

  test("a running engine that has served nothing since the switch is waiting on its first answer", () => {
    expect(chipText("dbsql", gaps(36), true, wait())).toBe("DBSQL: waiting on the first answer · 18 s (36 tiles)");
    expect(chipText("lakebase", gaps(1), true, wait({ sinceMs: 90_000 }))).toBe("Lakebase: waiting on the first answer · 1 min 30 s (1 tile)");
  });

  test("a running engine that has served some tiles is just slow for the rest", () => {
    expect(chipText("dbsql", gaps(12), true, wait({ served: 4 }))).toBe("DBSQL: 12 tiles still slow");
  });

  test("an unknown or unconfigured state, or the wrong kind of state for the engine, changes nothing", () => {
    for (const state of [null, "unknown", "unconfigured"] as const) expect(chipText("dbsql", gaps(5), true, wait({ state }))).toBe("DBSQL: 5 tiles still slow");
    expect(chipText("dbsql", gaps(5), true, wait({ state: "waking" }))).toBe("DBSQL: 5 tiles still slow");
    expect(chipText("lakebase", gaps(5), true, wait({ state: "stopped" }))).toBe("Lakebase: 5 tiles still slow");
  });

  test("errors and the tiles an engine lacks are said as before, after the wait", () => {
    const mixed = [...gaps(3), ...gaps(2, "error"), ...gaps(1, "missing")];
    expect(chipText("dbsql", mixed, true, wait({ state: "starting", sinceMs: 5_000 }))).toBe("DBSQL: the warehouse is starting, waiting on its first answer · 5 s (3 tiles waiting), 2 tiles still failing, 1 tile the engine does not have");
    // no slow tile: nothing to wait on
    expect(chipText("dbsql", gaps(2, "error"), true, wait({ state: "starting" }))).toBe("DBSQL: 2 tiles still failing");
    expect(chipText("dbsql", gaps(1, "missing"), true, wait({ state: "running" }))).toBe("DBSQL: 1 tile the engine does not have");
  });

  test("counts and times are said whole, in a unit that fits", () => {
    expect(chipText("dbsql", gaps(12_345), true, wait({ state: "starting", sinceMs: 125_000 }))).toBe("DBSQL: the warehouse is starting, waiting on its first answer · 2 min 5 s (12.3K tiles waiting)");
  });

  test("with the Volume standing in, it says so", () => {
    expect(chipText("dbsql", gaps(36), true, wait({ state: "starting", sinceMs: 42_000, fallbackOn: true }))).toBe("DBSQL: the warehouse is starting, waiting on its first answer · 42 s (36 tiles waiting), showing Volume tiles meanwhile");
    expect(chipText("lakebase", gaps(8), true, wait({ state: "waking", sinceMs: 12_000, fallbackOn: true }))).toBe("Lakebase: the compute is waking up · 12 s (8 tiles waiting), showing Volume tiles meanwhile");
    expect(chipText("rt", gaps(2), true, wait({ fallbackOn: true, sinceMs: 2_000 }))).toBe("Lakehouse RT: waiting on the first answer · 2 s (2 tiles), showing Volume tiles meanwhile");
    // an engine that is only slow for the rest is the strip's to say, not the chip's
    expect(chipText("dbsql", gaps(12), true, wait({ served: 4, fallbackOn: true }))).toBeNull();
    expect(chipText("dbsql", gaps(0), true, wait({ fallbackOn: true, waited: true, served: 3 }))).toBeNull();
  });

  test("when it comes up and every tile lands, it says ready; one that never waited says what it always has", () => {
    expect(chipText("dbsql", gaps(0), true, wait({ waited: true, served: 12 }))).toBe("DBSQL: ready, all tiles served");
    expect(chipText("lakebase", gaps(0), true, wait({ waited: true, served: 1 }))).toBe("Lakebase: ready, all tiles served");
    // tiles that left the view are not tiles served: with none served, the engine is not said to be ready
    expect(chipText("dbsql", gaps(0), true, wait({ waited: true, served: 0 }))).toBeNull();
    expect(chipText("dbsql", gaps(0), true, wait({ waited: false }))).toBe("DBSQL: all tiles served");
    expect(chipText("dbsql", gaps(0), false, wait({ waited: true }))).toBeNull();
  });

  test("the kind of wait is the one the words are of", () => {
    expect(waitKind("dbsql", gaps(2), wait({ state: "starting" }))).toBe("starting");
    expect(waitKind("lakebase", gaps(2), wait({ state: "idle" }))).toBe("waking");
    expect(waitKind("rt", gaps(2), wait())).toBe("first");
    expect(waitKind("rt", gaps(2), wait({ served: 1 }))).toBeNull();
    expect(waitKind("rt", gaps(2, "error"), wait({ state: "starting" }))).toBeNull();
    expect(waitKind("rt", gaps(2), null)).toBeNull();
  });
});
