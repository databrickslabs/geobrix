import { describe, expect, test } from "vitest";
import { LIVE_READ_S, screenRunState } from "../panels/screenState";

describe("what the screening card shows while the report runs", () => {
  test("a preset area is read from a table: no live-read message", () => {
    for (const name of ["hero", "escarpment"] as const) {
      const s = screenRunState(name, 1);
      expect(s.live).toBe(false);
      expect(s.message).not.toMatch(/live/);
    }
  });

  test("a drawn area says it is reading the rasters live, with the time it takes", () => {
    const s = screenRunState(null, 0);
    expect(s.live).toBe(true);
    expect(s.message).toBe("Reading the rasters live for a drawn area: about 15 s. 0 s so far.");
    expect(s.button).toBe("Reading the rasters live… 0 s");
    expect(LIVE_READ_S).toBe(15);
  });

  test("it counts up, whole seconds", () => {
    expect(screenRunState(null, 7.9).message).toContain("7 s so far");
    expect(screenRunState(null, -2).button).toBe("Reading the rasters live… 0 s");
  });

  test("past the warm time it says it is still reading, and that a first run takes up to a minute", () => {
    const s = screenRunState(null, 31.2);
    expect(s.message).toBe("Still reading the rasters live: 31 s so far. A first run can take up to a minute.");
    expect(s.live).toBe(true);
  });
});
