import { describe, expect, test } from "vitest";
import { METRICS, ordered, show } from "../panels/AoiStats";

describe("the AOI statistics panel", () => {
  test("leads with acres over 10% slope and disturbed acres, then the mean slope", () => {
    expect(METRICS.map((m) => m.label)).toEqual(["Acres over 10% slope", "Disturbed acres", "Mean slope"]);
  });

  test("shows the rows in that order, with any other metric after them", () => {
    const rows = [{ metric: "x_other" }, { metric: "mean_slope_pct" }, { metric: "disturbed_acres" }, { metric: "slope_gt_10pct_acres" }];
    expect(ordered(rows).map((r) => r.metric)).toEqual(["slope_gt_10pct_acres", "disturbed_acres", "mean_slope_pct", "x_other"]);
  });

  test("acres and percent carry their units", () => {
    expect(show(853.34, "acre")).toBe("853.3 acres");
    expect(show(6.54, "pct")).toBe("6.5%");
    expect(show(6.54, "%")).toBe("6.5%");
  });
});
