import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { fmtLine, landSplit, metricLabel, shownMetrics } from "../panels/Engines";

const here = dirname(fileURLToPath(import.meta.url));
const report = (name: string) => JSON.parse(readFileSync(resolve(here, "../../../fixtures/engines", name), "utf8")) as { metric: string; value: number; unit: string; detail: string }[];

describe("the share of public and trust land on the report card", () => {
  test("the card shows it after the wells, with its percent sign and the classes that hold any of the area", () => {
    for (const file of ["screen_aoi.json", "screen_aoi_escarpment.json"]) {
      const rows = report(file);
      const shown = shownMetrics(rows);
      expect(shown.map((m) => m.metric), file).toEqual(["wells_total", "public_land_pct", "roads_km", "watersheds_hu12"]);
      const land = shown[1];
      expect(metricLabel(land.metric)).toBe("public and trust land");
      expect(fmtLine(land)).toBe(`${(Math.round(land.value * 10) / 10).toFixed(1)}%`);
      const split = landSplit(land.detail);
      expect(split, file).not.toBe("");
      expect(split).not.toMatch(/0\.0%/);
    }
  });

  test("Lease A: federal, New Mexico trust and a little Texas federal land; the classes at nothing are left out", () => {
    const land = report("screen_aoi.json").find((r) => r.metric === "public_land_pct")!;
    expect(landSplit(land.detail)).toBe("Federal 43.3% · NM State Trust 6.3% · TX federal 0.1%");
  });

  test("Lease B is Texas: no public surface, and the card says what lies under the sold surface", () => {
    const land = report("screen_aoi_escarpment.json").find((r) => r.metric === "public_land_pct")!;
    expect(fmtLine(land)).toBe("0.0%");
    expect(landSplit(land.detail)).toBe("minerals under sold surface: TX PSF 19.2%");
  });

  test("minerals under sold surface are named when there are some, and a report with no such row has the three it had", () => {
    expect(landSplit("TX PSF (GLO) 12.50%, University Lands 0.00%; minerals only (surface sold, not in this share) TX PSF 8.00%")).toBe("TX PSF (GLO) 12.5% · minerals under sold surface: TX PSF 8.0%");
    expect(shownMetrics(report("screen_aoi.json").filter((r) => r.metric !== "public_land_pct")).map((m) => m.metric).slice(0, 3)).toEqual(["wells_total", "roads_km", "watersheds_hu12"]);
    expect(landSplit("")).toBe("");
  });
});
