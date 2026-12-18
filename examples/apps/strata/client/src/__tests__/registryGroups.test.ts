import { readFileSync } from "node:fs";
import path from "node:path";
import { expect, test } from "vitest";
import { groupByTable } from "../panels/registryGroups";

const fixture = JSON.parse(readFileSync(path.resolve(__dirname, "../../../fixtures/queries/registry.json"), "utf8")) as Record<string, unknown>[];

test("the sources of one table are grouped under it, with the table's rows, biggest polygon and repairs", () => {
  const groups = groupByTable(fixture);
  const byTable = Object.fromEntries(groups.map((g) => [g.table, g]));
  expect(groups.map((g) => g.table)).toEqual(["silver_federal_land", "silver_watersheds", "silver_public_land", "silver_roads", "silver_pipelines", "wells"]);
  expect(byTable.wells.sources.map((s) => s.layer)).toEqual(["wells_tx", "wells_nm"]);
  expect(byTable.wells.rows).toBe(70_336 + 142_721);
  expect(byTable.wells.formats).toEqual(["GeoJSON", "Shapefile"]);
  expect(byTable.silver_public_land.sources.map((s) => s.layer).sort()).toEqual(["nm_trust", "padus_tx", "tx_psf", "tx_psf_minerals", "ul_sections"]);
  expect(byTable.silver_public_land.rows).toBe(5 + 320 + 4_861 + 240 + 410);
  expect(byTable.silver_public_land.verticesMax).toBe(1_848);
  expect(byTable.silver_public_land.invalid).toBe(3);
  expect(byTable.silver_public_land.formats).toEqual(["GeoJSON", "Shapefile"]);
  expect(byTable.silver_federal_land.verticesMax).toBe(229_791);
});

test("every source of the registry lands in exactly one group, and the group totals add up to the registry", () => {
  const groups = groupByTable(fixture);
  expect(groups.flatMap((g) => g.sources)).toHaveLength(fixture.length);
  expect(new Set(groups.flatMap((g) => g.sources.map((s) => s.asset_id))).size).toBe(fixture.length);
  expect(groups.reduce((a, g) => a + g.rows, 0)).toBe(fixture.reduce((a, r) => a + Number(r.rows), 0));
  expect(groups.reduce((a, g) => a + g.invalid, 0)).toBe(fixture.reduce((a, r) => a + Number(r.invalid_rows), 0));
});

test("sources of a table that are apart in the answer are still one group, in the order they come", () => {
  const rows = [
    { layer: "a", table_name: "t1", format: "GeoJSON", rows: 1, vertices_max: 5, invalid_rows: 0 },
    { layer: "b", table_name: "t2", format: "Shapefile", rows: 2, vertices_max: 6, invalid_rows: 1 },
    { layer: "c", table_name: "t1", format: "GeoJSON", rows: 3, vertices_max: 9, invalid_rows: 2 },
  ];
  const [t1, t2] = groupByTable(rows);
  expect([t1.table, t2.table]).toEqual(["t1", "t2"]);
  expect(t1.sources.map((s) => s.layer)).toEqual(["a", "c"]);
  expect([t1.rows, t1.verticesMax, t1.invalid, t1.formats]).toEqual([4, 9, 2, ["GeoJSON"]]);
});

test("an answer with no table_name column (recorded before it existed) groups each source under its layer", () => {
  const groups = groupByTable([{ layer: "tx_psf", format: "GeoJSON", rows: 240, vertices_max: 46, invalid_rows: 0 }]);
  expect(groups.map((g) => g.table)).toEqual(["tx_psf"]);
});
