// @vitest-environment jsdom
// The registry box of the formats drawing is the registry's own rows: layer, format, CRS and row count come from fixtures/queries/registry.json.
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { Registry } from "../diagrams/Registry";
import { ASSETS, SHOWN, compact, logBar, shownAssets } from "../diagrams/registryRows";

const fixture = JSON.parse(readFileSync(path.resolve(__dirname, "../../../fixtures/queries/registry.json"), "utf8")) as { layer: string; format: string; source_crs: string; rows: number }[];

function draw(reveal: number): HTMLElement {
  const host = document.createElement("div");
  host.innerHTML = renderToStaticMarkup(createElement(Registry, { reveal, reveals: 3 }));
  return host;
}

describe("registry box of the formats drawing", () => {
  test("every shown layer is a layer of the registry, with its format, CRS and rows", () => {
    expect(ASSETS).toHaveLength(fixture.length);
    for (const a of shownAssets()) {
      const f = fixture.find((x) => x.layer === a.layer)!;
      expect(f, a.layer).toBeDefined();
      expect([a.format, a.source_crs, a.rows]).toEqual([f.format, f.source_crs, f.rows]);
    }
    expect(SHOWN.map((s) => s.layer)).toEqual(["watersheds", "federal_land", "wells_nm", "wells_tx", "pipelines", "roads"]);
  });

  test("a layer the registry lacks is an error, not a blank row", () => {
    expect(() => shownAssets(fixture.filter((x) => x.layer !== "roads"))).toThrow(/roads/);
  });

  test("the bars are a log scale of the row count, the biggest layer the longest", () => {
    expect(logBar(142_721, 142_721, 78)).toBeCloseTo(78);
    expect(logBar(1, 142_721, 78)).toBe(0);
    expect(logBar(1_000, 100_000, 100)).toBeCloseTo(60);
    const bars = shownAssets().map((a) => logBar(a.rows, Math.max(...shownAssets().map((x) => x.rows)), 78));
    expect(Math.max(...bars)).toBeCloseTo(78);
    expect(Math.min(...bars)).toBeGreaterThan(20);
  });

  test("a row count is at most four characters", () => {
    expect([65, 994, 1_069, 70_336, 127_590, 142_721].map(compact)).toEqual(["65", "994", "1.1k", "70k", "128k", "143k"]);
  });

  test("the drawing writes the shown layers, their formats and counts, and says it is a subset on a log scale", () => {
    const words = [...draw(2).querySelectorAll("text")].map((t) => (t.textContent ?? "").trim());
    for (const a of shownAssets()) {
      expect(words, a.layer).toContain(a.layer);
      expect(words).toContain(compact(a.rows));
    }
    expect(words).not.toContain("surface");
    expect(words).toContain("rows · log");
    expect(words).toContain(`${SHOWN.length} of ${fixture.length} assets shown · bar = rows, log scale`);
    expect(draw(2).querySelector("desc")!.textContent).toContain(`${SHOWN.length} of its ${fixture.length} assets`);
  });

  test("the file list on the left reads each layer's format and CRS from the registry", () => {
    const words = [...draw(2).querySelectorAll("text")].map((t) => (t.textContent ?? "").trim());
    for (const a of shownAssets()) expect(words).toContain(a.source_crs);
    expect(words).toContain("OGC:CRS84");
  });
});
