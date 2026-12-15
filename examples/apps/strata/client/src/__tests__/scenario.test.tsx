// The scenario step: one line for each act in the running order, each a link to its act; the data in play is the scale table's all row, read and not typed.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { acts, explainers } from "../data";
import { Scenario } from "../panels/Scenario";
import { ScaleCtx } from "../scale/context";
import { buildScale, EMPTY_SCALE, fmtCount, fmtTotals } from "../scale/model";

const here = dirname(fileURLToPath(import.meta.url));
const fx = (name: string): Record<string, unknown>[] => JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries", `${name}.json`), "utf8"));
const model = buildScale(fx("scale_stats"), fx("scale_summary"), fx("bigger_runs"), fx("scale_cost"));
const html = (m = model) => renderToStaticMarkup(createElement(ScaleCtx.Provider, { value: m }, createElement(Scenario)));
const sc = explainers["architecture-scenario"].scenario!;

describe("the scenario step", () => {
  test("it is the first step of the first act, a critical panel of about 45 s", () => {
    const step = acts[0].steps[0];
    expect(step.id).toBe("architecture-scenario");
    expect(step.kind).toBe("panel");
    expect(step.skim).toBeUndefined();
    expect(step.seconds).toBeGreaterThanOrEqual(40);
    expect(step.seconds).toBeLessThanOrEqual(45);
  });

  test("a line for each act, in the running order, each linking to its act and tagged with a side", () => {
    expect(sc.shows.map((s) => s.act)).toEqual(acts.map((a) => a.id));
    const out = html();
    for (const s of sc.shows) {
      expect(out).toContain(`href="#${s.act}/0"`);
      expect(out).toContain(s.text);
      expect(s.sides.length).toBeGreaterThan(0);
    }
    expect(out).toContain("Databricks");
    expect(out).toContain("GeoBrix");
  });

  test("the words are a showcase: no customer, persona or single question, one line on other businesses", () => {
    const all = [sc.example, sc.areas, sc.pattern, ...sc.shows.map((s) => s.text)].join(" ");
    expect(all).not.toMatch(/operator|where can we|next pad/i);
    expect(sc.pattern.split(/[.?!]/).filter(Boolean)).toHaveLength(1);
    expect(sc.areas).toMatch(/Lease A/);
    expect(sc.areas).toMatch(/Lease B/);
  });

  test("the data in play is the scale summary's all row: size, rows, tiles and pixels", () => {
    const row = fx("scale_summary").find((r) => r.act === "all" && r.asset_class === "all")!;
    const t = fmtTotals({ bytes: Number(row.bytes), rows: Number(row.rows), files: Number(row.files) });
    const out = html();
    expect(out).toContain(`<b class="scn-fig" data-total="size">${t.size}</b>`);
    expect(out).toContain(t.rows);
    expect(out).toContain(`${fmtCount(Number(row.tiles))} tiles`);
    expect(out).toContain(`${fmtCount(Number(row.pixels))} px`);
    // A table with other numbers gives another line; with none, it says nothing is measured.
    const bumped = buildScale(fx("scale_stats"), fx("scale_summary").map((r) => (r.act === "all" && r.asset_class === "all" ? { ...r, tiles: 1_234_567 } : r)), [], []);
    expect(html(bumped)).toContain("1.2 M tiles");
    expect(html(EMPTY_SCALE)).toContain("size not measured");
  });
});
