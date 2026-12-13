// @vitest-environment jsdom
// The legend as drawn: a layer whose archive is not there yet says "building" and has no symbols; a layer with a range says it; a click is a toggle.
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { MapLegend } from "../map/MapLegend";
import { legendEntries } from "../map/legend";

const html = (ids: string[], tilesets: Record<string, unknown>, zoom = 10, collapsed = false, hidden: string[] = []) => {
  const host = document.createElement("div");
  host.innerHTML = renderToStaticMarkup(<MapLegend entries={legendEntries(ids, { theme: "dark", zoom, tilesets, hidden })} collapsed={collapsed} onCollapse={() => undefined} onToggle={() => undefined} />);
  return host;
};

describe("the legend as drawn", () => {
  test("a layer with no archive says building, shows no symbols, and cannot be toggled", () => {
    const dom = html(["hillshade", "slope"], { slope: {} });
    const hill = dom.querySelector('.legend-chip[data-layer="hillshade"]')!;
    expect(hill.getAttribute("data-building")).toBe("1");
    expect(hill.querySelector(".lg-building")?.textContent).toBe("building");
    expect(hill.querySelectorAll(".lg-swatch-row")).toHaveLength(0);
    expect(hill.querySelector<HTMLButtonElement>(".lg-toggle")!.disabled).toBe(true);
    const slope = dom.querySelector('.legend-chip[data-layer="slope"]')!;
    expect(slope.getAttribute("data-building")).toBeNull();
    expect(slope.querySelectorAll(".lg-swatch-row").length).toBeGreaterThan(0);
  });

  test("a folded legend is one pill with the number of layers", () => {
    const dom = html(["wells", "roads"], { vector_basin: {} }, 10, true);
    expect(dom.querySelector(".lg-head")?.textContent).toContain("2");
    expect(dom.querySelector(".lg-list")).toBeNull();
    expect(dom.querySelector(".lg-head")?.getAttribute("aria-expanded")).toBe("false");
  });

  test("an entry says its range, its detail band and its note", () => {
    const dom = html(["roads", "surface"], { vector_basin: {} }, 7);
    expect(dom.querySelector('[data-layer="roads"] .lg-zoom')?.textContent).toBe("from z9");
    expect(dom.querySelector('[data-layer="surface"] .lg-lod')?.textContent).toBe("z 5–7");
    expect(dom.querySelector('[data-layer="surface"] .lg-text')?.textContent).toContain("Texas has little federal land");
  });

  test("a hidden layer is marked off, and its button says how to turn it on", () => {
    const dom = html(["wells"], { vector_basin: {} }, 10, false, ["wells"]);
    const e = dom.querySelector('[data-layer="wells"]')!;
    expect(e.getAttribute("data-hidden")).toBe("1");
    expect(e.querySelector(".lg-toggle")?.getAttribute("aria-label")).toBe("Wells: off, turn on");
    expect(e.querySelector(".lg-toggle")?.getAttribute("aria-pressed")).toBe("false");
  });
});
