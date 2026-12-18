// The Strata docs pages state no number, label or function by hand: they read docs/src/components/strata/strata-facts.json, which
// scripts/docs_facts.ts writes from what the app itself reads. These tests tie that file to its sources.
import { readFileSync } from "node:fs";
import { describe, expect, test } from "vitest";
import { buildDocsFacts, DOCS_NAME, readInputs } from "../../../scripts/docs_facts";
import { CLIPS, DIAGRAMS, FACTS_FILE } from "../../../scripts/docs_media.mjs";
import { slug } from "../../../scripts/slug.mjs";
import { TILE_SOURCES } from "../../../server/tiles/types";
import { fmtBytes, fmtCount } from "../scale/model";

const inputs = readInputs();
const facts = buildDocsFacts(inputs);
const n = (v: unknown) => Number(v).toLocaleString("en-US");

describe("the facts of the Strata docs pages", () => {
  test("the committed file is what the sources say today (run pnpm docs:facts after a change)", () => {
    expect(JSON.parse(readFileSync(FACTS_FILE, "utf8"))).toEqual(facts);
  });

  test("one topic per topic of the talk and one step per step, each with the link form of its label", () => {
    expect(facts.topics.map((t) => t.title)).toEqual(inputs.acts.map((a) => a.title));
    expect(facts.topics.map((t) => t.slug)).toEqual(inputs.acts.map((a) => a.id));
    expect(facts.topics.flatMap((t) => t.steps.map((s) => s.id))).toEqual(inputs.acts.flatMap((a) => a.steps.map((s) => s.id)));
    for (const t of facts.topics) for (const s of t.steps) {
      expect(s.slug).toBe(slug(s.label));
      expect(s.image).toBe(`/img/strata/${t.slug}/${s.slug}.webp`);
      expect(s.alt).toContain(s.label);
    }
    expect(facts.talk.topics).toBe(inputs.acts.length);
    expect(facts.talk.steps).toBe(inputs.acts.flatMap((a) => a.steps).length);
  });

  test("each engine's p50 and p95 are the tile probe's, and every source the probe measured is shown", () => {
    const measured = inputs.timings.timings.filter((t) => t.tileset === "vector_basin");
    expect(facts.engines.map((e) => e.source).sort()).toEqual(measured.map((t) => t.source).sort());
    for (const t of measured) {
      const e = facts.engines.find((x) => x.source === t.source)!;
      expect(e.p50).toBe(`${n(t.p50_ms)} ms`);
      expect(e.p95).toBe(`${n(t.p95_ms)} ms`);
      expect(e.tiles).toBe(t.tiles);
    }
  });

  test("Lakebase is shown with the probe's own time, and an engine measured later is shown too", () => {
    const row = inputs.timings.timings.find((t) => t.source === "lakebase" && t.tileset === "vector_basin")!;
    expect(facts.engines.find((e) => e.source === "lakebase")).toMatchObject({ name: "Lakebase", p50: `${n(row.p50_ms)} ms`, p95: `${n(row.p95_ms)} ms` });
    const later = { source: "lakebase", tileset: "vector_basin", zoom: 12, tiles: 30, p50_ms: 1234, p95_ms: 2345, measured_at: "2026-12-16T10:00:00Z" };
    const more = { ...inputs, timings: { ...inputs.timings, timings: [...inputs.timings.timings.filter((t) => t.source !== "lakebase"), later] } };
    expect(buildDocsFacts(more).engines.find((e) => e.source === "lakebase")).toMatchObject({ name: "Lakebase", p50: "1,234 ms", p95: "2,345 ms" });
  });

  test("Lakehouse//RT is marked Public Preview, and every tile source has a docs name", () => {
    expect(facts.engines.find((e) => e.source === "rt")?.preview).toBe("Public Preview");
    expect(Object.keys(DOCS_NAME).sort()).toEqual([...TILE_SOURCES].sort());
  });

  test("the data in play is the all row of scale_summary, and the telemetry rows are telemetry_raw's", () => {
    const all = inputs.summary.find((r) => r.act === "all" && r.asset_class === "all")!;
    expect(facts.totals).toMatchObject({ size: fmtBytes(Number(all.bytes)), rows: `${fmtCount(Number(all.rows))} rows`, files: `${fmtCount(Number(all.files))} files` });
    expect(facts.dataInPlay.map((r) => r.assetClass).sort()).toEqual(inputs.summary.filter((r) => r.act === "all" && r.asset_class !== "all").map((r) => String(r.asset_class)).sort());
    const raw = inputs.stats.find((r) => r.object === "telemetry_raw")!;
    expect(facts.telemetry.rows).toBe(fmtCount(Number(raw.rows)));
  });

  test("the calls of a topic are what its steps name and its drawers' code calls, linked as the drawer links them", () => {
    const raster = facts.topics.find((t) => t.slug === "raster")!;
    expect(raster.calls.find((c) => c.name === "gbx_rst_slope")).toEqual({ name: "gbx_rst_slope", side: "geobrix", to: "/docs/api/raster-functions#rst_slope" });
    for (const t of facts.topics) {
      expect(new Set(t.calls.map((c) => c.name)).size).toBe(t.calls.length);
      for (const c of t.calls) {
        if (c.side === "geobrix") expect("to" in c && c.to).toMatch(/^\/docs\/api\/[\w-]+#[\w-]+$/);
        else expect("href" in c && c.href).toMatch(/^https:\/\//);
      }
    }
    expect(facts.topics.find((t) => t.slug === "telemetry")!.calls.map((c) => c.name)).toContain("variant_get");
  });

  test("the breadth of the Agent is counted from the manifest and the Genie space's lists, not typed", () => {
    expect(facts.breadth).toEqual({ ucFunctions: inputs.breadth.uc_functions, ucRaster: inputs.breadth.uc_raster, genieFunctions: inputs.breadth.strata_functions, genieGeobrix: inputs.breadth.gbx_attached });
    expect(facts.breadth.ucRaster).toBeGreaterThan(0);
    expect(facts.breadth.ucFunctions).toBeGreaterThanOrEqual(facts.breadth.ucRaster);
  });

  test("every clip, diagram and the hero name a step of the talk, and the clips carry their posters", () => {
    for (const c of facts.clips) {
      const t = facts.topics.find((x) => x.slug === c.topic)!;
      const s = t.steps.find((x) => x.label === c.label)!;
      // A clip's poster is its step's screenshot, or a picture of its own when CLIPS asks for one.
      expect(c.poster).toBe(CLIPS.find((x) => x.id === c.id)!.poster ? `/img/strata/posters/${c.id}.webp` : s.image);
      expect(c.src).toBe(`/media/strata/${c.id}.webm`);
    }
    expect(facts.clips.map((c) => c.id)).toEqual(["basin-to-pad", "complex-polygon", "3d-terrain", "change", "methane", "replay", "engine-compare", "overview-build", "agent-answer", "screening"]);
    expect(facts.diagrams.map((d) => d.name)).toEqual(["overview", "pipeline", "agent-wiring"]);
    expect(facts.hero.image).toBe("/img/strata/hero.webp");
    for (const d of facts.diagrams) {
      const step = facts.topics.flatMap((t) => t.steps).find((x) => x.id === DIAGRAMS.find((y) => y.name === d.name)!.step)!;
      expect(d.alt, `${d.name}: the alt text says what the diagram shows, not the step title`).not.toBe(step.title);
      expect(d.alt.split(/\s+/).length, d.name).toBeGreaterThanOrEqual(8);
    }
    for (const text of [...facts.clips.map((c) => c.alt), ...facts.diagrams.map((d) => d.alt)]) if (text.includes("Lakehouse//RT")) expect(text).toContain("Public Preview");
  });
});
