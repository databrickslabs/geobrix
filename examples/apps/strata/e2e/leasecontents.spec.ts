// What a lease holds is drawn whenever that lease is the one a step is about: its wells, its pipelines and its new pads. A step decides the emphasis, never whether
// they are there. Every step about a lease is walked with each lease (the steps that offer the switch with its two buttons; the others are about one lease each), and the
// map must hold the three layers and have drawn the lease's wells, inside the lease and only there.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { parse } from "yaml";
import { aoiFacts, hashOf, openApp, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
interface Step {
  id: string;
  kind: string;
  lease?: "hero" | "escarpment";
  aoi_switch?: boolean;
  layers?: string[];
  view?: { zoom: number; pitch?: number };
}
const acts = (parse(readFileSync(path.resolve(here, "../content/acts.yaml"), "utf8")) as { acts: { steps: Step[] }[] }).acts;
const STEPS = acts.flatMap((a) => a.steps).filter((s) => (s.lease || s.aoi_switch) && s.layers && s.kind !== "architecture");
const CONTENTS = ["lease_wells", "pipelines", "change"];

for (const s of STEPS) {
  const leases: ("hero" | "escarpment")[] = s.aoi_switch ? ["hero", "escarpment"] : [s.lease!];
  for (const lease of leases) {
    test(`${s.id}, ${lease === "hero" ? "Lease A" : "Lease B"}: its wells, pipelines and new pads are drawn`, async ({ page }) => {
      test.setTimeout(120_000);
      const w = watch(page);
      await openApp(page, { hash: hashOf(s.id), query: "e2e=1" });
      await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
      if (s.aoi_switch) await page.locator(`.aoi-opt[data-aoi="${lease}"]`).first().click();
      // the new pads are drawn from zoom 12, square on; from far out or in 3D a lease shows its wells and pipelines only
      const far = !!s.view && (s.view.zoom < 12 || !!s.view.pitch);
      for (const id of far ? CONTENTS.filter((c) => c !== "change") : CONTENTS) await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", new RegExp(`(^|,)${id}(,|$)`));
      await page.waitForFunction(() => (window as unknown as { __strataMap: { loaded(): boolean; areTilesLoaded(): boolean } }).__strataMap.loaded());
      const styled = await page.locator(".map-surface").getAttribute("data-style-layers");
      for (const id of far ? ["strata-lease_wells"] : ["strata-lease_wells", "strata-change"]) expect(styled, `${s.id}: ${id}`).toContain(id);
      expect(styled).toMatch(/strata-pipelines/);
      // The lease's wells: drawn, and every one of them inside the lease (the filter is the lease, not the basin). A pitched map over terrain does not answer a query of what
      // it rendered, so there the wells the tiles hold inside the lease's filter are counted instead; the layer is shown and its filter is the lease's.
      const facts = aoiFacts(lease);
      const count = () =>
        page.evaluate(() => {
          const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
          const feats = (m.getPitch() > 5 ? m.querySourceFeatures("vector_basin", { sourceLayer: "wells", filter: m.getFilter("strata-lease_wells") }) : m.queryRenderedFeatures(undefined, { layers: ["strata-lease_wells"] })) as { geometry: { coordinates: [number, number] } }[];
          return { n: feats.length, shown: m.getLayoutProperty("strata-lease_wells", "visibility") !== "none", coords: feats.map((f) => f.geometry.coordinates) };
        });
      await expect.poll(async () => (await count()).n, { timeout: 30_000, message: `${s.id}: the wells of ${lease} are on the map` }).toBeGreaterThan(0);
      const got = await count();
      expect(got.shown).toBe(true);
      // a lease is a few kilometres across: a well more than 0.2 degrees from its centre is not the lease's
      const outside = got.coords.filter(([lng, lat]) => Math.abs(lng - facts.centre[0]) > 0.2 || Math.abs(lat - facts.centre[1]) > 0.2).length;
      expect(outside, `${s.id}: wells of ${lease} outside the lease`).toBe(0);
      expect(w.errors).toEqual([]);
    });
  }
}
