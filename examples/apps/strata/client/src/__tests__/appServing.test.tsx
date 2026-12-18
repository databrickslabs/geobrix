// The drawing of how the app serves the map states the code's own values: each number and name it draws is held here to the server constant it is.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { AppServing, CACHE_LINES, DRAWN, VOLUME_P50_MS } from "../diagrams/AppServing";
import { acts } from "../data";
import { diagrams } from "../registry";
import { BATCH_MAX, BATCH_WINDOW_MS } from "../../../server/tiles/batcher";
import { HEADER_READ } from "../../../server/tiles/pmtilesVolume";
import { PRIORITIES } from "../../../server/tiles/priority";
import { RANGE_CACHE_BYTES } from "../../../server/tiles/rangeCache";
import { TILE_SOURCES } from "../../../server/tiles/types";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const render = (reveal: number) => renderToStaticMarkup(createElement(AppServing, { reveal, reveals: 4 }));
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&#x27;/g, "'").replace(/\s+/g, " ");

describe("how the app serves the map", () => {
  test("is the third step of the engines act, after the serving schema, with four reveals", () => {
    const steps = acts.find((a) => a.id === "engines")!.steps;
    expect(steps.map((s) => s.id)).toEqual(["eng-one-copy", "eng-serving", "eng-app", "eng-compare", "eng-tiles", "eng-screening"]);
    expect(steps[2]).toMatchObject({ kind: "architecture", diagram: "how-the-app-serves", reveals: 4, seconds: 80 });
    expect(diagrams["how-the-app-serves"]).toBe(AppServing);
  });

  test("every number and name it draws is the server's own", () => {
    expect(DRAWN.firstReadKiB * 1024).toBe(HEADER_READ);
    expect(DRAWN.keptMiB * 2 ** 20).toBe(RANGE_CACHE_BYTES);
    expect(DRAWN.batchMs).toBe(BATCH_WINDOW_MS);
    expect(DRAWN.batchMax).toBe(BATCH_MAX);
    expect([...DRAWN.priorities]).toEqual([...PRIORITIES]);
    expect([...DRAWN.sources]).toEqual([...TILE_SOURCES]);
    // The routes as the server mounts them.
    expect(readFileSync(resolve(APP, "server/routes/tiles.ts"), "utf8")).toContain(`app.get("${DRAWN.tileRoute}"`);
    expect(readFileSync(resolve(APP, "server/routes/pmtilesRange.ts"), "utf8")).toContain('app.get("/api/pmtiles/:file"');
    expect(DRAWN.rangeRoute).toBe("/api/pmtiles/<tileset>.pmtiles");
    // The p50 is the probe's file, not a typed number.
    const t = JSON.parse(readFileSync(resolve(APP, "fixtures/queries/tile_timings.json"), "utf8")) as { timings: { source: string; p50_ms: number }[] };
    expect(VOLUME_P50_MS).toBe(t.timings.find((x) => x.source === "volume")!.p50_ms);
    expect(text(render(3))).toContain(`p50 ${VOLUME_P50_MS} ms`);
  });

  test("the resources it draws are the ones the bundle declares, Lakehouse//RT with its Public Preview badge", () => {
    const bundle = parse(readFileSync(resolve(APP, "databricks.yml"), "utf8")) as { resources: { apps: { strata: { resources: Record<string, unknown>[] } } } };
    const kinds = bundle.resources.apps.strata.resources.map((r) => Object.keys(r).find((k) => k !== "name")).sort();
    expect(kinds).toEqual(["genie_space", "postgres", "sql_warehouse", "sql_warehouse", "uc_securable"]);
    const all = text(render(3));
    for (const name of ["SQL warehouse", "Lakehouse//RT", "Public Preview", "Lakebase", "UC Volume", "Genie space"]) expect(all).toContain(name);
  });

  test("each reveal adds its part: the app, then the Volume read, then the engine route, then the batch, the priority and the cache", () => {
    const shown = [0, 1, 2, 3].map((r) => text(render(r).replace(/<g class="[^"]*\bgone\b[^"]*"[\s\S]*?<\/g>/g, "")));
    expect(shown[0]).toContain("App server");
    expect(shown[0]).not.toContain(DRAWN.rangeRoute);
    expect(shown[1]).toContain(DRAWN.rangeRoute);
    expect(shown[1]).not.toContain(DRAWN.tileRoute);
    expect(shown[2]).toContain(DRAWN.tileRoute);
    expect(shown[2]).toContain("x-strata-source: rt");
    expect(shown[2]).not.toContain("One statement per tileset");
    expect(shown[3]).toContain("One statement per tileset");
    for (const l of CACHE_LINES) expect(text(render(3))).toContain(l);
  });

  test("its drawer targets are nodes it draws", () => {
    const step = acts.flatMap((a) => a.steps).find((s) => s.id === "eng-app")!;
    const html = render(3);
    const targets = [...new Set((step.drawer ?? []).map((d) => d.target))];
    expect(targets).toEqual(["app-resources", "volume-read", "archive", "tile-route", "batcher"]);
    for (const t of targets) expect(html).toContain(`data-target="${t}"`);
    // GeoBrix's side is the archive alone: it wrote the file.
    expect((step.drawer ?? []).filter((d) => d.side === "geobrix").map((d) => d.target)).toEqual(["archive"]);
  });
});
