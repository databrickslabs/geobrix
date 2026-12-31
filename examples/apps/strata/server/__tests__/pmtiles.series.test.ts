import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import { afterEach, describe, expect, test } from "vitest";
import { registerPmtilesRange } from "../routes/pmtilesRange";
import { readTileTargets, tileTargets } from "../tiles/catalog";
import { PmtilesVolume, stepPath } from "../tiles/pmtilesVolume";

const servers: { close(): void }[] = [];
afterEach(() => servers.splice(0).forEach((s) => s.close()));

const CATALOG = path.resolve(__dirname, "../../config/tile_catalog.json");

/** A tiles folder with one series, `naip_lease_a`: a root and two step archives of 16 bytes each (byte i of the 2012 step is i, of the 2014 step 100 + i). */
function setup() {
  const dir = mkdtempSync(path.join(tmpdir(), "series-"));
  mkdirSync(path.join(dir, "naip_lease_a"));
  const root = { tilejson: "3.0.0", pmtiles: "{time}.pmtiles", time: { values: ["2012-01-01", "2014-01-01"], tokens: ["2012", "2014"], default: "2014", period: "P2Y", unit: "year", zone: "local" } };
  writeFileSync(path.join(dir, "naip_lease_a", "series.json"), JSON.stringify(root));
  writeFileSync(path.join(dir, "naip_lease_a", "2012.pmtiles"), Buffer.from(Array.from({ length: 16 }, (_v, i) => i)));
  writeFileSync(path.join(dir, "naip_lease_a", "2014.pmtiles"), Buffer.from(Array.from({ length: 16 }, (_v, i) => 100 + i)));
  const targets = readTileTargets(CATALOG)!;
  const volume = PmtilesVolume.fromDir(dir, (t) => stepPath(targets.get(t), t));
  const app = express();
  registerPmtilesRange(app, volume);
  const server = app.listen(0);
  servers.push(server);
  return { dir, root, volume, base: `http://localhost:${(server.address() as AddressInfo).port}` };
}

describe("a tile series on the Volume", () => {
  test("the path of a tileset: a step of a series is the series folder and its token, any other tileset its own archive", () => {
    const targets = readTileTargets(CATALOG)!;
    expect(stepPath(targets.get("naip_lease_a_2018"), "naip_lease_a_2018")).toBe("naip_lease_a/2018.pmtiles");
    expect(stepPath(targets.get("slope"), "slope")).toBe("slope.pmtiles");
    expect(stepPath(undefined, "not_in_the_catalog")).toBe("not_in_the_catalog.pmtiles");
  });

  test("the case table the Python rule also reads gives the same archive path", () => {
    const cases = JSON.parse(readFileSync(path.resolve(__dirname, "../../config/tile_path_cases.json"), "utf8")) as { catalog: Record<string, unknown>; cases: { name: string; rel: string }[] };
    const targets = tileTargets({ tilesets: cases.catalog });
    expect(cases.cases.length).toBeGreaterThanOrEqual(6);
    for (const c of cases.cases) expect(stepPath(targets.get(c.name), c.name), c.name).toBe(c.rel);
  });

  test("a step's tileset reads its archive from the series folder", async () => {
    const { base } = setup();
    const res = await fetch(`${base}/api/pmtiles/naip_lease_a_2014.pmtiles`, { headers: { Range: "bytes=2-4" } });
    expect(res.status).toBe(206);
    expect([...new Uint8Array(await res.arrayBuffer())]).toEqual([102, 103, 104]);
  });

  test("the root is served as it is, as JSON", async () => {
    const { base, root } = setup();
    const res = await fetch(`${base}/api/pmtiles/naip_lease_a/series.json`);
    expect(res.status).toBe(200);
    expect(res.headers.get("content-type")).toMatch(/application\/json/);
    expect(await res.json()).toEqual(root);
  });

  test("a step archive is served by the series and its token, with range requests", async () => {
    const { base } = setup();
    const res = await fetch(`${base}/api/pmtiles/naip_lease_a/2012.pmtiles`, { headers: { Range: "bytes=0-3" } });
    expect(res.status).toBe(206);
    expect(res.headers.get("content-range")).toBe("bytes 0-3/16");
    expect([...new Uint8Array(await res.arrayBuffer())]).toEqual([0, 1, 2, 3]);
    expect((await fetch(`${base}/api/pmtiles/naip_lease_a/2012.pmtiles`)).status).toBe(416);
  });

  test("a step is one kept source, whether it is asked for by its flight's name or by its series and token", async () => {
    const { volume, base } = setup();
    expect(volume.source("naip_lease_a_2012")).toBe(volume.seriesFile("naip_lease_a", "2012.pmtiles"));
    // the same range by both routes is read from the archive once
    await fetch(`${base}/api/pmtiles/naip_lease_a_2012.pmtiles`, { headers: { Range: "bytes=0-3" } });
    const reads = () => volume.source("naip_lease_a_2012")!["reads" as never] as number;
    const before = reads();
    const res = await fetch(`${base}/api/pmtiles/naip_lease_a/2012.pmtiles`, { headers: { Range: "bytes=0-3" } });
    expect([...new Uint8Array(await res.arrayBuffer())]).toEqual([0, 1, 2, 3]);
    expect(reads()).toBe(before);
    // an archive that is no step of a series keeps its own source
    expect(volume.source("slope")).toBe(volume.source("slope"));
  });

  test("only the series the catalog names are served, and no more than a bounded number of files are kept", () => {
    const { volume } = setup();
    volume.allowSeries(["naip_lease_a"]);
    expect(volume.seriesFile("naip_lease_a", "2012.pmtiles")).not.toBeNull();
    expect(volume.seriesFile("other_series", "2012.pmtiles")).toBeNull();
    expect(volume.seriesFile("naip_lease_a", "series.json")).toBe(volume.seriesFile("naip_lease_a", "series.json")); // kept, not made again
    const open = PmtilesVolume.fromDir(mkdtempSync(path.join(tmpdir(), "series-")));
    const made = Array.from({ length: 200 }, (_v, i) => open.seriesFile(`s${i}`, "series.json")).filter(Boolean);
    expect(made.length).toBe(PmtilesVolume.MAX_SERIES_FILES);
  });

  test("a series or step that is not there is a 404, and a path that is not a plain name is refused", async () => {
    const { base } = setup();
    expect((await fetch(`${base}/api/pmtiles/nothing/series.json`)).status).toBe(404);
    expect((await fetch(`${base}/api/pmtiles/naip_lease_a/2030.pmtiles`, { headers: { Range: "bytes=0-3" } })).status).toBe(404);
    for (const bad of ["..%2Fsecret/series.json", "NAIP/series.json", "naip_lease_a/20x4.pmtiles", "naip_lease_a/..%2F2012.pmtiles", "naip_lease_a/other.json"]) {
      const res = await fetch(`${base}/api/pmtiles/${bad}`, { headers: { Range: "bytes=0-3" } });
      expect([400, 404], bad).toContain(res.status);
      expect(res.status === 206 || res.status === 200, bad).toBe(false);
    }
  });
});
