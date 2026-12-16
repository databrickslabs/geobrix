// The touch rule over every committed fixture archive, vector and raster.
//
// A recorded run draws from the fixture archives, so each must hold every tile its steps touch: for each map step that draws a tileset, at both stage sizes, at each view
// (its own, its zoom_in, each lease of the switch) and every level from the archive's first to the view's and past it (the archive's `reach`), every tile the frame
// touches (edges included) with the pan and buffer of its reach (client/src/map/fixturePlan.ts, with the arithmetic of coverage.ts), and every tile a clip's camera asks
// for (`fixtures/clip_needs.json`, which the capture records). `fixtures/cut_record.json` is the record of the cut from the real archive: each tile
// kept, with its size, and each tile the rule needs that the real archive has not (a place with no features, no flight). This test recomputes the rule from
// content/acts.yaml, so a step moved or added without a re-cut fails here, and reads the fixtures, so a tile missing, short or made up fails here.
import fs from "node:fs";
import path from "node:path";
import { PMTiles, TileType } from "pmtiles";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { fixtureNeeds, REACHES, STAGES, type ArchiveInfo, type ClipNeeds } from "../../client/src/map/fixturePlan";
import type { Act } from "../../client/src/shell/types";
import { FileSource } from "../tiles/pmtilesVolume";

const APP = path.resolve(__dirname, "../..");
const FIXTURES = path.join(APP, "fixtures");

interface Cut extends ArchiveInfo {
  reach: import("../../client/src/map/fixturePlan").Reach;
  source: string;
  whole: boolean;
  /** z -> "x/y" -> the tile's size once its compression is off. */
  tiles: Record<string, Record<string, number>>;
  /** z -> "x/y" of the tiles the rule needs that the real archive has not. */
  absent: Record<string, string[]>;
  extra_layer?: string;
}
interface Record_ {
  stages: [number, number][];
  tilesets: Record<string, Cut>;
}

const record = JSON.parse(fs.readFileSync(path.join(FIXTURES, "cut_record.json"), "utf8")) as Record_;
const clipFile = path.join(FIXTURES, "clip_needs.json");
const clip = (fs.existsSync(clipFile) ? JSON.parse(fs.readFileSync(clipFile, "utf8")) : {}) as ClipNeeds;
const acts = (parse(fs.readFileSync(path.join(APP, "content/acts.yaml"), "utf8")) as { acts: Act[] }).acts;
/** Archives that are inputs of a cut, not tilesets the app serves: the layer the real vector tiles do not hold yet, which `fixtures_from_tiles.py` appends to them. */
const INPUTS = new Set(["wells_density"]);

/** An object as text with its keys in order, so two of the same make the same text. */
const canon = (o: object): string => JSON.stringify(Object.fromEntries(Object.entries(o).sort(([a], [b]) => a.localeCompare(b))));

const magic = (type: TileType, b: Uint8Array): boolean => {
  const at = (i: number) => b[i];
  if (type === TileType.Mvt) return b.length > 0 && at(0) === 0x1a; // a tile is a run of layers (field 3)
  if (type === TileType.Png) return at(0) === 0x89 && at(1) === 0x50 && at(2) === 0x4e && at(3) === 0x47;
  if (type === TileType.Webp) return String.fromCharCode(at(0), at(1), at(2), at(3)) === "RIFF" && String.fromCharCode(at(8), at(9), at(10), at(11)) === "WEBP";
  if (type === TileType.Jpeg) return at(0) === 0xff && at(1) === 0xd8;
  return b.length > 0;
};

describe("the touch rule holds over every committed fixture archive", () => {
  const files = fs.readdirSync(FIXTURES).filter((f) => f.endsWith(".pmtiles"));
  const names = files.map((f) => f.replace(/\.pmtiles$/, "")).filter((n) => !INPUTS.has(n));

  test("the record is of this rule: the stage sizes the plan uses, and for each archive one of the reaches the plan knows", () => {
    expect(record.stages).toEqual(STAGES.map((s) => [...s]));
    for (const [name, r] of Object.entries(record.tilesets)) expect(REACHES.map(canon), `${name}'s reach`).toContain(canon(r.reach));
  });

  test("every archive is in the cut record, and every tileset in the record is an archive", () => {
    expect(names.filter((n) => !record.tilesets[n]), "an archive with no cut record is a copy, or a stand-in").toEqual([]);
    expect(Object.keys(record.tilesets).filter((n) => !names.includes(n))).toEqual([]);
  });

  test("the clips' tiles name archives and levels the cut has: the capture records them (pnpm docs:media --record-needs), the cut keeps them", () => {
    const steps = new Set(acts.flatMap((a) => a.steps.map((st) => st.id)));
    for (const [step, byTileset] of Object.entries(clip)) {
      expect(steps.has(step), `clip_needs.json names no step ${step}`).toBe(true);
      for (const [tileset, byZ] of Object.entries(byTileset)) {
        const r = record.tilesets[tileset];
        expect(r, `${step}: no archive ${tileset}`).toBeTruthy();
        for (const [z, xys] of Object.entries(byZ)) {
          expect(Number(z) >= r.minzoom && Number(z) <= r.maxzoom, `${step} ${tileset}: level ${z} is outside the archive's z${r.minzoom}-${r.maxzoom}`).toBe(true);
          expect(xys.length, `${step} ${tileset} z${z}`).toBeGreaterThan(0);
        }
      }
    }
  });

  test("the rule is met by the record: each tile a step touches is kept or recorded as absent from the real archive", () => {
    const needs = fixtureNeeds(acts, record.tilesets, clip);
    expect(needs.length).toBeGreaterThan(100);
    const bad: string[] = [];
    for (const n of needs) {
      const r = record.tilesets[n.tileset];
      for (const t of n.tiles) {
        const [z, x, y] = t.split("/");
        const has = r.tiles[z]?.[`${x}/${y}`] !== undefined;
        const lacks = r.absent[z]?.includes(`${x}/${y}`);
        if (!has && !lacks) bad.push(`${n.tileset} ${t} (${n.step}, ${n.of}, ${n.stage}) is neither kept nor recorded absent: cut again`);
        if (has && lacks) bad.push(`${n.tileset} ${t} is both kept and absent`);
      }
    }
    expect([...new Set(bad)].slice(0, 12)).toEqual([]);
  });

  for (const name of names) {
    test(`${name}: the archive holds exactly the tiles of the record, each real, and not the ones the real archive lacks`, async () => {
      const r = record.tilesets[name];
      expect(r, name).toBeTruthy();
      const archive = new PMTiles(new FileSource(path.join(FIXTURES, `${name}.pmtiles`)));
      const header = await archive.getHeader();
      const kept = Object.entries(r.tiles).flatMap(([z, v]) => Object.entries(v).map(([xy, size]) => [Number(z), xy, size] as const));
      expect(header.numAddressedTiles, `${name} holds tiles the record does not list`).toBe(kept.length);
      const bad: string[] = [];
      for (const [z, xy, size] of kept) {
        const [x, y] = xy.split("/").map(Number);
        const tile = await archive.getZxy(z, x, y);
        if (!tile) bad.push(`${z}/${xy} is in the record and not in the archive`);
        else if (tile.data.byteLength !== size) bad.push(`${z}/${xy} is ${tile.data.byteLength} bytes, the record says ${size}`);
        else if (!magic(header.tileType, new Uint8Array(tile.data))) bad.push(`${z}/${xy} is not a ${TileType[header.tileType]} tile`);
      }
      expect(bad.slice(0, 8)).toEqual([]);
      for (const [z, list] of Object.entries(r.absent)) for (const xy of list.slice(0, 20)) expect(await archive.getZxy(Number(z), ...(xy.split("/").map(Number) as [number, number])), `${z}/${xy}: a tile the real archive lacks is not made up`).toBeUndefined();
    });
  }
});
