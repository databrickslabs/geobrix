// @vitest-environment jsdom
// "This map area": the polygon the Genie Agent is asked about, the note that carries it, and when an answer was asked for another map area.
import { describe, expect, test } from "vitest";
import { askedElsewhere, boundsWkt, dockStrip, mapAreaNote, NOTE_WORDS, overlapShare } from "../agent/mapArea";
import type { Bounds } from "../map/answerPlaces";

const words = (s: string) => s.trim().split(/\s+/).length;
const LEASE: Bounds = [-103.9010123, 31.9914456, -103.7789876, 32.0285544];

describe("the polygon", () => {
  test("is the box as a counter-clockwise WGS 84 ring in WKT, each number rounded to 4 decimals", () => {
    expect(boundsWkt(LEASE)).toBe("POLYGON((-103.9010 31.9914, -103.7790 31.9914, -103.7790 32.0286, -103.9010 32.0286, -103.9010 31.9914))");
  });
});

describe("the note", () => {
  const layers = ["relief_basin", "leases", "wells_dim", "pipelines", "answer"];
  const note = mapAreaNote({ bounds: LEASE, layers });

  test("names the area, the way to ask for it and the layers by their legend titles, and not the answer's own layer", () => {
    expect(note).toContain("Answer for this map area only: POLYGON((-103.9010 31.9914,");
    expect(note).toContain("WGS 84 lon/lat");
    expect(note).toContain("ST_Intersects");
    expect(note).toContain("ST_GeomFromText");
    expect(note).toContain("4326");
    expect(note).toContain("The map shows: Shaded relief of the basin, The two leases, Wells of the basin, Pipelines.");
    expect(note).not.toContain("Genie Agent answer");
  });

  test("is about 60 words or fewer, and the polygon is written once", () => {
    expect(words(note)).toBeLessThanOrEqual(NOTE_WORDS);
    expect(note.match(/POLYGON/g)).toHaveLength(1);
  });

  test("keeps to the budget with many layers: the titles that do not fit are counted, not listed", () => {
    const many = ["relief_basin", "leases", "wells_dim", "pipelines", "counties", "cir_2012", "cir_2024", "ndvi_2012", "ndvi_2024", "lrm", "watersheds", "surface", "roads"];
    const long = mapAreaNote({ bounds: LEASE, layers: many });
    expect(words(long)).toBeLessThanOrEqual(NOTE_WORDS);
    expect(long).toMatch(/and \d+ more\.$/);
  });

  test("with no layer named it says no more than the area", () => {
    const bare = mapAreaNote({ bounds: LEASE, layers: ["answer"] });
    expect(bare).not.toContain("The map shows");
  });
});

describe("the share of the view the asked box still covers", () => {
  const asked: Bounds = [-104, 31, -103, 32];
  test("is 1 for the same view and for a view inside the box (zooming in)", () => {
    expect(overlapShare(asked, asked)).toBe(1);
    expect(overlapShare(asked, [-103.8, 31.2, -103.2, 31.8])).toBe(1);
  });
  test("is 0 for a view apart, and a half for a view moved half its width", () => {
    expect(overlapShare(asked, [-102, 31, -101, 32])).toBe(0);
    expect(overlapShare(asked, [-103.5, 31, -102.5, 32])).toBeCloseTo(0.5, 6);
  });
  test("is a quarter after zooming out to twice the width and height", () => {
    expect(overlapShare(asked, [-104.5, 30.5, -102.5, 32.5])).toBeCloseTo(0.25, 6);
  });
});

describe("asked for an earlier map area", () => {
  const asked: Bounds = [-104, 31, -103, 32];
  const on = { stepId: "agent-genie", bounds: asked, here: true as const };
  test("not while the view stays over the box, or moves less than half away", () => {
    expect(askedElsewhere(on, "agent-genie", asked)).toBe(false);
    expect(askedElsewhere(on, "agent-genie", [-103.6, 31, -102.6, 32])).toBe(false);
  });
  test("when the overlap falls below 50%", () => {
    expect(askedElsewhere(on, "agent-genie", [-103.4, 31, -102.4, 32])).toBe(true);
    expect(askedElsewhere(on, "agent-genie", [-103.5, 31, -102.5, 32])).toBe(false);
  });
  test("when the step changes, wherever the view is", () => {
    expect(askedElsewhere(on, "reg-zoom", asked)).toBe(true);
  });
  test("never for an answer asked across all data, or with no box to compare", () => {
    expect(askedElsewhere({ stepId: "agent-genie", bounds: asked }, "reg-zoom", [0, 0, 1, 1])).toBe(false);
    expect(askedElsewhere(null, "agent-genie", asked)).toBe(false);
    expect(askedElsewhere(on, "agent-genie", null)).toBe(false);
  });
});

describe("the strip the open dock covers", () => {
  const rect = (top: number, bottom: number) => ({ left: 0, right: 1280, width: 1280, top, bottom, height: bottom - top, x: 0, y: top, toJSON: () => ({}) }) as DOMRect;
  const stage = (dock: string) => {
    document.body.innerHTML = `<main class="stage-host"><div class="map-canvas"></div>${dock}</main>`;
    (document.querySelector(".stage-host") as HTMLElement).getBoundingClientRect = () => rect(0, 720);
    const d = document.querySelector<HTMLElement>(".genie-dock");
    if (d) d.getBoundingClientRect = () => rect(300, 700);
    return document.querySelector(".map-canvas");
  };
  test("is the height from the dock's top to the stage's bottom, nothing at the top or the sides", () => {
    expect(dockStrip(stage('<section class="genie-dock" data-state="open"></section>'))).toEqual({ top: 0, right: 0, bottom: 420, left: 0 });
    document.body.innerHTML = "";
  });
  test("follows the dock to the left, the right or the top of the stage", () => {
    const place = (l: number, t: number, w: number, h: number) => {
      document.body.innerHTML = `<main class="stage-host"><div class="map-canvas"></div><section class="genie-dock" data-state="open"></section></main>`;
      (document.querySelector(".stage-host") as HTMLElement).getBoundingClientRect = () => ({ left: 0, right: 1280, width: 1280, top: 0, bottom: 720, height: 720, x: 0, y: 0, toJSON: () => ({}) }) as DOMRect;
      (document.querySelector(".genie-dock") as HTMLElement).getBoundingClientRect = () => ({ left: l, right: l + w, width: w, top: t, bottom: t + h, height: h, x: l, y: t, toJSON: () => ({}) }) as DOMRect;
      return dockStrip(document.querySelector(".map-canvas"));
    };
    expect(place(0, 60, 380, 600)).toEqual({ top: 0, right: 0, bottom: 0, left: 380 });
    expect(place(900, 60, 380, 600)).toEqual({ top: 0, right: 380, bottom: 0, left: 0 });
    expect(place(300, 0, 680, 300)).toEqual({ top: 300, right: 0, bottom: 0, left: 0 });
    document.body.innerHTML = "";
  });
  test("is nothing for the minimized pill, with no dock, and with no stage", () => {
    expect(dockStrip(stage('<section class="genie-dock" data-state="min"></section>')).bottom).toBe(0);
    expect(dockStrip(stage("")).bottom).toBe(0);
    expect(dockStrip(null)).toEqual({ top: 0, right: 0, bottom: 0, left: 0 });
    document.body.innerHTML = "";
  });
});
