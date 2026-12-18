// What a click or a hover finds when several features are under the pointer: the smallest first (a point, then a line, then an area), and the Genie answer's own area last.
import { describe, expect, test } from "vitest";
import { ANSWER_UNDER, answerBefore, geometryClass, pickOrder, type Candidate } from "../map/pickOrder";

const c = (name: string, type: string, deck = false): Candidate<string> => ({ item: name, cls: geometryClass(type), deck });
const names = (list: Candidate<string>[]) => pickOrder(list).map((x) => x.item);

describe("the class of a geometry", () => {
  test("a point is 0, a line 1, an area 2, the multi forms alike", () => {
    expect(["Point", "MultiPoint"].map(geometryClass)).toEqual([0, 0]);
    expect(["LineString", "MultiLineString"].map(geometryClass)).toEqual([1, 1]);
    expect(["Polygon", "MultiPolygon"].map(geometryClass)).toEqual([2, 2]);
  });
  test("a type it does not know is an area, the last resort", () => {
    expect(geometryClass("GeometryCollection")).toBe(2);
  });
});

describe("the order of what is under the pointer", () => {
  test("a point comes before a line, and a line before an area, whatever the order they were drawn in", () => {
    expect(names([c("hex", "Polygon"), c("pipeline", "LineString"), c("well", "Point"), c("land", "MultiPolygon")])).toEqual(["well", "pipeline", "hex", "land"]);
  });
  test("the answer's area is last: a well under it is found, and so is the land, before it", () => {
    expect(names([c("answer circle", "Polygon", true), c("land", "Polygon"), c("well", "Point")])).toEqual(["well", "land", "answer circle"]);
  });
  test("an area that is not the answer's keeps the order it was found in (the topmost first), and so do equals", () => {
    expect(names([c("a", "Polygon"), c("b", "Polygon"), c("c", "Polygon")])).toEqual(["a", "b", "c"]);
  });
  test("of two points the one drawn by the deck (on top of the map) comes first; so does a line", () => {
    expect(names([c("tile well", "Point"), c("gauge", "Point", true)])).toEqual(["gauge", "tile well"]);
    expect(names([c("tile road", "LineString"), c("answer line", "LineString", true)])).toEqual(["answer line", "tile road"]);
  });
  test("a point answer still wins over the tiles under it", () => {
    expect(names([c("hex", "Polygon"), c("answer place", "Point", true)])).toEqual(["answer place", "hex"]);
  });
  test("does not change the list it is given", () => {
    const list = [c("hex", "Polygon"), c("well", "Point")];
    pickOrder(list);
    expect(list.map((x) => x.item)).toEqual(["hex", "well"]);
  });
});

describe("where the answer's area is drawn on the map", () => {
  const stack = ["basemap", "strata-relief_basin", "strata-surface-fill", "strata-watersheds", "strata-roads", "strata-wells_dim-density-0", "strata-pipelines_dim", "strata-wells_dim", "strata-lease_wells"];
  test("beneath the roads, the pipelines and the wells (the quiet and the lease's too), above the rasters and the areas", () => {
    expect(answerBefore(stack)).toBe("strata-roads");
    expect(answerBefore(["strata-relief_basin", "strata-wells-density-5", "strata-wells", "strata-pipelines"])).toBe("strata-wells-density-5");
    expect(answerBefore(["strata-relief_basin", "strata-pipelines_dim"])).toBe("strata-pipelines_dim");
    expect(answerBefore(["strata-relief_basin", "strata-lease_wells"])).toBe("strata-lease_wells");
  });
  test("with none of them on the map it goes on top", () => {
    expect(answerBefore(["strata-relief_basin", "strata-surface-fill"])).toBeUndefined();
    expect(answerBefore([])).toBeUndefined();
  });
  test("the layers it goes under are the ones that are points or lines", () => {
    for (const id of ["strata-roads", "strata-pipelines", "strata-pipelines_dim", "strata-wells", "strata-wells_dim", "strata-lease_wells", "strata-wells-density-5"]) expect(ANSWER_UNDER.test(id), id).toBe(true);
    for (const id of ["strata-relief_basin", "strata-surface-fill", "strata-watersheds-fill", "strata-change-fill"]) expect(ANSWER_UNDER.test(id), id).toBe(false);
  });
});
