import { describe, expect, test } from "vitest";
import { acts } from "../data";
import { stepIds } from "../shell/cut";
import { CUT_KEY } from "../shell/prefs";
import { bootTalk } from "../shell/talk";

function memory(init: Record<string, string> = {}) {
  const m = new Map(Object.entries(init));
  return { getItem: (k: string) => m.get(k) ?? null, setItem: (k: string, v: string) => void m.set(k, v) };
}
const TEL = ["tel-zerobus", "tel-replay", "tel-variant"];

describe("what the page opens with", () => {
  test("with no link, the cut kept from the last visit; a step the talk no longer has is dropped", () => {
    const b = bootTalk(acts, { search: "", hash: "" }, memory({ [CUT_KEY]: '["ras-bands","a-removed-step"]' }));
    expect([...b.cut.hidden]).toEqual(["ras-bands"]);
    expect(b.fromLink).toBe(false);
    expect(b.start).toBeUndefined();
    expect(b.notice).toBeUndefined();
    expect(b.shown.find((a) => a.id === "raster")!.steps).toHaveLength(9);
  });

  test("a ?cut= link is the cut over the kept one; the address keeps its other params, and a note says what the link hid", () => {
    const b = bootTalk(acts, { search: "?recorded=e2e&cut=telemetry,raster/micro-relief&timer=1", hash: "" }, memory({ [CUT_KEY]: '["ras-bands"]' }));
    expect([...b.cut.hidden].sort()).toEqual([...TEL, "ras-micro"].sort());
    expect(b.fromLink).toBe(true);
    expect(b.search).toBe("?recorded=e2e&timer=1");
    expect(b.notice).toEqual({ text: "Cut from link: 4 steps hidden.", showAll: true });
    expect(bootTalk(acts, { search: "?cut=raster/bands", hash: "" }).notice).toEqual({ text: "Cut from link: 1 step hidden.", showAll: true });
  });

  test("items of the link the talk does not have are named", () => {
    expect(bootTalk(acts, { search: "?cut=raster/nope,weather", hash: "" }).notice).toEqual({ text: "Cut from link: 0 steps hidden. Not in this talk: raster/nope, weather.", showAll: false });
  });

  test("a link, or a kept cut, that hides everything shows the whole talk", () => {
    const b = bootTalk(acts, { search: `?cut=${acts.map((a) => a.id).join(",")}`, hash: "" });
    expect(b.shown).toBe(acts);
    expect(b.notice).toEqual({ text: "The link hides everything, so the whole talk is shown." });
    const kept = bootTalk(acts, { search: "", hash: "" }, memory({ [CUT_KEY]: JSON.stringify(stepIds(acts)) }));
    expect(kept.cut.hidden.size).toBe(0);
    expect(kept.notice).toEqual({ text: "The kept cut hid every step, so the whole talk is shown." });
  });

  test("the hash opens its step in the cut; a hidden one opens the next, and its note wins over the link's", () => {
    expect(bootTalk(acts, { search: "", hash: "#engines/app-serving" }).start).toEqual({ act: "engines", step: 2 });
    const b = bootTalk(acts, { search: "?cut=raster/3d-terrain", hash: "#raster/3d-terrain" });
    expect(b.start).toEqual({ act: "raster", step: 2 });
    expect(b.notice).toEqual({ text: "3D terrain is hidden in this cut.", show: "ras-terrain" });
  });
});
