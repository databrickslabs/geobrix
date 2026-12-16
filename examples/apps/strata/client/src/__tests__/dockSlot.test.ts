// Where the Genie Agent's dock goes: bottom centre when it can, else the free stretch nearest the centre that the caption, legend and switch leave.
import { describe, expect, test } from "vitest";
import { dockSlot, dockWidth, openWant, PILL, type Box } from "../agent/dockSlot";

const STAGE_1280 = { width: 1280, height: 620 };
const STAGE_1920 = { width: 1920, height: 960 };
/** The caption of a map step (shell.css `.caption`: left 24, 440 wide, bottom 24), and the legend above it. */
const caption = (h: number): Box => ({ left: 24, top: h - 24 - 150, right: 464, bottom: h - 24 });
const legend = (h: number): Box => ({ left: 24, top: h - 24 - 150 - 12 - 260, right: 324, bottom: h - 24 - 150 - 12 });

describe("the open dock's width", () => {
  test("is 640 from a 1280 stage up, 560 below it, at most 55% of the stage tall", () => {
    expect(dockWidth(1280)).toBe(640);
    expect(dockWidth(1279)).toBe(560);
    expect(openWant(STAGE_1280).height).toBe(Math.round(0.55 * 620));
  });
});

describe("the slot", () => {
  test("with nothing in the way, bottom centre", () => {
    expect(dockSlot(STAGE_1920, openWant(STAGE_1920), [])).toEqual({ left: 640, width: 640 });
    expect(dockSlot(STAGE_1920, PILL, [])).toEqual({ left: 770, width: 380 });
  });

  test("at 1920 a map step's caption and legend are clear of the centre: it stays centred", () => {
    expect(dockSlot(STAGE_1920, openWant(STAGE_1920), [caption(960), legend(960)])).toEqual({ left: 640, width: 640 });
  });

  test("at 1280 a map step's caption pushes the dock right of it, at its full width, clear of caption and legend", () => {
    const s = dockSlot(STAGE_1280, openWant(STAGE_1280), [caption(620), legend(620)]);
    expect(s).toEqual({ left: 480, width: 640 });
    expect(s.left).toBeGreaterThanOrEqual(464 + 16);
  });

  test("below 1280 the open dock is 560 wide, still right of the caption", () => {
    const st = { width: 1200, height: 600 };
    expect(dockSlot(st, openWant(st), [caption(600)])).toEqual({ left: 480, width: 560 });
  });

  test("a switch along the bottom moves the pill right of the switch's box", () => {
    const sw: Box = { left: 480, top: 620 - 46 - 40, right: 900, bottom: 620 - 46 };
    expect(dockSlot(STAGE_1280, PILL, [caption(620), sw])).toEqual({ left: 916, width: 340 });
    const sw19: Box = { ...sw, top: 960 - 86, bottom: 960 - 46 };
    expect(dockSlot(STAGE_1920, PILL, [caption(960), sw19])).toEqual({ left: 916, width: 380 });
  });

  test("a card at the top of the stage does not move the pill; the open dock, which reaches up to it, keeps clear of it", () => {
    const card: Box = { left: 916, top: 24, right: 1256, bottom: 300 };
    expect(dockSlot(STAGE_1280, PILL, [card])).toEqual({ left: 450, width: 380 });
    const open = dockSlot(STAGE_1280, openWant(STAGE_1280), [caption(620), card]);
    expect(open.left + open.width).toBeLessThanOrEqual(916 - 16);
  });

  test("a panel column over the map on the left and the legend on the right leave the middle", () => {
    const column: Box = { left: 51, top: 40, right: 393, bottom: 600 };
    const right: Box = { left: 956, top: 300, right: 1256, bottom: 570 };
    const s = dockSlot(STAGE_1280, openWant(STAGE_1280), [column, right]);
    expect(s.left).toBeGreaterThanOrEqual(393 + 16);
    expect(s.left + s.width).toBeLessThanOrEqual(956 - 16);
  });

  test("with no stretch wide enough it falls back to the centre at its own width", () => {
    const wall: Box = { left: 0, top: 0, right: 1280, bottom: 620 };
    expect(dockSlot(STAGE_1280, PILL, [wall])).toEqual({ left: 450, width: 380 });
  });
});
