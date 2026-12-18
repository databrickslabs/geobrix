// The scenario step at the window sizes a real browser has: the two cards and the data strip flow below the heading and never ride up over it, nothing runs past the footer, and nothing scrolls.
import { mkdirSync } from "node:fs";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { openApp, watch } from "./helpers";

const SIZES = [
  [1280, 720],
  [1366, 768],
  [1440, 900],
  [1536, 864],
  [1600, 900],
  [1680, 1050],
  [1920, 950],
  [1920, 1080],
  [2560, 1440],
  [1280, 1000],
] as const;

interface Box { top: number; bottom: number; left: number; right: number }
const HEADER = [".stage-panel .panel-head .kicker-sm", ".stage-panel .panel-title", ".stage-panel .panel-lead", ".stage-panel .hood-button"];
const BLOCK = [".scn-example", ".scn-shows", ".scn-data"];

/** The boxes of the header and of the block, the footer's top, and the overflow of the page and of the stage, read in the page. */
async function measure(page: Page) {
  return page.evaluate(
    ({ header, block }) => {
      const box = (sel: string): Box | null => {
        const e = document.querySelector(sel);
        if (!e) return null;
        const r = e.getBoundingClientRect();
        return { top: r.top, bottom: r.bottom, left: r.left, right: r.right };
      };
      const stage = document.querySelector(".stage-panel") as HTMLElement;
      const body = document.querySelector(".stage-panel .panel-body") as HTMLElement;
      const foot = document.querySelector("footer.foot")!.getBoundingClientRect();
      const hit = (a: Box, b: Box) => Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top) > 0.5 && Math.min(a.right, b.right) - Math.max(a.left, b.left) > 0.5;
      const overlaps: string[] = [];
      for (const h of header) for (const b of block) {
        const hb = box(h), bb = box(b);
        if (hb && bb && hit(hb, bb)) overlaps.push(`${b} over ${h} by ${(Math.min(hb.bottom, bb.bottom) - Math.max(hb.top, bb.top)).toFixed(0)}px`);
      }
      const last = box(".scn-data")!;
      return {
        overlaps,
        pastFooter: last.bottom - foot.top,
        docOverflow: document.documentElement.scrollHeight - window.innerHeight,
        stageOverflow: stage.scrollHeight - stage.clientHeight,
        bodyOverflow: body.scrollHeight - body.clientHeight,
        headerBottom: Math.max(...header.map((h) => box(h)?.bottom ?? 0)),
        blockTop: box(".scn-example")!.top,
        blockBottom: last.bottom,
        footTop: foot.top,
      };
    },
    { header: HEADER, block: BLOCK },
  );
}

const shots = process.env.SCN_SHOTS;
if (shots) mkdirSync(shots, { recursive: true });

for (const [width, height] of SIZES) {
  test(`${width}x${height}: the cards and the strip flow below the heading, inside the stage, with no scroll`, async ({ page }) => {
    const w = watch(page);
    await page.setViewportSize({ width, height });
    await openApp(page, { hash: "#architecture/scenario" });
    await expect(page.locator(".scn-row")).toHaveCount(6);
    const m = await measure(page);
    if (shots) await page.screenshot({ path: path.join(shots, `${process.env.SCN_TAG ?? "now"}-${width}x${height}.png`) });
    if (process.env.SCN_LOG) console.log(`${width}x${height} ${JSON.stringify(m)}`);
    expect(m.overlaps).toEqual([]);
    expect(m.blockTop).toBeGreaterThanOrEqual(m.headerBottom);
    expect(m.pastFooter).toBeLessThanOrEqual(0);
    expect(m.bodyOverflow).toBeLessThanOrEqual(0);
    expect(m.stageOverflow).toBeLessThanOrEqual(0);
    expect(m.docOverflow).toBeLessThanOrEqual(0);
    expect(w.errors).toEqual([]);
  });
}
