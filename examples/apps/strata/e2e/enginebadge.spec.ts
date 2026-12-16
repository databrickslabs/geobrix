// The engine badge's numbers are never cut: the time and the counts are written in a unit that fits, and the badge keeps them whole at the smallest and the
// largest stage, whichever engine it names and whichever chips (recorded, fallback off) it carries. Only the engine's name may give way.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, ready } from "./helpers";

const choose = async (page: Page, source: string) => {
  await page.locator("footer label", { hasText: "Tiles" }).locator("select").selectOption(source);
  await ready(page);
};

// The numbers of the badge are the point of it: at the smallest and the largest stage, whichever engine it names and whichever chips it carries, none is cut.
type Engine = "volume" | "dbsql" | "rt" | "lakebase";
const READOUTS: { engine: Engine; label: string; ms: number; p50: string }[] = [
  { engine: "volume", label: "Volume PMTiles", ms: 50, p50: "p50 50 ms" },
  { engine: "dbsql", label: "DBSQL", ms: 1034, p50: "p50 1.03 s" },
  { engine: "rt", label: "Lakehouse RT", ms: 70, p50: "p50 70 ms" },
  { engine: "lakebase", label: "Lakebase", ms: 20, p50: "p50 20 ms" },
];
const SIZES = [
  { width: 1280, height: 720 },
  { width: 1920, height: 1080 },
] as const;
type Telemetry = { reset(): void; record(s: Record<string, unknown>): void };

/** Says what a long talk would: `own` tiles served by the engine, and some of each other count the badge words. */
async function feed(page: Page, engine: Engine, ms: number, own: number): Promise<void> {
  await page.evaluate(
    ({ engine, ms, own }) => {
      const t = (window as unknown as { __strataTelemetry: Telemetry }).__strataTelemetry;
      t.reset();
      const base = { requested: engine, servedBy: engine, fallback: null, ms, tileset: "naip" };
      for (let i = 0; i < own; i++) t.record({ ...base, priority: i % 4 === 0 ? "near" : "view" });
      for (let i = 0; i < 1234; i++) t.record({ ...base, cache: "client" });
      if (engine !== "volume") for (let i = 0; i < 4321; i++) t.record({ ...base, servedBy: "volume", fallback: "timeout" });
    },
    { engine, ms, own },
  );
}

/** What the pill cuts: nothing of the time, the counts or the chips (the engine's name may give way, with its full text on its title). */
async function clipped(page: Page): Promise<string[]> {
  return page.evaluate(() => {
    const main = document.querySelector<HTMLElement>(".eb-main")!;
    const box = main.getBoundingClientRect();
    const out: string[] = [];
    if (main.scrollWidth > main.clientWidth || main.scrollHeight > main.clientHeight) out.push(`the pill hides part of itself: ${main.scrollWidth}x${main.scrollHeight} in ${main.clientWidth}x${main.clientHeight}`);
    for (const el of main.querySelectorAll<HTMLElement>(":scope > :not(.eb-label):not(.eb-dot)")) {
      const r = el.getBoundingClientRect();
      if (el.scrollWidth > el.clientWidth) out.push(`${el.className}: scrollWidth ${el.scrollWidth} > clientWidth ${el.clientWidth}`);
      if (r.left < box.left || r.right > box.right || r.bottom > box.bottom) out.push(`${el.className} sticks out of the pill`);
      if (getComputedStyle(el).textOverflow === "ellipsis") out.push(`${el.className} may end in an ellipsis`);
    }
    const label = main.querySelector<HTMLElement>(".eb-label")!;
    if (label.getBoundingClientRect().width < 1) out.push("the engine's name has no width at all");
    // the column of a step over the map keeps its buttons above the badge: the badge stays out of it, or they would cover its numbers
    const head = document.querySelector(".stage-panel.over-map .panel-head")?.getBoundingClientRect();
    if (head && box.left < head.right) out.push(`the pill (from ${Math.round(box.left)}) is under the step's column (to ${Math.round(head.right)})`);
    const badge = main.parentElement!.getBoundingClientRect();
    if (badge.left < 0 || badge.right > window.innerWidth) out.push("the badge is off the window");
    return out;
  });
}

test.describe("the badge's numbers", () => {
for (const size of SIZES) {
  for (const { engine, label, ms, p50 } of READOUTS) {
    for (const recorded of [false, true]) {
      test(`${size.width}x${size.height}, ${label}${recorded ? ", recorded" : ""}: the badge's time and counts are whole`, async ({ page }) => {
        await page.setViewportSize(size);
        await openApp(page, { hash: hashOf("ras-tiles"), recorded, query: "e2e=1" });
        await choose(page, engine);
        await feed(page, engine, ms, 12_345);
        const badge = page.locator("[data-engine-badge]");
        await expect(badge.locator(".eb-counts")).toContainText("from cache");
        if (process.env.BADGE_SHOT && size.width === 1280 && (engine === "dbsql" || engine === "rt") && !recorded) await page.screenshot({ path: `/tmp/strata-badge-${process.env.BADGE_SHOT ?? "run"}-${engine}-${size.width}.png`, clip: { x: 0, y: 0, width: size.width, height: 260 } });
        await expect(badge.locator(".eb-stat")).toHaveText(p50);
        // the counts say the tiles in K, not the whole number, and carry the cache and the fallback too
        await expect(badge.locator(".eb-counts")).toContainText(/\d+(\.\d)?K/);
        await expect(badge.locator(".eb-label")).toHaveAttribute("title", `Serving the map: ${label}`);
        expect(await clipped(page)).toEqual([]);
      });
    }
  }
}
});
