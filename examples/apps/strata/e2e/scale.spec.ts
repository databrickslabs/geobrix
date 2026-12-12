// The scale of the data: the "Data in play" chip of each act and its breakdown, the scale card on the basin and the scale step of the
// architecture act, and the size beside every performance number. The numbers come from the scale fixtures (the tables' stand-ins), so
// nothing here is a typed number.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import AxeBuilder from "@axe-core/playwright";
import { expect, test } from "@playwright/test";
import { fmtBytes } from "../client/src/scale/model";
import { hashOf, openApp, THEMES, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const fx = <T>(f: string): T => JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries", f), "utf8")) as T;
const summary = fx<{ act: string; asset_class: string; bytes: number; rows: number; files: number }[]>("scale_summary.json");
const stats = fx<{ object: string; rows: number | null }[]>("scale_stats.json");
const runs = fx<{ step: string; cost_usd: number | null }[]>("bigger_runs.json");
const gb = fmtBytes;

test("the chip of each act says its total size, rows and files, and a click opens the breakdown by asset class", async ({ page }) => {
  const w = watch(page);
  for (const [act, hash] of [["registration", "#registration/0"], ["raster", "#raster/0"], ["telemetry", "#telemetry/0"]] as const) {
    await openApp(page, { hash });
    const mine = summary.filter((s) => s.act === act);
    const total = mine.reduce((a, s) => a + s.bytes, 0);
    const chip = page.locator(".data-chip");
    await expect(chip).toContainText("Data in play");
    await expect(chip).toContainText(gb(total));
    await chip.click();
    const pop = page.locator("#data-in-play");
    await expect(pop).toBeVisible();
    await expect(pop.locator("tbody tr")).toHaveCount(mine.length);
    for (const c of mine) await expect(pop.locator("tbody tr", { hasText: new RegExp(c.asset_class, "i") })).toContainText(gb(c.bytes));
    await page.keyboard.press("Escape");
    await expect(pop).toBeHidden();
  }
  // The top bar stays one row at 1280.
  expect(await page.locator(".chrome-row").evaluate((e) => e.getBoundingClientRect().height)).toBeLessThan(64);
  expect(w.errors).toEqual([]);
});

test("the basin and the architecture act show the scale: size per asset class, the compute, and a cost that was not measured says so", async ({ page }) => {
  const w = watch(page);
  for (const hash of ["#basin/0", hashOf("architecture-scale")]) {
    await openApp(page, { hash });
    const body = page.locator(".scale-body").first();
    await expect(body.locator("tbody tr")).not.toHaveCount(0);
    await expect(body).toContainText("Pipeline compute");
    // Some of the runs have no cost: the total is "not measured", and no cost reads $0.
    await expect(body.locator('[data-cost="not-measured"]').first()).toHaveText("not measured");
    expect(await body.innerText()).not.toMatch(/\$0(\.00)?\b/);
  }
  // The architecture step has the biggest run of each step, and a measured cost reads as dollars.
  const rows = page.locator(".scale-runs tbody tr");
  await expect(rows).toHaveCount(runs.length);
  for (const r of runs) await expect(page.locator(".scale-runs tbody tr", { hasText: r.step.replace(/_/g, " ") })).toContainText(r.cost_usd === null ? "not measured" : `$${r.cost_usd.toFixed(2)}`);
  expect(w.errors).toEqual([]);
});

test("a performance number states the size of the data: the footer tile time, the tile card and the engines", async ({ page }) => {
  const w = watch(page);
  const tiles = Number(stats.find((s) => s.object === "strata.tiles_mvt")!.rows).toLocaleString("en-US");
  await openApp(page, { hash: hashOf("reg-zoom"), query: "e2e=1" });
  await expect(page.locator(".tile-lat")).toContainText(`1 of ${tiles} tiles`);
  await expect(page.locator(".monster-latency")).toContainText(`1 of ${tiles} tiles`);
  // A fact tile on the sheet that is a time has its size under it.
  await openApp(page, { hash: hashOf("eng-compare") });
  await page.keyboard.press("u");
  const sheet = page.locator("dialog.hood-sheet");
  await expect(sheet).toBeVisible();
  const timed = sheet.locator(".fact", { hasText: /\d\s?(ms|s)(?![a-z])|\d\s?(ms|s)[A-Z]/ });
  expect(await timed.count()).toBeGreaterThan(0);
  for (let i = 0; i < (await timed.count()); i++) await expect(timed.nth(i).locator(".fact-size")).toContainText(/over|of/);
  expect(w.errors).toEqual([]);
});

for (const theme of THEMES) {
  test(`axe is clean with the chip open and on the scale step, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: hashOf("architecture-scale") });
    await page.locator(".data-chip").click();
    await expect(page.locator("#data-in-play")).toBeVisible();
    const results = await new AxeBuilder({ page }).analyze();
    const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id}: ${v.nodes.slice(0, 2).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });
}
