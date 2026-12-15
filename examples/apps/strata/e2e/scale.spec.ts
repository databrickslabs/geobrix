// The scale of the data: the "Data in play" chip of each act and its breakdown, the scale card on the basin and the scale step of the
// architecture act, and the size beside every performance number. The numbers come from the scale fixtures (today's three tables, read
// from dev), so nothing here is a typed number.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import AxeBuilder from "@axe-core/playwright";
import { expect, test } from "@playwright/test";
import { countOf, fmtBytes, fmtTotals } from "../client/src/scale/model";
import { hashOf, openApp, THEMES, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const fx = <T>(f: string): T => JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries", f), "utf8")) as T;
type Sum = { act: string; asset_class: string; bytes: number; rows: number; files: number; pixels?: number | null; tiles?: number | null };
const summary = fx<Sum[]>("scale_summary.json");
const stats = fx<{ object: string; tiles?: number | null }[]>("scale_stats.json");
const runs = fx<{ step: string; seconds: number; cost_usd: number | null; cost_scope: string | null; run_cost_usd: number | null }[]>("bigger_runs.json");
const costs = fx<{ kind: string; cost_usd: number | null }[]>("scale_cost.json");
const allRow = (act: string) => summary.find((s) => s.act === (summary.some((x) => x.act === act) ? act : "all") && s.asset_class === "all")!;

test("the chip of each act says its total size, rows and files, and a click opens the breakdown by asset class", async ({ page }) => {
  const w = watch(page);
  for (const [act, hash] of [["registration", "#registration/0"], ["raster", "#raster/0"], ["telemetry", "#telemetry/0"]] as const) {
    await openApp(page, { hash });
    const row = allRow(act);
    const want = fmtTotals({ bytes: Number(row.bytes), rows: Number(row.rows), files: Number(row.files) });
    const chip = page.locator(".data-chip");
    await expect(chip.locator('[data-total="size"]')).toHaveText(want.size);
    await expect(chip.locator('[data-total="rows"]')).toHaveText(want.rows);
    await expect(chip.locator('[data-total="files"]')).toHaveText(want.files);
    await chip.click();
    const pop = page.locator("#data-in-play");
    await expect(pop).toBeVisible();
    const mine = summary.filter((s) => s.act === act && s.asset_class !== "all");
    await expect(pop.locator("tbody tr")).toHaveCount(mine.length);
    for (const c of mine) await expect(pop.locator(`tbody tr[data-class="${c.asset_class}"]`)).toContainText(fmtBytes(Number(c.bytes)));
    await page.keyboard.press("Escape");
    await expect(pop).toBeHidden();
  }
  // The top bar stays one row at 1280.
  expect(await page.locator(".chrome-row").evaluate((e) => e.getBoundingClientRect().height)).toBeLessThan(64);
  expect(w.errors).toEqual([]);
});

test("the basin chip says whole demo and shows everything, raster included", async ({ page }) => {
  await openApp(page, { hash: "#basin/0" });
  const row = allRow("all");
  const want = fmtTotals({ bytes: Number(row.bytes), rows: Number(row.rows), files: Number(row.files) });
  await expect(page.locator(".data-chip-label")).toHaveText("Data in play · whole demo");
  await expect(page.locator('.data-chip [data-total="size"]')).toHaveText(want.size);
  await expect(page.locator('.scale-card tbody tr[data-class="raster"]')).toBeVisible();
  await expect(page.locator('.scale-card [data-total-row] [data-total="size"]')).toHaveText(want.size);
  // The other acts say only their own.
  await openApp(page, { hash: "#registration/0" });
  await expect(page.locator(".data-chip-label")).toHaveText("Data in play");
});

test("the chip and the panel read the same all row, and the panel counts each asset class by what it counts", async ({ page }) => {
  const w = watch(page);
  for (const [hash, act] of [["#basin/0", "all"], [hashOf("architecture-scale"), "architecture"]] as const) {
    await openApp(page, { hash });
    const chip = page.locator(".data-chip");
    const panel = page.locator(".scale-body").first();
    for (const k of ["size", "rows", "files"]) await expect(panel.locator(`[data-total-row] [data-total="${k}"]`)).toHaveText((await chip.locator(`[data-total="${k}"]`).textContent())!);
    const row = allRow(act);
    await expect(panel.locator("[data-total-row]")).toContainText(fmtBytes(Number(row.bytes)));
    for (const c of summary.filter((s) => s.act === (summary.some((x) => x.act === act) ? act : "all") && s.asset_class !== "all"))
      await expect(panel.locator(`tbody tr[data-class="${c.asset_class}"]`)).toContainText(countOf(c.asset_class, { rows: Number(c.rows), pixels: c.pixels ?? null, tiles: c.tiles ?? null }));
  }
  expect(w.errors).toEqual([]);
});

test("the pipeline's compute shows its time and what was billed so far; a run with no bill has no cost text", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("architecture-scale") });
  const text = await page.locator(".scale-panel").innerText();
  expect(text).not.toMatch(/not measured|not readable|billing/i);
  const total = Number(costs.find((c) => c.kind === "total")!.cost_usd);
  await expect(page.locator(".scale-compute")).toContainText("Pipeline compute");
  await expect(page.locator(".scale-compute [data-billed]")).toHaveText(`$${total.toFixed(2)}`);
  expect(runs.some((r) => r.cost_usd === null)).toBe(true);
  expect(text).not.toMatch(/\$0\.00\b|\$0(?![.\d])/);
  // A step run in parts (scale_naip_p1 to p4) is one row: its longest part.
  const longest = new Map<string, (typeof runs)[number] & { seconds: number }>();
  for (const r of runs as ((typeof runs)[number] & { seconds: number })[]) {
    const f = r.step.replace(/_p\d+$/, "");
    if (!longest.has(f) || r.seconds > longest.get(f)!.seconds) longest.set(f, r);
  }
  // The table shows the longest few (it has to fit the stage), and says how many steps are left out.
  const rows = page.locator(".scale-runs tbody tr");
  const shown = [...longest].sort(([a, x], [b, y]) => y.seconds - x.seconds || a.localeCompare(b)).slice(0, 12);
  await expect(rows).toHaveCount(shown.length);
  if (longest.size > 12) await expect(page.locator(".scale-runs tfoot")).toHaveText(`and ${longest.size - 12} more steps, each shorter`);
  for (const [family, r] of shown) {
    const cell = page.locator(`.scale-runs tbody tr[data-step="${family}"]`).locator("td").last();
    if (r.cost_usd !== null) await expect(cell).toContainText(`$${r.cost_usd.toFixed(2)}`);
    else if (r.cost_scope === "run" && r.run_cost_usd !== null) await expect(cell).toContainText(`$${r.run_cost_usd.toFixed(2)} run`);
    else await expect(cell).toHaveText("–");
  }
  expect(w.errors).toEqual([]);
});

test("a performance number states the size of the data: the footer tile time, the tile card and the engines", async ({ page }) => {
  const w = watch(page);
  const tiles = Number(stats.find((s) => s.object === "tiles/vector_basin.pmtiles")!.tiles).toLocaleString("en-US");
  await openApp(page, { hash: hashOf("reg-zoom"), query: "e2e=1" });
  await expect(page.locator(".tile-lat")).toContainText(`1 of ${tiles} tiles`);
  await expect(page.locator(".complex-latency")).toContainText(`1 of ${tiles} tiles`);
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
