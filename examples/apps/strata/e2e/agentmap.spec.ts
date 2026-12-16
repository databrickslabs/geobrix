// The Agent's answer on the map: the recorded answers of the chips (the fixture recording holds each question's stream) are drawn from the rows they carry, with no request
// beyond the question's own; the toggle flips the panel between its wide table and the column over the map; the legend lists the answer and can switch it.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { parse } from "yaml";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { hashOf, openApp, overflows, press, THEMES, VIEWPORTS, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const questions = (parse(readFileSync(path.resolve(here, "../content/explainers.yaml"), "utf8")) as Record<string, { questions: { id: string; label: string; text: string }[] }>)["agent-genie"].questions;
void questions;

const surface = (page: Page) => page.locator(".map-surface").first();
const places = (page: Page) => surface(page).getAttribute("data-answer-places");
const ask = async (page: Page, id: string) => {
  await page.locator(`button[data-question="${id}"]`).click();
  await expect(page.locator(".agent-table tbody tr").first()).toBeVisible();
};
const toggle = (page: Page) => page.locator("button.agent-view");
const legendIds = (page: Page) => page.locator(".map-legend li[data-layer]").evaluateAll((els) => els.map((e) => e.getAttribute("data-layer")));
const hiddenParts = (page: Page) => surface(page).getAttribute("data-hidden-parts");
const styleLayers = (page: Page) => surface(page).getAttribute("data-style-layers");

/** Every call the page makes to the app server from now on, as "METHOD /path". */
function calls(page: Page): string[] {
  const out: string[] = [];
  page.on("request", (r) => {
    const u = new URL(r.url());
    if (u.pathname.startsWith("/api/") && !u.pathname.startsWith("/api/rehearse/")) out.push(`${r.method()} ${u.pathname}`);
  });
  return out;
}

test("a recorded answer that carries ids only (the new pads) is drawn from the bundled lookup, with no request beyond the question", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.waitForTimeout(800);
  const seen = calls(page);
  await ask(page, "q3");
  // The recording holds the first 60 rows of a longer answer, and the manifest says how many Genie produced: the panel says the rows are a part.
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(60);
  await expect(page.locator(".agent-result .panel-note").first()).toHaveText("First 60 rows of 392");
  await expect(toggle(page)).toHaveText("Show on map");
  await expect(page.locator(".stage-panel")).toHaveClass(/is-wide/);
  await expect(page.locator(".map-layer")).not.toHaveClass(/is-visible/);
  expect(await places(page)).toBe("");

  await toggle(page).click();
  await expect.poll(() => places(page)).toBe("60");
  await expect(toggle(page)).toHaveText("Show table");
  await expect(page.locator(".stage-panel")).toHaveClass(/over-map/);
  await expect(page.locator(".stage-panel")).not.toHaveClass(/is-wide/);
  await expect(page.locator(".map-layer")).toHaveClass(/is-visible/);
  const entry = page.locator('.map-legend li[data-layer="answer"]');
  await expect(entry).toContainText("Genie's answer");
  await expect(entry).toContainText("A place the answer names");
  await expect(page.locator(".agent-places")).toContainText("Genie sent only part of the rows");

  // Back to the table: the wide layout, the map out of sight, the places off the map.
  await toggle(page).click();
  await expect(page.locator(".stage-panel")).toHaveClass(/is-wide/);
  await expect(page.locator(".map-layer")).not.toHaveClass(/is-visible/);
  expect(await places(page)).toBe("");
  // Apart from the question, the page asked only for the ground under the answer (the counties' outlines and the relief's tiles) when the answer went on the map: the places themselves need no query.
  expect(seen.filter((c) => c === "POST /api/genie/default/messages")).toHaveLength(1);
  expect(seen.filter((c) => c !== "POST /api/genie/default/messages" && c !== "GET /api/pmtiles/relief_basin.pmtiles" && !/^POST \/api\/analytics\/query\/scale_(aoi_s_outline|change_centroids)$/.test(c))).toEqual([]);
  expect(w.errors, "console errors").toEqual([]);
});

test("an answer with places cues Show on map with a pulse that stays as a steady ring until the click; a counts-only answer has no cue", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await ask(page, "q12");
  await expect(toggle(page)).toHaveClass(/is-cue/);
  await expect(toggle(page)).toHaveAccessibleName("Show on map");
  const hint = await toggle(page).getAttribute("aria-describedby");
  await expect(page.locator(`#${hint}`)).toContainText("on the map");
  // It does not move the layout: the button's box is the same with the cue and without it.
  const before = await toggle(page).boundingBox();
  await toggle(page).click();
  await expect(toggle(page)).not.toHaveClass(/is-cue/);
  await toggle(page).click();
  await expect(toggle(page)).not.toHaveClass(/is-cue/);
  const after = await toggle(page).boundingBox();
  expect(after!.width).toBe(before!.width);
  expect(after!.height).toBe(before!.height);
  // A new question ends a cue that was not clicked; an answer of counts gets none.
  await page.locator('button[data-question="q7"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(toggle(page)).toHaveClass(/is-cue/);
  await page.locator('button[data-question="q6"]').click();
  await expect(toggle(page)).toBeDisabled();
  await expect(toggle(page)).not.toHaveClass(/is-cue/);
  await expect(toggle(page)).not.toHaveAttribute("aria-describedby", /.+/);
});

test("the cue pulses with motion and is a steady ring with reduced motion", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "no-preference" });
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await ask(page, "q12");
  await expect(toggle(page)).toHaveClass(/is-cue/);
  const anim = (p: Page) => toggle(p).evaluate((el) => ({ name: getComputedStyle(el).animationName, count: getComputedStyle(el).animationIterationCount, ring: getComputedStyle(el).boxShadow }));
  expect(await anim(page)).toMatchObject({ name: "agent-cue-pulse", count: "3" });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const still = await anim(page);
  expect(still.name).toBe("none");
  expect(still.ring).not.toBe("none");
});

const SHAPES: { id: string; role: string; count: string; swatch: string }[] = [
  { id: "q1", role: "geometry", count: "1", swatch: "An area the answer names" },
  { id: "q2", role: "lease", count: "2", swatch: "An area the answer names" },
  { id: "q5", role: "huc12", count: "3", swatch: "A place the answer names" },
  { id: "q7", role: "lonlat", count: "16", swatch: "A place the answer names" },
  { id: "q8", role: "gauge", count: "4", swatch: "A place the answer names" },
  { id: "q11", role: "box", count: "10", swatch: "An area the answer names" },
  { id: "q12", role: "cell", count: "10", swatch: "An area the answer names" },
];
for (const s of SHAPES) {
  test(`${s.id}: the recorded answer is drawn from its ${s.role} column: ${s.count} on the map, and the legend says what they are`, async ({ page }) => {
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
    await ask(page, s.id);
    await toggle(page).click();
    await expect.poll(() => places(page)).toBe(s.count);
    await expect(page.locator('.map-legend li[data-layer="answer"]')).toContainText(s.swatch);
    await expect(page.locator(".agent-places")).toContainText("on the map");
  });
}

test("an answer with no places (counts by owner) keeps the table: the toggle is off and says why", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await ask(page, "q6");
  await expect(toggle(page)).toBeDisabled();
  await expect(toggle(page)).toHaveAttribute("data-tip", /No places in this answer/);
  await expect(page.locator(".agent-places")).toContainText("No places in this answer");
  await expect(page.locator(".stage-panel")).toHaveClass(/is-wide/);
});

test("the legend switches the answer off and on; leaving the step takes it off the map, coming back puts it on again", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await ask(page, "q12");
  await toggle(page).click();
  await expect.poll(() => places(page)).toBe("10");
  const sw = page.locator('.map-legend li[data-layer="answer"] button.lg-toggle');
  await sw.click();
  await expect(surface(page)).toHaveAttribute("data-hidden-parts", /deck:answer/);
  await sw.click();
  await expect(surface(page)).not.toHaveAttribute("data-hidden-parts", /deck:answer/);
  // The next step is the wiring diagram: no map, no answer on it.
  await press(page, "ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-wiring");
  expect(await places(page)).toBe("");
  await expect(page.locator(".map-layer")).not.toHaveClass(/is-visible/);
  await press(page, "ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-genie");
  await expect(toggle(page)).toHaveText("Show table");
  await expect.poll(() => places(page)).toBe("10");
});

test("a new question puts the panel back to the table", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await ask(page, "q7");
  await toggle(page).click();
  await expect.poll(() => places(page)).toBe("16");
  // On the map the chips step aside; Show table brings them back, and a question asked from there starts on the table.
  await expect(page.locator(".agent-questions")).toBeHidden();
  await toggle(page).click();
  await ask(page, "q12");
  await expect(toggle(page)).toHaveText("Show on map");
  expect(await places(page)).toBe("");
});

for (const vp of VIEWPORTS) {
  test(`at ${vp.width}x${vp.height} the answer on the map fits: nothing cut off or scrolling, the column clear of the legend`, async ({ page }) => {
    const w = watch(page);
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
    // The table view is the chips' own check (agentquestions.spec.ts); the map view of a long answer has no table to scroll.
    await ask(page, "q7");
    await toggle(page).click();
    await expect.poll(() => places(page)).toBe("16");
    await page.waitForTimeout(1200);
    expect(await overflows(page)).toEqual([]);
    // the column is the panel's, the legend is the map's, and they do not overlap
    const panel = await page.locator(".stage-panel .panel-body").boundingBox();
    const legend = await page.locator(".map-legend").boundingBox();
    expect(panel!.x + panel!.width).toBeLessThanOrEqual(legend!.x + 1);
    expect(w.errors, "console errors").toEqual([]);
  });
}

for (const theme of THEMES) {
  test(`axe: the answer on the map, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
    await ask(page, "q12");
    await toggle(page).click();
    await expect.poll(() => places(page)).toBe("10");
    await page.waitForTimeout(1000);
    const results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });
}

for (const theme of THEMES) {
  test(`axe: the cued Show on map button, steady ring and mid-pulse, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
    await ask(page, "q12");
    await expect(toggle(page)).toHaveClass(/is-cue/);
    const serious = async () => (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);
    expect(await serious()).toEqual([]);
    await page.emulateMedia({ reducedMotion: "reduce" });
    expect(await serious()).toEqual([]);
  });
}

// The ground under the answer: quiet context the places stand on (the basin's relief, the two counties, the two leases), loaded only while the answer is on the map.
test("the answer stands on context: none before Show on map, the relief, the counties and the leases under the answer after, and Show table takes them away", async ({ page }) => {
  const w = watch(page);
  const tiles: string[] = [];
  page.on("request", (r) => {
    // a read of the archive's first bytes is its header (every tileset's is read at the start); a tile is any other range
    const m = /\/api\/pmtiles\/(\w+)\.pmtiles/.exec(r.url());
    if (m && r.headers().range && !/bytes=0-/.test(r.headers().range ?? "")) tiles.push(m[1]);
  });
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await ask(page, "q12");
  await page.waitForTimeout(800);
  // the wide layout hides the map: nothing of the ground is loaded, listed or drawn
  expect(await legendIds(page)).toEqual([]);
  expect(tiles.filter((t) => t === "relief_basin")).toEqual([]);
  expect(await styleLayers(page)).not.toContain("strata-relief_basin");

  await toggle(page).click();
  await expect.poll(() => places(page)).toBe("10");
  // the answer first, under the point of the step; the ground after it, under Context
  await expect.poll(() => legendIds(page), { timeout: 30000 }).toEqual(["answer", "counties", "leases", "relief_basin"]);
  const heads = await page.locator(".map-legend .lg-group").allTextContents();
  expect(heads.join("|")).toMatch(/The point of this step.*Context/);
  await expect.poll(() => styleLayers(page)).toContain("strata-relief_basin");
  await expect(surface(page)).toHaveAttribute("data-overview", "outline");
  await expect(surface(page)).toHaveAttribute("data-lease-labels", /Lease A/);
  expect(tiles.filter((t) => t === "relief_basin").length).toBeGreaterThan(0);

  // each can be switched; the answer stays; a hidden layer loads no tile
  await page.locator('.map-legend li[data-layer="leases"] button.lg-toggle').click();
  await expect.poll(() => hiddenParts(page)).toContain("deck:leases");
  await expect(surface(page)).toHaveAttribute("data-lease-labels", "");
  await page.locator('.map-legend li[data-layer="counties"] button.lg-toggle').click();
  await expect.poll(() => hiddenParts(page)).toContain("deck:counties");
  await page.locator('.map-legend li[data-layer="relief_basin"] button.lg-toggle').click();
  await expect.poll(() => page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-relief_basin", "visibility"))).toBe("none");
  expect(await places(page)).toBe("10");
  await page.waitForTimeout(1000);
  const asked: string[] = [];
  page.on("request", (r) => {
    const m = /\/api\/pmtiles\/(\w+)\.pmtiles/.exec(r.url());
    if (m && r.headers().range && !/bytes=0-/.test(r.headers().range ?? "")) asked.push(m[1]);
  });
  await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: { getCanvas(): HTMLCanvasElement; unproject(p: number[]): { lng: number; lat: number }; jumpTo(o: object): void } }).__strataMap;
    m.jumpTo({ center: m.unproject([m.getCanvas().clientWidth * 1.4, m.getCanvas().clientHeight * 0.5]) });
  });
  await page.waitForTimeout(1500);
  expect(asked.filter((a) => a === "relief_basin"), "no tile of the hidden relief is asked for").toEqual([]);
  await page.locator('.map-legend li[data-layer="relief_basin"] button.lg-toggle').click();
  await page.locator('.map-legend li[data-layer="leases"] button.lg-toggle').click();
  await page.locator('.map-legend li[data-layer="counties"] button.lg-toggle').click();
  await expect.poll(() => hiddenParts(page)).toBe("");

  // Show table: the wide layout, no ground on the map
  await toggle(page).click();
  await expect(page.locator(".map-layer")).not.toHaveClass(/is-visible/);
  expect(await places(page)).toBe("");
  await expect.poll(() => styleLayers(page)).not.toContain("strata-relief_basin");
  expect(w.errors, "console errors").toEqual([]);
});
