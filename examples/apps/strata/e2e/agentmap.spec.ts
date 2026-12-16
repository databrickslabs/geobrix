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
  // The only call the page made is the question: no query for the places, no tile of a new layer.
  expect(seen.filter((c) => c !== "POST /api/genie/default/messages")).toEqual([]);
  expect(seen.filter((c) => c === "POST /api/genie/default/messages")).toHaveLength(1);
  expect(w.errors, "console errors").toEqual([]);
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
