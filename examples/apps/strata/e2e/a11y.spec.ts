// axe on one step of each kind, in both themes: no serious or critical violation.
import AxeBuilder from "@axe-core/playwright";
import { expect, test } from "@playwright/test";
import { hashOf, openApp, positions, press, THEMES, topicHash } from "./helpers";

const STEPS = [
  { kind: "scenario panel", hash: "#architecture/scenario", id: "architecture-scenario" },
  { kind: "architecture", hash: "#registration/formats", id: "reg-formats" },
  { kind: "map", hash: "#registration/complex-polygon", id: "reg-complex" },
  { kind: "panel", hash: "#registration/registry", id: "reg-registry" },
  { kind: "tabbed panel", hash: "#registration/sources", id: "reg-sources" },
  { kind: "panel over the map", hash: "#raster/imagery-and-slope", id: "ras-tiles" },
  { kind: "wide panel", hash: "#engines/engine-compare", id: "eng-compare" },
] as const;

for (const theme of THEMES) {
  for (const s of STEPS) {
    test(`axe: ${s.kind} step, ${theme} theme`, async ({ page }) => {
      await openApp(page, { theme, hash: s.hash });
      await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
      const results = await new AxeBuilder({ page }).analyze();
      const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
      expect(
        bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`),
      ).toEqual([]);
    });
  }
}

for (const theme of THEMES) {
  test(`axe: the recorded-mode popover open over the footer, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: "#registration/registry" });
    await page.locator(".foot .badge-recorded").click();
    await expect(page.locator(".rec-pop [data-field=when]")).toBeVisible();
    const results = await new AxeBuilder({ page }).analyze();
    const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });
}

// The Genie dock open on the agent step in live mode: This map area is on, so each checked question carries an "all data" tag. Recorded mode
// (the default of openApp) holds the switch at all data and shows no tag, so the tab name of a chip is only tested here.
for (const theme of THEMES) {
  test(`axe: the Genie dock with its checked questions tagged all data, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false, recorded: false });
    await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-genie");
    await expect(page.locator(".agent-q-scope").first()).toBeVisible();
    const results = await new AxeBuilder({ page }).analyze();
    const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });
}

for (const theme of THEMES) {
  test(`axe: the under the hood drawer and the presenter menu, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: "#registration/registry", query: "presenter=1" });
    await expect(page.getByRole("dialog", { name: "Presenter menu" })).toBeVisible();
    let results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => v.id)).toEqual([]);
    await page.keyboard.press("Escape");
    await page.keyboard.press("u");
    await expect(page.locator("dialog.hood-sheet")).toBeVisible();
    // Let the sheet finish sliding in: axe reads the colours of what is on screen, not of a fade.
    await page.evaluate(() => Promise.all((document.querySelector("dialog.hood-sheet")?.getAnimations() ?? []).map((a) => a.finished.catch(() => undefined))));
    results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => v.id)).toEqual([]);
  });
}

for (const theme of THEMES) {
  test(`axe: with a drawn area, the raster step and the engine step, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: "#raster/imagery-and-slope" });
    await page.locator('.map-layer[data-map-ready="1"]').waitFor({ state: "attached" });
    await page.locator("[data-draw]").click();
    for (const [x, y] of [[560, 200], [940, 200], [940, 440]]) await page.mouse.click(x, y);
    await page.mouse.dblclick(560, 440);
    await expect(page.locator('.aoi-opt[data-aoi="drawn"]')).toHaveAttribute("aria-pressed", "true");
    for (const hash of ["#raster/imagery-and-slope", "#engines/engine-compare"]) {
      await page.evaluate((h) => (window.location.hash = h), hash);
      await expect(page.locator(".aoi-note")).toContainText("needs live mode");
      const results = await new AxeBuilder({ page }).analyze();
      const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
      expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`), hash).toEqual([]);
    }
  });
}

// Every part of every architecture step, in both themes: a diagram's later parts add links, labels and logos that its first part
// does not have, so the first part alone says little.
const ACTS = [...new Set(positions().map((p) => p.act))];
for (const theme of THEMES) {
  for (const act of ACTS) {
    const inAct = positions().filter((p) => p.act === act);
    const arch = inAct.filter((p) => p.kind === "architecture");
    if (arch.length === 0) continue;
    test(`axe: every part of every architecture step in the ${act} act, ${theme} theme`, async ({ page }) => {
      await openApp(page, { theme, hash: topicHash(act) });
      for (let i = 0; i < inAct.length; i++) {
        const here = inAct[i];
        await expect(page.locator(".app")).toHaveAttribute("data-step", here.id);
        if (here.kind === "architecture") {
          const results = await new AxeBuilder({ page }).analyze();
          const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
          expect(
            bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`),
            `${here.id} part ${here.reveal + 1} of ${here.reveals}`,
          ).toEqual([]);
        }
        if (i < inAct.length - 1) await press(page, "ArrowRight");
      }
    });
  }
}
