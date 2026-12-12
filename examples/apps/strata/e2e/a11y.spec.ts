// axe on one step of each kind, in both themes: no serious or critical violation.
import AxeBuilder from "@axe-core/playwright";
import { expect, test } from "@playwright/test";
import { openApp, THEMES } from "./helpers";

const STEPS = [
  { kind: "architecture", hash: "#registration/0", id: "reg-formats" },
  { kind: "map", hash: "#hook/0", id: "hook-map" },
  { kind: "panel", hash: "#registration/1", id: "reg-registry" },
  { kind: "panel over the map", hash: "#raster/2", id: "ras-stats" },
  { kind: "wide panel", hash: "#engines/1", id: "eng-compare" },
] as const;

for (const theme of THEMES) {
  for (const s of STEPS) {
    test(`axe: ${s.kind} step, ${theme} theme`, async ({ page }) => {
      await openApp(page, { theme, hash: s.hash });
      await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
      await page.waitForTimeout(900);
      const results = await new AxeBuilder({ page }).analyze();
      const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
      expect(
        bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`),
      ).toEqual([]);
    });
  }
}

for (const theme of THEMES) {
  test(`axe: the under the hood drawer and the presenter menu, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: "#registration/1", query: "presenter=1" });
    await expect(page.getByRole("dialog", { name: "Presenter menu" })).toBeVisible();
    await page.waitForTimeout(600);
    let results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => v.id)).toEqual([]);
    await page.keyboard.press("Escape");
    await page.keyboard.press("u");
    await expect(page.locator("dialog.hl-panel")).toBeVisible();
    results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => v.id)).toEqual([]);
  });
}
